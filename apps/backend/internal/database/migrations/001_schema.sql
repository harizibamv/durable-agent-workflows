DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'durable_app') THEN
        CREATE ROLE durable_app NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'durable_system') THEN
        CREATE ROLE durable_system NOLOGIN;
    END IF;
END $$;

CREATE TABLE workflow_versions (
    name       text NOT NULL,
    version    int NOT NULL CHECK (version > 0),
    state      text NOT NULL DEFAULT 'registered' CHECK (state IN ('registered', 'active', 'draining', 'retired')),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (name, version)
);
CREATE UNIQUE INDEX workflow_versions_one_active ON workflow_versions (name) WHERE state = 'active';

CREATE TABLE workflows (
    tenant_id      text NOT NULL,
    workflow_id    text NOT NULL,
    workflow_name  text NOT NULL,
    input_hash     text NOT NULL,
    current_run_id uuid NOT NULL,
    created_by     text NOT NULL,
    created_at     timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, workflow_id)
);
CREATE INDEX workflows_retention ON workflows (created_at);

CREATE TABLE runs (
    id                  uuid PRIMARY KEY,
    tenant_id           text NOT NULL,
    workflow_id         text NOT NULL,
    workflow_name       text NOT NULL,
    code_version        int NOT NULL,
    queue               text NOT NULL DEFAULT 'default',
    status              text NOT NULL CHECK (status IN
        ('runnable', 'running', 'waiting', 'escalated', 'blocked', 'completed', 'failed', 'cancelled')),
    effect_mode         text NOT NULL DEFAULT 'live' CHECK (effect_mode IN ('live', 'sandbox')),
    parent_run_id       uuid REFERENCES runs (id),
    forked_from_command int,
    input               json,
    input_ref           text,
    output              json,
    output_ref          text,
    error               json,
    fencing_token       bigint NOT NULL DEFAULT 0,
    lease_owner         text,
    lease_expires_at    timestamptz,
    available_at        timestamptz NOT NULL,
    recoveries          int NOT NULL DEFAULT 0,
    last_seq            bigint NOT NULL DEFAULT 0,
    cancel_requested    boolean NOT NULL DEFAULT false,
    llm_tokens_used     bigint NOT NULL DEFAULT 0,
    llm_cost_micros     bigint NOT NULL DEFAULT 0,
    llm_token_cap       bigint NOT NULL,
    llm_cost_cap_micros bigint NOT NULL,
    created_by          text NOT NULL,
    created_at          timestamptz NOT NULL,
    updated_at          timestamptz NOT NULL,
    closed_at           timestamptz,
    archived_at         timestamptz,
    CHECK ((status = 'running') = (lease_owner IS NOT NULL)),
    CHECK ((status IN ('completed', 'failed', 'cancelled')) = (closed_at IS NOT NULL))
) WITH (fillfactor = 80);
CREATE INDEX runs_claim ON runs (queue, workflow_name, code_version, available_at) WHERE status = 'runnable';
CREATE INDEX runs_expired ON runs (lease_expires_at) WHERE status = 'running';
CREATE INDEX runs_list ON runs (tenant_id, id DESC);
CREATE INDEX runs_list_status ON runs (tenant_id, status, id DESC);
CREATE INDEX runs_parent ON runs (parent_run_id) WHERE parent_run_id IS NOT NULL;
CREATE INDEX runs_retention ON runs (closed_at) WHERE closed_at IS NOT NULL;

-- run_id is a UUIDv7, which starts with a millisecond timestamp. Ranges of run_id are therefore ranges of start time, and
-- (run_id, seq) stays unique across partitions.
CREATE TABLE journal (
    run_id      uuid NOT NULL,
    seq         bigint NOT NULL,
    tenant_id   text NOT NULL,
    type        text NOT NULL,
    completes   boolean NOT NULL DEFAULT false,
    command_no  int,
    kind        text,
    name        text,
    input_hash  text,
    schema      int,
    payload     json,
    payload_ref text,
    error       json,
    token       bigint,
    actor       text,
    created_at  timestamptz NOT NULL,
    PRIMARY KEY (run_id, seq)
) PARTITION BY RANGE (run_id);
CREATE TABLE journal_default PARTITION OF journal DEFAULT;

CREATE FUNCTION journal_is_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'journal is append-only' USING ERRCODE = 'DW001';
END $$;
CREATE TRIGGER journal_append_only BEFORE UPDATE OR DELETE ON journal
    FOR EACH ROW EXECUTE FUNCTION journal_is_append_only();

CREATE FUNCTION uuidv7_floor(ts timestamptz) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
    SELECT (lpad(to_hex((extract(epoch FROM ts) * 1000)::bigint), 12, '0') || repeat('0', 20))::uuid
$$;

-- Creates weekly partitions from the week that contains p_from.
CREATE FUNCTION ensure_journal_partitions(p_from timestamptz, p_weeks int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
DECLARE
    week_start timestamptz := date_trunc('week', p_from, 'UTC');
    part text;
    created int := 0;
BEGIN
    IF p_weeks NOT BETWEEN 1 AND 60 THEN
        RAISE EXCEPTION 'weeks out of range';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('ensure_journal_partitions'));
    FOR i IN 1..p_weeks LOOP
        part := 'journal_' || to_char(week_start AT TIME ZONE 'UTC', 'IYYY"w"IW');
        IF to_regclass(part) IS NULL THEN
            EXECUTE format('CREATE TABLE %I PARTITION OF journal FOR VALUES FROM (%L) TO (%L)',
                part, uuidv7_floor(week_start), uuidv7_floor(week_start + interval '7 days'));
            created := created + 1;
        END IF;
        week_start := week_start + interval '7 days';
    END LOOP;
    RETURN created;
END $$;

-- Drops weekly partitions that ended before p_before. It keeps weeks in which any run is open or not archived.
CREATE FUNCTION drop_journal_partitions(p_before timestamptz) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
DECLARE
    part text;
    week_start timestamptz;
    dropped int := 0;
BEGIN
    FOR part IN SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'journal'::regclass AND c.relname ~ '^journal_\d{4}w\d{2}$' ORDER BY 1
    LOOP
        week_start := to_date(substr(part, 9), 'IYYY"w"IW')::timestamp AT TIME ZONE 'UTC';
        CONTINUE WHEN week_start + interval '7 days' > p_before;
        CONTINUE WHEN EXISTS (SELECT FROM runs WHERE id >= uuidv7_floor(week_start)
            AND id < uuidv7_floor(week_start + interval '7 days') AND archived_at IS NULL);
        EXECUTE format('DROP TABLE %I', part);
        dropped := dropped + 1;
    END LOOP;
    RETURN dropped;
END $$;
REVOKE EXECUTE ON FUNCTION ensure_journal_partitions, drop_journal_partitions FROM PUBLIC;

CREATE TABLE snapshots (
    run_id       uuid PRIMARY KEY REFERENCES runs (id) ON DELETE CASCADE,
    tenant_id    text NOT NULL,
    upto_seq     bigint NOT NULL,
    upto_command int NOT NULL,
    state        bytea NOT NULL,
    created_at   timestamptz NOT NULL
);

-- A wait covers both signals and timers. An empty signal_name means a plain sleep.
CREATE TABLE waits (
    run_id      uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    command_no  int NOT NULL,
    tenant_id   text NOT NULL,
    kind        text NOT NULL,
    name        text NOT NULL,
    input_hash  text NOT NULL,
    signal_name text,
    fire_at     timestamptz NOT NULL,
    state       text NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'signalled', 'timed_out', 'cancelled')),
    PRIMARY KEY (run_id, command_no)
);
CREATE INDEX waits_due ON waits (fire_at) WHERE state = 'open';

CREATE TABLE signals (
    run_id      uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    signal_id   text NOT NULL,
    tenant_id   text NOT NULL,
    name        text NOT NULL,
    payload     json,
    sender      text NOT NULL,
    state       text NOT NULL CHECK (state IN ('pending', 'consumed', 'ignored')),
    received_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, signal_id)
);

CREATE TABLE effects (
    run_id       uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    command_no   int NOT NULL,
    tenant_id    text NOT NULL,
    name         text NOT NULL,
    idem_key     text NOT NULL,
    payload_hash text NOT NULL,
    mode         text NOT NULL CHECK (mode IN ('live', 'simulated')),
    state        text NOT NULL CHECK (state IN
        ('pending', 'unknown', 'succeeded', 'rejected', 'escalated', 'not_executed')),
    attempts     int NOT NULL DEFAULT 0,
    last_error   text,
    created_at   timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL,
    PRIMARY KEY (run_id, command_no)
);
CREATE INDEX effects_key ON effects (tenant_id, idem_key);
CREATE INDEX effects_unresolved ON effects (state, updated_at) WHERE state IN ('unknown', 'escalated');

-- Second barrier for R7: a sandboxed run cannot store a live effect, whatever the application does.
CREATE FUNCTION effects_respect_sandbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.mode = 'live' AND EXISTS (SELECT FROM runs WHERE id = NEW.run_id AND effect_mode = 'sandbox') THEN
        RAISE EXCEPTION 'sandboxed runs cannot perform live effects' USING ERRCODE = 'DW002';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER effects_sandbox BEFORE INSERT OR UPDATE ON effects
    FOR EACH ROW EXECUTE FUNCTION effects_respect_sandbox();

CREATE TABLE workers (
    id           text PRIMARY KEY,
    queue        text NOT NULL,
    versions     json NOT NULL,
    heartbeat_at timestamptz NOT NULL
);

CREATE TABLE outbox (
    id          uuid PRIMARY KEY,
    tenant_id   text NOT NULL,
    run_id      uuid NOT NULL,
    type        text NOT NULL,
    data        json NOT NULL,
    occurred_at timestamptz NOT NULL,
    sent_at     timestamptz
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE sent_at IS NULL;
CREATE INDEX outbox_sent ON outbox (sent_at) WHERE sent_at IS NOT NULL;

GRANT USAGE ON SCHEMA public TO durable_app, durable_system;
GRANT SELECT ON workflow_versions TO durable_app;
GRANT SELECT, INSERT, UPDATE ON workflow_versions, workers TO durable_system;
GRANT DELETE ON workers TO durable_system;
GRANT SELECT, INSERT ON journal TO durable_app, durable_system;
GRANT SELECT, INSERT, UPDATE ON workflows, runs, waits, signals, effects, outbox TO durable_app, durable_system;
GRANT SELECT, INSERT, UPDATE, DELETE ON snapshots TO durable_app, durable_system;
GRANT DELETE ON workflows, runs, waits, signals, effects, outbox TO durable_system;
GRANT EXECUTE ON FUNCTION ensure_journal_partitions, drop_journal_partitions TO durable_system;

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['workflows', 'runs', 'journal', 'snapshots', 'waits', 'signals', 'effects', 'outbox'] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format('CREATE POLICY tenant_only ON %I TO durable_app
            USING (tenant_id = current_setting(''app.tenant_id'', true))
            WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))', t);
        EXECUTE format('CREATE POLICY all_tenants ON %I TO durable_system USING (true) WITH CHECK (true)', t);
    END LOOP;
END $$;

SELECT ensure_journal_partitions(now() - interval '7 days', 6);

---- create above / drop below ----

DROP TABLE outbox, workers, effects, signals, waits, snapshots, journal, runs, workflows, workflow_versions;
DROP FUNCTION journal_is_append_only, effects_respect_sandbox, ensure_journal_partitions, drop_journal_partitions, uuidv7_floor;
