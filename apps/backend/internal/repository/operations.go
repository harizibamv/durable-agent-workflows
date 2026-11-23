package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"durable-agent-workflows/apps/backend/internal/model"
)

const workerAliveFor = time.Minute

// RegisterVersions makes versions known. The first version of a workflow becomes active; later ones wait for Activate.
func (r *Repository) RegisterVersions(ctx context.Context, names []string, versions []int, now time.Time) error {
	return pgx.BeginFunc(ctx, r.db.System, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO workflow_versions (name, version, updated_at)
			SELECT name, version, $3 FROM unnest($1::text[], $2::int[]) AS v (name, version)
			ORDER BY name, version ON CONFLICT DO NOTHING`, names, versions, now); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE workflow_versions v SET state = 'active', updated_at = $2
			WHERE name = ANY($1) AND version = (SELECT min(version) FROM workflow_versions WHERE name = v.name)
			  AND NOT EXISTS (SELECT FROM workflow_versions o WHERE o.name = v.name AND o.state <> 'registered')`, names, now)
		return err
	})
}

// Activate sends new runs to a version. The previous version drains.
func (r *Repository) Activate(ctx context.Context, name string, version int, now time.Time) error {
	return pgx.BeginFunc(ctx, r.db.System, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE workflow_versions SET state = 'draining', updated_at = $3
			WHERE name = $1 AND state = 'active' AND version <> $2`, name, version, now); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE workflow_versions SET state = 'active', updated_at = $3
			WHERE name = $1 AND version = $2`, name, version, now)
		if err == nil && tag.RowsAffected() == 0 {
			return fmt.Errorf("workflow %s v%d was never registered by a worker", name, version)
		}
		return err
	})
}

// VersionUse shows how many open runs depend on a version.
type VersionUse struct {
	Name     string
	Version  int
	State    string
	OpenRuns int
}

// Versions lists versions with their open runs. A draining version with none can be retired.
func (r *Repository) Versions(ctx context.Context) ([]VersionUse, error) {
	rows, err := r.db.System.Query(ctx, `SELECT v.name, v.version, v.state, count(r.id) FROM workflow_versions v
		LEFT JOIN runs r ON r.workflow_name = v.name AND r.code_version = v.version AND r.closed_at IS NULL
		GROUP BY v.name, v.version, v.state ORDER BY v.name, v.version`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[VersionUse])
}

type workerVersion struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
}

// WorkerAlive records that a worker is running and which versions it serves.
func (r *Repository) WorkerAlive(ctx context.Context, id, queue string, names []string, versions []int, now time.Time) error {
	served := make([]workerVersion, len(names))
	for i := range names {
		served[i] = workerVersion{names[i], versions[i]}
	}
	_, err := r.db.System.Exec(ctx, `INSERT INTO workers (id, queue, versions, heartbeat_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO UPDATE SET queue = $2, versions = $3, heartbeat_at = $4`, id, queue, string(mustJSON(served)), now)
	return err
}

// Stats feeds the gauges.
type Stats struct {
	Runs           map[string]int
	OldestRunnable time.Duration
	OutboxPending  int
	Orphaned       int
	DefaultRows    int
}

func (r *Repository) Stats(ctx context.Context, now time.Time) (st Stats, err error) {
	st.Runs = map[string]int{}
	rows, err := r.db.System.Query(ctx, `SELECT status, count(*) FROM runs WHERE closed_at IS NULL GROUP BY status`)
	if err != nil {
		return st, err
	}
	var status string
	var n int
	if _, err = pgx.ForEachRow(rows, []any{&status, &n}, func() error { st.Runs[status] = n; return nil }); err != nil {
		return st, err
	}
	var oldest *time.Time
	err = r.db.System.QueryRow(ctx, `
		SELECT (SELECT min(available_at) FROM runs WHERE status = 'runnable' AND available_at <= $1),
			(SELECT count(*) FROM outbox WHERE sent_at IS NULL),
			(SELECT count(*) FROM runs r WHERE closed_at IS NULL AND NOT EXISTS (
				SELECT FROM workers w, json_to_recordset(w.versions) AS v (name text, version int)
				WHERE w.heartbeat_at > $2 AND w.queue = r.queue AND v.name = r.workflow_name AND v.version = r.code_version)),
			(SELECT count(*) FROM journal WHERE tableoid = 'journal_default'::regclass)`,
		now, now.Add(-workerAliveFor)).Scan(&oldest, &st.OutboxPending, &st.Orphaned, &st.DefaultRows)
	if oldest != nil {
		st.OldestRunnable = now.Sub(*oldest)
	}
	return st, err
}

// EnsurePartitions creates journal partitions for the coming weeks.
func (r *Repository) EnsurePartitions(ctx context.Context, from time.Time, weeks int) (n int, err error) {
	err = r.db.System.QueryRow(ctx, `SELECT ensure_journal_partitions($1, $2)`, from, weeks).Scan(&n)
	return n, err
}

// ArchiveCandidate is a closed run whose history can leave the database.
type ArchiveCandidate struct {
	Run    model.Run
	Tenant string
	Events []model.Event
}

// ArchiveCandidates returns closed runs older than the cutoff with their full history.
func (r *Repository) ArchiveCandidates(ctx context.Context, before time.Time, limit int) ([]ArchiveCandidate, error) {
	rows, err := r.db.System.Query(ctx, `SELECT id, tenant_id FROM runs
		WHERE closed_at < $1 AND archived_at IS NULL ORDER BY closed_at LIMIT $2`, before, limit)
	if err != nil {
		return nil, err
	}
	type key struct {
		ID     uuid.UUID
		Tenant string
	}
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[key])
	if err != nil {
		return nil, err
	}
	out := make([]ArchiveCandidate, 0, len(keys))
	for _, k := range keys {
		c := ArchiveCandidate{Tenant: k.Tenant}
		if c.Run, _, err = r.Get(ctx, k.Tenant, k.ID); err != nil {
			return nil, err
		}
		if c.Events, err = r.History(ctx, k.Tenant, k.ID, 0, 1_000_000); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// MarkArchived records that a run's history is safe in object storage.
func (r *Repository) MarkArchived(ctx context.Context, id uuid.UUID, now time.Time) error {
	_, err := r.db.System.Exec(ctx, `UPDATE runs SET archived_at = $2 WHERE id = $1 AND closed_at IS NOT NULL`, id, now)
	return err
}

// DropPartitions removes journal weeks that ended before the cutoff and hold only archived runs.
func (r *Repository) DropPartitions(ctx context.Context, before time.Time) (n int, err error) {
	err = r.db.System.QueryRow(ctx, `SELECT drop_journal_partitions($1)`, before).Scan(&n)
	return n, err
}

// Purge deletes a batch of old rows from each operational table and returns how many went.
func (r *Repository) Purge(ctx context.Context, operationalBefore, effectsBefore, now time.Time, limit int) (int64, error) {
	var total int64
	for _, q := range []struct {
		sql    string
		before time.Time
	}{
		{`DELETE FROM outbox WHERE id IN (SELECT id FROM outbox WHERE sent_at < $1 LIMIT $2)`, operationalBefore},
		{`DELETE FROM snapshots WHERE run_id IN (SELECT s.run_id FROM snapshots s JOIN runs r ON r.id = s.run_id
			WHERE r.closed_at < $1 LIMIT $2)`, operationalBefore},
		{`DELETE FROM waits WHERE (run_id, command_no) IN (SELECT w.run_id, w.command_no FROM waits w
			JOIN runs r ON r.id = w.run_id WHERE r.closed_at < $1 LIMIT $2)`, operationalBefore},
		// Runs keep their effects, so both leave together. Parents of remaining forks stay.
		{`DELETE FROM runs WHERE id IN (SELECT id FROM runs r WHERE closed_at < $1 AND archived_at IS NOT NULL
			AND NOT EXISTS (SELECT FROM runs c WHERE c.parent_run_id = r.id) LIMIT $2)`, effectsBefore},
		{`DELETE FROM workflows WHERE (tenant_id, workflow_id) IN (SELECT tenant_id, workflow_id FROM workflows w
			WHERE created_at < $1 AND NOT EXISTS (SELECT FROM runs r WHERE r.tenant_id = w.tenant_id AND r.workflow_id = w.workflow_id)
			LIMIT $2)`, effectsBefore},
	} {
		tag, err := r.db.System.Exec(ctx, q.sql, q.before, limit)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
	}
	_, err := r.db.System.Exec(ctx, `DELETE FROM workers WHERE heartbeat_at < $1`, now.Add(-24*time.Hour))
	return total, err
}

// Starter returns who created a workflow.
func (r *Repository) Starter(ctx context.Context, tenant, workflowID string) (user string, err error) {
	err = r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT created_by FROM workflows WHERE tenant_id = $1 AND workflow_id = $2`, tenant, workflowID).Scan(&user)
	})
	return user, err
}

// EffectView is an effect as shown to operators.
type EffectView struct {
	CommandNo int       `json:"command_no"`
	Name      string    `json:"name"`
	Key       string    `json:"idempotency_key"`
	Mode      string    `json:"mode"`
	State     string    `json:"state"`
	Attempts  int       `json:"attempts"`
	LastError *string   `json:"last_error,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Effects lists the side effects of a run.
func (r *Repository) Effects(ctx context.Context, tenant string, runID uuid.UUID) (out []EffectView, err error) {
	err = r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT command_no, name, idem_key, mode, state, attempts, last_error, updated_at
			FROM effects WHERE run_id = $1 AND tenant_id = $2 ORDER BY command_no`, runID, tenant)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (EffectView, error) {
			var e EffectView
			err := row.Scan(&e.CommandNo, &e.Name, &e.Key, &e.Mode, &e.State, &e.Attempts, &e.LastError, &e.UpdatedAt)
			return e, err
		})
		return err
	})
	return out, err
}
