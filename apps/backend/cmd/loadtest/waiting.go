package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	"durable-agent-workflows/apps/backend/internal/workflows"
)

// waiting runs one payout up to its approval wait, copies its rows until count payouts wait, and then approves some of
// them at once. Copying skips hours of simulated work but leaves the same rows and indexes behind.
func (t *test) waiting(ctx context.Context, count, release int) error {
	batch := fmt.Sprintf("wait-%d", time.Now().Unix())
	template, err := t.template(ctx, batch)
	if err != nil {
		return err
	}
	if err := t.size(ctx, "before"); err != nil {
		return err
	}
	began := time.Now()
	const chunk = 10_000
	for done := 1; done < count; done += chunk {
		if err := t.copy(ctx, template, batch, done, min(chunk, count-done)); err != nil {
			return err
		}
	}
	fmt.Printf("copied %d waiting payouts in %v\n", count, time.Since(began).Round(time.Second))
	if err := t.size(ctx, "after"); err != nil {
		return err
	}
	return t.release(ctx, batch, release)
}

func (t *test) template(ctx context.Context, batch string) (uuid.UUID, error) {
	raw, err := json.Marshal(payout())
	if err != nil {
		return uuid.Nil, err
	}
	payload, err := t.Codec.Put(ctx, tenant, batch, raw)
	if err != nil {
		return uuid.Nil, err
	}
	run, _, err := t.Repo.Start(ctx, repository.StartParams{
		Tenant: tenant, User: "loadtest", WorkflowID: batch + "-0", WorkflowName: workflows.SettlementPayout, Queue: t.Config.Worker.Queue,
		Input: payload, InputHash: batch, RunID: t.IDs(), Now: t.Clock.Now(), TokenCap: t.Config.LLM.RunTokenCap, CostCapMicros: t.Config.LLM.RunCostMicros,
	})
	if err != nil {
		return uuid.Nil, err
	}
	for range 60 {
		got, _, err := t.Repo.Get(ctx, tenant, run.ID)
		if err != nil || got.Status == model.StatusWaiting {
			return run.ID, err
		}
		time.Sleep(time.Second)
	}
	return uuid.Nil, errors.New("the first payout did not reach its approval wait; are the workers running?")
}

func (t *test) copy(ctx context.Context, template uuid.UUID, batch string, first, n int) error {
	_, err := t.DB.System.Exec(ctx, `
		WITH ids AS MATERIALIZED (SELECT uuidv7() AS id, $2 || '-' || g AS wid FROM generate_series($3::int, $3::int + $4::int - 1) g),
		w AS (INSERT INTO workflows SELECT o.tenant_id, i.wid, o.workflow_name, o.input_hash, i.id, o.created_by, now()
			FROM ids i, runs r JOIN workflows o ON o.current_run_id = r.id WHERE r.id = $1),
		r AS (INSERT INTO runs (id, tenant_id, workflow_id, workflow_name, code_version, queue, status, input, input_ref, fencing_token,
				available_at, last_seq, llm_tokens_used, llm_cost_micros, llm_token_cap, llm_cost_cap_micros, created_by, created_at, updated_at)
			SELECT i.id, o.tenant_id, i.wid, o.workflow_name, o.code_version, o.queue, o.status, o.input, o.input_ref, o.fencing_token, now(),
				o.last_seq, o.llm_tokens_used, o.llm_cost_micros, o.llm_token_cap, o.llm_cost_cap_micros, o.created_by, now(), now()
			FROM ids i, runs o WHERE o.id = $1 RETURNING id),
		j AS (INSERT INTO journal (run_id, seq, tenant_id, type, completes, command_no, kind, name, input_hash, schema, payload, payload_ref,
				error, token, actor, created_at)
			SELECT i.id, seq, tenant_id, type, completes, command_no, kind, name, input_hash, schema, payload, payload_ref, error, token, actor, now()
			FROM ids i, journal o WHERE o.run_id = $1)
		INSERT INTO waits (run_id, command_no, tenant_id, kind, name, input_hash, signal_name, fire_at, state)
			SELECT r.id, o.command_no, o.tenant_id, o.kind, o.name, o.input_hash, o.signal_name, now() + interval '24 hours', o.state
			FROM r, waits o WHERE o.run_id = $1`, template, batch, first, n)
	return err
}

func (t *test) release(ctx context.Context, batch string, n int) error {
	rows, err := t.DB.System.Query(ctx, `SELECT id FROM runs WHERE tenant_id = $1 AND workflow_id LIKE $2 AND status = 'waiting' LIMIT $3`,
		tenant, batch+"-%", n)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	before, err := t.writes(ctx)
	if err != nil {
		return err
	}

	began := time.Now()
	latency := make([]time.Duration, len(ids))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(int(t.Config.Database.MaxOpenConns))
	for i, id := range ids {
		g.Go(func() error {
			start := time.Now()
			_, err := t.Repo.Signal(gctx, repository.SignalParams{Tenant: tenant, Sender: "approver", Name: workflows.SignalApproval,
				SignalID: "a", RunID: id, Payload: json.RawMessage(`{"approved":true}`), Now: t.Clock.Now()})
			latency[i] = time.Since(start)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	fmt.Printf("approved %d payouts in %v\n", len(ids), time.Since(began).Round(time.Millisecond))
	summary("signal commit", latency)

	left := len(ids)
	for deadline := time.Now().Add(15 * time.Minute); left > 0 && time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if err := t.DB.System.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = ANY($1) AND closed_at IS NULL`, ids).Scan(&left); err != nil {
			return err
		}
	}
	elapsed := time.Since(began)
	var completed int
	if err := t.DB.System.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = ANY($1) AND status = 'completed'`, ids).Scan(&completed); err != nil {
		return err
	}
	fmt.Printf("completed %d of %d in %v (%.0f/s)\n", completed, len(ids), elapsed.Round(time.Millisecond), float64(completed)/elapsed.Seconds())
	after, err := t.writes(ctx)
	if err != nil {
		return err
	}
	if err := t.exact(ctx, "wake delay (signal to claim)", `SELECT extract(epoch FROM (SELECT min(l.created_at) FROM journal l
			WHERE l.run_id = s.run_id AND l.type = 'LeaseGranted' AND l.seq > s.seq) - s.created_at)::float8
		FROM journal s WHERE s.run_id = ANY($1) AND s.type = 'SignalReceived'`, ids); err != nil {
		return err
	}
	printWrites(before, after)
	return t.size(ctx, "at the end")
}

func (t *test) size(ctx context.Context, when string) error {
	var total, runs, journal, waits, waiting int64
	err := t.DB.System.QueryRow(ctx, `SELECT pg_database_size(current_database()), pg_total_relation_size('runs'),
		(SELECT sum(pg_total_relation_size(inhrelid)) FROM pg_inherits WHERE inhparent = 'journal'::regclass)::bigint,
		pg_total_relation_size('waits'), (SELECT count(*) FROM runs WHERE status = 'waiting')`).Scan(&total, &runs, &journal, &waits, &waiting)
	const mb = 1 << 20
	fmt.Printf("database %s: %d MB (runs %d MB, journal %d MB, waits %d MB), %d payouts waiting\n", when, total/mb, runs/mb, journal/mb, waits/mb, waiting)
	return err
}
