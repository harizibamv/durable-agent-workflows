package repository

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/model"
)

// StartParams describes a new workflow.
type StartParams struct {
	Tenant, User, WorkflowID, WorkflowName, Queue string
	Input                                         blob.Payload
	InputHash                                     string
	RunID                                         uuid.UUID
	Now                                           time.Time
	TokenCap, CostCapMicros                       int64
}

const runColumns = `id, workflow_id, workflow_name, code_version, status, effect_mode, parent_run_id, forked_from_command,
	cancel_requested, fencing_token, output, COALESCE(output_ref, ''), error, llm_tokens_used, llm_cost_micros, created_by,
	created_at, updated_at, closed_at`

func scanRun(row pgx.Row) (model.Run, blob.Payload, error) {
	var r model.Run
	var out, errJSON []byte
	var p blob.Payload
	err := row.Scan(&r.ID, &r.WorkflowID, &r.WorkflowName, &r.CodeVersion, &r.Status, &r.EffectMode, &r.ParentRunID,
		&r.ForkedFromCommand, &r.CancelRequested, &r.FencingToken, &out, &p.Ref, &errJSON, &r.LLMTokensUsed, &r.LLMCostMicros,
		&r.CreatedBy, &r.CreatedAt, &r.UpdatedAt, &r.ClosedAt)
	p.Inline, r.Output, r.Error = out, out, errJSON
	return r, p, err
}

// Start creates a workflow and its first run. Repeating a start with the same input returns the existing run.
func (r *Repository) Start(ctx context.Context, p StartParams) (run model.Run, created bool, err error) {
	err = r.db.InTenant(ctx, p.Tenant, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO workflows
			(tenant_id, workflow_id, workflow_name, input_hash, current_run_id, created_by, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING`,
			p.Tenant, p.WorkflowID, p.WorkflowName, p.InputHash, p.RunID, p.User, p.Now)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var id uuid.UUID
			var name, hash string
			err := tx.QueryRow(ctx, `SELECT current_run_id, workflow_name, input_hash FROM workflows
				WHERE tenant_id = $1 AND workflow_id = $2`, p.Tenant, p.WorkflowID).Scan(&id, &name, &hash)
			if err != nil {
				return err
			}
			if name != p.WorkflowName || hash != p.InputHash {
				return ErrInputMismatch
			}
			run, _, err = scanRun(tx.QueryRow(ctx, `SELECT `+runColumns+` FROM runs WHERE id = $1 AND tenant_id = $2`, id, p.Tenant))
			return err
		}

		created = true
		run, _, err = scanRun(tx.QueryRow(ctx, `INSERT INTO runs
			(id, tenant_id, workflow_id, workflow_name, code_version, queue, status, input, input_ref, available_at, last_seq,
			 llm_token_cap, llm_cost_cap_micros, created_by, created_at, updated_at)
			SELECT $1, $2, $3, name, version, $5, 'runnable', $6, $7, $8, 1, $9, $10, $11, $8, $8
			FROM workflow_versions WHERE name = $4 AND state = 'active'
			RETURNING `+runColumns,
			p.RunID, p.Tenant, p.WorkflowID, p.WorkflowName, p.Queue, jsonArg(p.Input.Inline), textArg(p.Input.Ref), p.Now,
			p.TokenCap, p.CostCapMicros, p.User))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoActiveVersion
		}
		if err != nil {
			return err
		}
		return appendEvents(ctx, tx, p.RunID, p.Tenant, 1, p.Now, model.Event{
			Type: model.EventStarted, Name: p.WorkflowName, InputHash: p.InputHash, Actor: p.User,
			Payload: mustJSON(map[string]int{"code_version": run.CodeVersion}),
		})
	})
	return run, created, err
}

// Get returns one run and where its output is stored.
func (r *Repository) Get(ctx context.Context, tenant string, id uuid.UUID) (run model.Run, output blob.Payload, err error) {
	err = r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		run, output, err = scanRun(tx.QueryRow(ctx, `SELECT `+runColumns+` FROM runs WHERE id = $1 AND tenant_id = $2`, id, tenant))
		return err
	})
	return run, output, err
}

// List returns runs from newest to oldest, starting below the cursor.
func (r *Repository) List(ctx context.Context, tenant, status string, before *uuid.UUID, limit int) (runs []model.Run, err error) {
	query, args := `SELECT `+runColumns+` FROM runs WHERE tenant_id = $1`, []any{tenant, limit}
	if status != "" {
		args = append(args, status)
		query += ` AND status = $3`
	}
	if before != nil {
		args = append(args, *before)
		if status != "" {
			query += ` AND id < $4`
		} else {
			query += ` AND id < $3`
		}
	}
	err = r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query+` ORDER BY id DESC LIMIT $2`, args...)
		if err != nil {
			return err
		}
		runs, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Run, error) {
			run, _, err := scanRun(row)
			return run, err
		})
		return err
	})
	return runs, err
}

// CountOpen counts a tenant's runs that are not closed.
func (r *Repository) CountOpen(ctx context.Context, tenant string) (n int, err error) {
	err = r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT count(*) FROM runs WHERE tenant_id = $1
			AND status IN ('runnable', 'running', 'waiting', 'escalated', 'blocked')`, tenant).Scan(&n)
	})
	return n, err
}

const eventColumns = `seq, type, completes, command_no, COALESCE(kind, ''), COALESCE(name, ''), COALESCE(input_hash, ''),
	COALESCE(schema, 0), payload, COALESCE(payload_ref, ''), error, token, COALESCE(actor, ''), created_at`

func scanEvent(row pgx.CollectableRow) (model.Event, error) {
	var e model.Event
	var payload, errJSON []byte
	err := row.Scan(&e.Seq, &e.Type, &e.Completes, &e.CommandNo, &e.Kind, &e.Name, &e.InputHash, &e.Schema, &payload,
		&e.PayloadRef, &errJSON, &e.Token, &e.Actor, &e.CreatedAt)
	e.Payload, e.Error = json.RawMessage(payload), json.RawMessage(errJSON)
	return e, err
}

func readEvents(ctx context.Context, tx pgx.Tx, tenant string, id uuid.UUID, after int64, limit any) ([]model.Event, error) {
	rows, err := tx.Query(ctx, `SELECT `+eventColumns+` FROM journal
		WHERE run_id = $1 AND tenant_id = $2 AND seq > $3 ORDER BY seq LIMIT $4`, id, tenant, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanEvent)
}

// History returns events after a sequence number.
func (r *Repository) History(ctx context.Context, tenant string, id uuid.UUID, after int64, limit int) (events []model.Event, err error) {
	err = r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT true FROM runs WHERE id = $1 AND tenant_id = $2`, id, tenant).Scan(&exists); err != nil {
			return err
		}
		events, err = readEvents(ctx, tx, tenant, id, after, limit)
		return err
	})
	return events, err
}
