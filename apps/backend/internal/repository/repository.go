// Package repository holds the SQL. Writers always lock the run row before touching its waits, signals or effects.
package repository

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"durable-agent-workflows/apps/backend/internal/database"
	"durable-agent-workflows/apps/backend/internal/model"
)

var (
	// ErrFenced means that the caller no longer owns the run.
	ErrFenced = errors.New("write rejected: the run is no longer owned by this lease")
	// ErrState means that the run is not in a state that allows the operation.
	ErrState = errors.New("the run is not in a state that allows this")
	// ErrInputMismatch means that a workflow ID was reused with different input.
	ErrInputMismatch = errors.New("this workflow ID already exists with different input")
	// ErrNoActiveVersion means that no version of the workflow accepts new runs.
	ErrNoActiveVersion = errors.New("the workflow has no active version")
	// ErrInvalidFork means that the requested fork point does not exist.
	ErrInvalidFork = errors.New("the fork point is not a completed command of this run")
)

// Repository gives access to all tables.
type Repository struct {
	db *database.Database
}

func New(db *database.Database) *Repository { return &Repository{db: db} }

// jsonArg passes JSON text without decoding it, and empty JSON as NULL.
func jsonArg(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

func textArg(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func mustJSON(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err) // only used for types that always encode
	}
	return raw
}

const insertEvent = `INSERT INTO journal
	(run_id, seq, tenant_id, type, completes, command_no, kind, name, input_hash, schema, payload, payload_ref, error, token,
	 actor, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`

// appendEvents writes events with consecutive sequence numbers. The caller must hold the run row and must already have
// reserved the numbers by raising last_seq.
func appendEvents(ctx context.Context, tx pgx.Tx, runID uuid.UUID, tenant string, firstSeq int64, now time.Time, events ...model.Event) error {
	batch := &pgx.Batch{}
	for i, e := range events {
		var schema any
		if e.Schema != 0 {
			schema = e.Schema
		}
		batch.Queue(insertEvent, runID, firstSeq+int64(i), tenant, e.Type, e.Completes, e.CommandNo, textArg(e.Kind),
			textArg(e.Name), textArg(e.InputHash), schema, jsonArg(e.Payload), textArg(e.PayloadRef), jsonArg(e.Error),
			e.Token, textArg(e.Actor), now)
	}
	return tx.SendBatch(ctx, batch).Close()
}

// lockedRun is the part of a run that control operations need.
type lockedRun struct {
	ID              uuid.UUID
	Tenant          string
	WorkflowID      string
	Status          string
	EffectMode      string
	LastSeq         int64
	CancelRequested bool
}

const lockColumns = `id, tenant_id, workflow_id, status, effect_mode, last_seq, cancel_requested`

func scanLocked(row pgx.Row) (lockedRun, error) {
	var r lockedRun
	err := row.Scan(&r.ID, &r.Tenant, &r.WorkflowID, &r.Status, &r.EffectMode, &r.LastSeq, &r.CancelRequested)
	return r, err
}

func lockRun(ctx context.Context, tx pgx.Tx, tenant string, id uuid.UUID) (lockedRun, error) {
	return scanLocked(tx.QueryRow(ctx,
		`SELECT `+lockColumns+` FROM runs WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, id, tenant))
}

// append adds events to a locked run.
func (r *lockedRun) append(ctx context.Context, tx pgx.Tx, now time.Time, events ...model.Event) error {
	first := r.LastSeq + 1
	r.LastSeq += int64(len(events))
	if _, err := tx.Exec(ctx, `UPDATE runs SET last_seq = $2, updated_at = $3 WHERE id = $1`, r.ID, r.LastSeq, now); err != nil {
		return err
	}
	return appendEvents(ctx, tx, r.ID, r.Tenant, first, now, events...)
}

// wake makes a locked run claimable now.
func (r *lockedRun) wake(ctx context.Context, tx pgx.Tx, now time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE runs SET status = 'runnable', available_at = $2, updated_at = $2 WHERE id = $1`, r.ID, now)
	r.Status = model.StatusRunnable
	return err
}

func addOutbox(ctx context.Context, tx pgx.Tx, id uuid.UUID, tenant string, runID uuid.UUID, kind string, data any, now time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO outbox (id, tenant_id, run_id, type, data, occurred_at) VALUES ($1, $2, $3, $4, $5, $6)`,
		id, tenant, runID, kind, string(mustJSON(data)), now)
	return err
}
