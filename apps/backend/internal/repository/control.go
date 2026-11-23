package repository

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/model"
)

// SignalParams describes an incoming signal.
type SignalParams struct {
	Tenant, Sender, Name, SignalID string
	RunID                          uuid.UUID
	Payload                        json.RawMessage
	Now                            time.Time
}

// SignalResult says what happened to a signal: pending, consumed or ignored.
type SignalResult struct {
	State     string `json:"state"`
	Duplicate bool   `json:"duplicate"`
}

// Signal stores a signal and wakes the run if it is waiting for it. The first of signal and timer to commit wins, because
// both lock the run row.
func (r *Repository) Signal(ctx context.Context, p SignalParams) (res SignalResult, err error) {
	err = r.db.InTenant(ctx, p.Tenant, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, p.Tenant, p.RunID)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT state FROM signals WHERE run_id = $1 AND signal_id = $2`, p.RunID, p.SignalID).Scan(&res.State)
		if err == nil {
			res.Duplicate = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		var wait openWait
		var timedOut bool
		if !model.Closed(run.Status) {
			if wait, err = findOpenWait(ctx, tx, p.RunID, p.Name); err != nil {
				return err
			}
			// A signal that arrives after its wait timed out has lost the race. It is not kept for a later wait.
			err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM waits WHERE run_id = $1 AND signal_name = $2 AND state = 'timed_out')`,
				p.RunID, p.Name).Scan(&timedOut)
			if err != nil {
				return err
			}
		}

		event := model.Event{Name: p.Name, Actor: p.Sender, Payload: mustJSON(map[string]string{"signal_id": p.SignalID})}
		switch {
		case run.Status == model.StatusWaiting && wait.found:
			res.State = "consumed"
			event.Type = model.EventSignalReceived
		case model.Closed(run.Status) || timedOut:
			res.State = "ignored"
			event.Type = model.EventSignalIgnored
		default:
			res.State = "pending"
			event.Type = model.EventSignalReceived
		}
		if _, err := tx.Exec(ctx, `INSERT INTO signals (run_id, signal_id, tenant_id, name, payload, sender, state, received_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			p.RunID, p.SignalID, p.Tenant, p.Name, jsonArg(p.Payload), p.Sender, res.State, p.Now); err != nil {
			return err
		}
		if res.State != "consumed" {
			return run.append(ctx, tx, p.Now, event)
		}
		result := durable.WaitResult{SignalID: p.SignalID, Sender: p.Sender, Payload: p.Payload}
		if err := run.append(ctx, tx, p.Now, event, wait.done(result)); err != nil {
			return err
		}
		return endWait(ctx, tx, &run, wait, "signalled", p.Now)
	})
	return res, err
}

type openWait struct {
	found     bool
	commandNo int
	kind      string
	name      string
	inputHash string
	fireAt    time.Time
}

// findOpenWait returns the open wait of a run for a signal name.
func findOpenWait(ctx context.Context, tx pgx.Tx, runID uuid.UUID, name string) (openWait, error) {
	var w openWait
	err := tx.QueryRow(ctx, `SELECT command_no, kind, name, input_hash, fire_at FROM waits
		WHERE run_id = $1 AND state = 'open' AND signal_name = $2`, runID, name).
		Scan(&w.commandNo, &w.kind, &w.name, &w.inputHash, &w.fireAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return w, nil
	}
	w.found = err == nil
	return w, err
}

// done is the event that gives the waiting command its result.
func (w openWait) done(result durable.WaitResult) model.Event {
	return model.Event{
		Type: model.EventCommandDone, Completes: true, CommandNo: &w.commandNo, Kind: w.kind, Name: w.name,
		InputHash: w.inputHash, Payload: mustJSON(result),
	}
}

func endWait(ctx context.Context, tx pgx.Tx, run *lockedRun, w openWait, state string, now time.Time) error {
	if _, err := tx.Exec(ctx, `UPDATE waits SET state = $3 WHERE run_id = $1 AND command_no = $2`, run.ID, w.commandNo, state); err != nil {
		return err
	}
	return run.wake(ctx, tx, now)
}

// Cancel asks a run to stop at its next durable call.
func (r *Repository) Cancel(ctx context.Context, tenant, user string, id uuid.UUID, now time.Time) error {
	return r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, tenant, id)
		if err != nil {
			return err
		}
		if model.Closed(run.Status) {
			return ErrState
		}
		if run.CancelRequested {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET cancel_requested = true WHERE id = $1`, id); err != nil {
			return err
		}
		if err := run.append(ctx, tx, now, model.Event{Type: model.EventCancelRequested, Actor: user}); err != nil {
			return err
		}
		switch run.Status {
		case model.StatusWaiting:
			if _, err := tx.Exec(ctx, `UPDATE waits SET state = 'cancelled' WHERE run_id = $1 AND state = 'open'`, id); err != nil {
				return err
			}
			return run.wake(ctx, tx, now)
		case model.StatusRunnable:
			return run.wake(ctx, tx, now) // skip any remaining retry delay
		}
		return nil
	})
}

// Unblock lets a blocked run try again, for example after the right code was deployed.
func (r *Repository) Unblock(ctx context.Context, tenant string, id uuid.UUID, now time.Time) error {
	return r.db.InTenant(ctx, tenant, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, tenant, id)
		if err != nil {
			return err
		}
		if run.Status != model.StatusBlocked {
			return ErrState
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET recoveries = 0, error = NULL WHERE id = $1`, id); err != nil {
			return err
		}
		return run.wake(ctx, tx, now)
	})
}

// ResolveParams is a person's decision about an escalated effect.
type ResolveParams struct {
	Tenant, User, Reason string
	RunID                uuid.UUID
	CommandNo            int
	Succeeded            bool // false means that the provider never performed the effect
	Receipt              json.RawMessage
	Now                  time.Time
}

// ResolveEffect records the decision and wakes the run.
func (r *Repository) ResolveEffect(ctx context.Context, p ResolveParams) error {
	return r.db.InTenant(ctx, p.Tenant, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, p.Tenant, p.RunID)
		if err != nil {
			return err
		}
		if run.Status != model.StatusEscalated {
			return ErrState
		}
		var name, hash string
		err = tx.QueryRow(ctx, `SELECT name, payload_hash FROM effects
			WHERE run_id = $1 AND command_no = $2 AND state = 'escalated'`, p.RunID, p.CommandNo).Scan(&name, &hash)
		if err != nil {
			return err
		}
		state := model.EffectNotExecuted
		if p.Succeeded {
			state = model.EffectSucceeded
		}
		events := []model.Event{{
			Type: model.EventEffectResolved, CommandNo: &p.CommandNo, Name: name, Actor: p.User,
			Payload: mustJSON(map[string]string{"decision": state, "reason": p.Reason}),
		}}
		if p.Succeeded {
			events = append(events, model.Event{
				Type: model.EventCommandDone, Completes: true, CommandNo: &p.CommandNo, Kind: string(durable.KindEffect),
				Name: name, InputHash: hash, Payload: p.Receipt, Actor: p.User,
			})
		}
		if _, err := tx.Exec(ctx, `UPDATE effects SET state = $3, attempts = 0, updated_at = $4
			WHERE run_id = $1 AND command_no = $2`, p.RunID, p.CommandNo, state, p.Now); err != nil {
			return err
		}
		if err := run.append(ctx, tx, p.Now, events...); err != nil {
			return err
		}
		return run.wake(ctx, tx, p.Now)
	})
}

// ForkParams describes a fork.
type ForkParams struct {
	Tenant, User string
	ParentID     uuid.UUID
	NewID        uuid.UUID
	AfterCommand int // the last command to reuse; 0 reuses nothing
	CodeVersion  int // 0 keeps the parent's version
	LiveEffects  bool
	Now          time.Time
}

// Fork copies the finished commands of a run into a new run. The parent is only read.
func (r *Repository) Fork(ctx context.Context, p ForkParams) (run model.Run, err error) {
	mode := model.EffectsSandbox
	if p.LiveEffects {
		mode = model.EffectsLive
	}
	err = r.db.InTenant(ctx, p.Tenant, func(tx pgx.Tx) error {
		// The first row is the start event, followed by one row per reused command.
		run, _, err = scanRun(tx.QueryRow(ctx, `INSERT INTO runs
			(id, tenant_id, workflow_id, workflow_name, code_version, queue, status, effect_mode, parent_run_id,
			 forked_from_command, input, input_ref, available_at, last_seq, llm_token_cap, llm_cost_cap_micros, created_by,
			 created_at, updated_at)
			SELECT $2, tenant_id, workflow_id, workflow_name, CASE WHEN $4 = 0 THEN code_version ELSE $4 END, queue,
				'runnable', $5, id, $3, input, input_ref, $6, $3 + 1, llm_token_cap, llm_cost_cap_micros, $7, $6, $6
			FROM runs WHERE id = $1 AND tenant_id = $8
			RETURNING `+runColumns, p.ParentID, p.NewID, p.AfterCommand, p.CodeVersion, mode, p.Now, p.User, p.Tenant))
		if err != nil {
			return err
		}
		if p.CodeVersion != 0 {
			var known bool
			err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM workflow_versions WHERE name = $1 AND version = $2)`,
				run.WorkflowName, p.CodeVersion).Scan(&known)
			if err != nil {
				return err
			}
			if !known {
				return ErrNoActiveVersion
			}
		}
		if err := appendEvents(ctx, tx, p.NewID, p.Tenant, 1, p.Now, model.Event{
			Type: model.EventForked, Actor: p.User,
			Payload: mustJSON(map[string]any{"parent_run_id": p.ParentID, "after_command": p.AfterCommand, "effect_mode": mode}),
		}); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO journal
			(run_id, seq, tenant_id, type, completes, command_no, kind, name, input_hash, schema, payload, payload_ref, error, created_at)
			SELECT $2, command_no + 1, tenant_id, type, true, command_no, kind, name, input_hash, schema, payload, payload_ref, error, $4
			FROM journal WHERE run_id = $1 AND tenant_id = $5 AND completes AND command_no <= $3`,
			p.ParentID, p.NewID, p.AfterCommand, p.Now, p.Tenant)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(p.AfterCommand) {
			return ErrInvalidFork
		}
		return nil
	})
	return run, err
}
