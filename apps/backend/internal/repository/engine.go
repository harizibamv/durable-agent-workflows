package repository

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/model"
)

// Lease is temporary ownership of a run. Token is what the store checks.
type Lease struct {
	RunID        uuid.UUID
	Tenant       string
	WorkflowID   string
	WorkflowName string
	CodeVersion  int
	EffectMode   string
	Token        int64
	AvailableAt  time.Time
}

// ClaimParams describes the work a worker accepts.
type ClaimParams struct {
	Worker, Queue string
	Names         []string // parallel to Versions
	Versions      []int
	Limit         int
	Now           time.Time
	Lease         time.Duration
}

// Claim takes ownership of due runs and raises their fencing tokens.
func (r *Repository) Claim(ctx context.Context, p ClaimParams) ([]Lease, error) {
	rows, err := r.db.System.Query(ctx, `
		WITH due AS (
			SELECT id FROM runs
			WHERE status = 'runnable' AND queue = $2 AND available_at <= $6
			  AND (workflow_name, code_version) IN (SELECT * FROM unnest($3::text[], $4::int[]))
			ORDER BY available_at LIMIT $5 FOR UPDATE SKIP LOCKED
		), claimed AS (
			UPDATE runs r SET status = 'running', fencing_token = fencing_token + 1, lease_owner = $1, lease_expires_at = $7,
				last_seq = last_seq + 1, updated_at = $6
			FROM due WHERE r.id = due.id
			RETURNING r.id, r.tenant_id, r.workflow_id, r.workflow_name, r.code_version, r.effect_mode, r.fencing_token,
				r.available_at, r.last_seq
		), logged AS (
			INSERT INTO journal (run_id, seq, tenant_id, type, token, actor, created_at)
			SELECT id, last_seq, tenant_id, 'LeaseGranted', fencing_token, $1, $6 FROM claimed
		)
		SELECT id, tenant_id, workflow_id, workflow_name, code_version, effect_mode, fencing_token, available_at FROM claimed`,
		p.Worker, p.Queue, p.Names, p.Versions, p.Limit, p.Now, p.Now.Add(p.Lease))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Lease, error) {
		var l Lease
		err := row.Scan(&l.RunID, &l.Tenant, &l.WorkflowID, &l.WorkflowName, &l.CodeVersion, &l.EffectMode, &l.Token, &l.AvailableAt)
		return l, err
	})
}

// Heartbeat extends leases and returns the runs that are still owned.
func (r *Repository) Heartbeat(ctx context.Context, ids []uuid.UUID, tokens []int64, expires time.Time) (map[uuid.UUID]bool, error) {
	rows, err := r.db.System.Query(ctx, `UPDATE runs r SET lease_expires_at = $3
		FROM unnest($1::uuid[], $2::bigint[]) AS held (id, token)
		WHERE r.id = held.id AND r.fencing_token = held.token AND r.status = 'running' RETURNING r.id`, ids, tokens, expires)
	if err != nil {
		return nil, err
	}
	owned := map[uuid.UUID]bool{}
	var id uuid.UUID
	_, err = pgx.ForEachRow(rows, []any{&id}, func() error { owned[id] = true; return nil })
	return owned, err
}

// ReclaimExpired releases runs whose worker stopped sending heartbeats. A run that keeps losing its worker without making
// progress is blocked.
func (r *Repository) ReclaimExpired(ctx context.Context, now time.Time, limit, maxRecoveries int) (reclaimed, blocked int, err error) {
	rows, err := r.db.System.Query(ctx, `
		WITH expired AS (
			SELECT id, lease_owner FROM runs WHERE status = 'running' AND lease_expires_at < $1
			ORDER BY lease_expires_at LIMIT $2 FOR UPDATE SKIP LOCKED
		), released AS (
			UPDATE runs r SET lease_owner = NULL, lease_expires_at = NULL, available_at = $1, updated_at = $1,
				recoveries = recoveries + 1, last_seq = last_seq + 1,
				status = CASE WHEN recoveries + 1 >= $3 THEN 'blocked' ELSE 'runnable' END,
				error = CASE WHEN recoveries + 1 >= $3 THEN
					json_build_object('code', 'worker_crashes', 'message', 'workers keep stopping while running this workflow') END
			FROM expired WHERE r.id = expired.id
			RETURNING r.id, r.tenant_id, r.last_seq, r.fencing_token, r.status, expired.lease_owner
		), logged AS (
			INSERT INTO journal (run_id, seq, tenant_id, type, token, actor, created_at)
			SELECT id, last_seq, tenant_id, 'LeaseExpired', fencing_token, lease_owner, $1 FROM released
		)
		SELECT status FROM released`, now, limit, maxRecoveries)
	if err != nil {
		return 0, 0, err
	}
	var status string
	_, err = pgx.ForEachRow(rows, []any{&status}, func() error {
		if status == model.StatusBlocked {
			blocked++
		} else {
			reclaimed++
		}
		return nil
	})
	return reclaimed, blocked, err
}

// Release gives a run back without recording progress, for example during shutdown.
func (r *Repository) Release(ctx context.Context, l Lease, at, now time.Time) error {
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		_, err := advance(ctx, tx, l, 0, now, `status = 'runnable', lease_owner = NULL, lease_expires_at = NULL, available_at = $6`, at)
		return err
	})
}

// fenced runs fn as the run's tenant.
func (r *Repository) fenced(ctx context.Context, l Lease, fn func(pgx.Tx) error) error {
	return r.db.InTenant(ctx, l.Tenant, fn)
}

// advance is the fencing check. It reserves n sequence numbers and applies extra assignments, but only if the lease still
// owns the run. Extra assignments may use $5 for the current time and further numbers for args.
func advance(ctx context.Context, tx pgx.Tx, l Lease, n int, now time.Time, set string, args ...any) (guard, error) {
	if set != "" {
		set = ", " + set
	}
	var g guard
	err := tx.QueryRow(ctx, `UPDATE runs SET last_seq = last_seq + $4, updated_at = $5`+set+`
		WHERE id = $1 AND tenant_id = $2 AND fencing_token = $3 AND status = 'running'
		RETURNING last_seq, cancel_requested`,
		append([]any{l.RunID, l.Tenant, l.Token, n, now}, args...)...).Scan(&g.lastSeq, &g.cancel)
	if errors.Is(err, pgx.ErrNoRows) {
		return g, ErrFenced
	}
	return g, err
}

type guard struct {
	lastSeq int64
	cancel  bool
}

const releaseLease = `lease_owner = NULL, lease_expires_at = NULL`

// Usage corrects a model budget reservation once the real usage is known.
type Usage struct{ Tokens, CostMicros int64 }

// Stored is a finished command with its payload as kept in the database.
type Stored struct {
	durable.Recorded

	Payload blob.Payload `json:"payload"`
}

// Snapshot is a compact copy of all finished commands.
type Snapshot struct {
	Commands []Stored `json:"commands"`
}

// Loaded is what a worker needs to resume a run.
type Loaded struct {
	Input           blob.Payload
	Commands        []Stored
	Open            *durable.Command
	Effect          *durable.EffectState
	FailedAttempts  int
	CancelRequested bool
	EventsRead      int
}

// Load reads the state of a claimed run.
func (r *Repository) Load(ctx context.Context, l Lease) (out Loaded, err error) {
	err = r.fenced(ctx, l, func(tx pgx.Tx) error {
		var input []byte
		var state []byte
		var upto int64
		err := tx.QueryRow(ctx, `SELECT r.input, COALESCE(r.input_ref, ''), r.cancel_requested, COALESCE(s.upto_seq, 0), s.state
			FROM runs r LEFT JOIN snapshots s ON s.run_id = r.id
			WHERE r.id = $1 AND r.tenant_id = $2 AND r.fencing_token = $3 AND r.status = 'running'`,
			l.RunID, l.Tenant, l.Token).Scan(&input, &out.Input.Ref, &out.CancelRequested, &upto, &state)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrFenced
		}
		if err != nil {
			return err
		}
		out.Input.Inline = input
		if len(state) > 0 {
			if out.Commands, err = unpack(state); err != nil {
				return fmt.Errorf("read snapshot: %w", err)
			}
		}
		events, err := readEvents(ctx, tx, l.Tenant, l.RunID, upto, nil)
		if err != nil {
			return err
		}
		out.EventsRead = len(events)
		if err := out.apply(events); err != nil {
			return err
		}
		if out.Open == nil || out.Open.Kind != durable.KindEffect {
			return nil
		}
		var st durable.EffectState
		var effectState string
		err = tx.QueryRow(ctx, `SELECT idem_key, attempts, created_at, state FROM effects WHERE run_id = $1 AND command_no = $2`,
			l.RunID, out.Open.No).Scan(&st.Key, &st.Attempts, &st.CreatedAt, &effectState)
		st.NotExecuted = effectState == model.EffectNotExecuted
		out.Effect = &st
		return err
	})
	return out, err
}

// apply folds journal events into the state.
func (s *Loaded) apply(events []model.Event) error {
	for _, e := range events {
		if e.CommandNo == nil {
			continue
		}
		cmd := durable.Command{No: *e.CommandNo, Kind: durable.Kind(e.Kind), Name: e.Name, InputHash: e.InputHash}
		switch {
		case e.Completes:
			if cmd.No != len(s.Commands)+1 {
				return fmt.Errorf("history is damaged: command %d follows command %d", cmd.No, len(s.Commands))
			}
			rec := Stored{Recorded: durable.Recorded{Command: cmd, Schema: e.Schema}, Payload: blob.Payload{Inline: e.Payload, Ref: e.PayloadRef}}
			if len(e.Error) > 0 {
				rec.Err = &durable.Error{}
				if err := json.Unmarshal(e.Error, rec.Err); err != nil {
					return err
				}
			}
			s.Commands = append(s.Commands, rec)
			s.Open, s.FailedAttempts = nil, 0
		case e.Type == model.EventAttemptFailed:
			s.Open = &cmd
			s.FailedAttempts++
		case e.Type == model.EventWaitRegistered, e.Type == model.EventEffectIntent, e.Type == model.EventLLMReserved:
			s.Open = &cmd
		}
	}
	return nil
}

func pack(commands []Stored) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := json.NewEncoder(zw).Encode(Snapshot{Commands: commands}); err != nil {
		return nil, err
	}
	err := zw.Close()
	return buf.Bytes(), err
}

func unpack(state []byte) ([]Stored, error) {
	zr, err := gzip.NewReader(bytes.NewReader(state))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	var s Snapshot
	err = json.Unmarshal(raw, &s)
	return s.Commands, err
}

func doneEvent(rec Stored, token int64) model.Event {
	e := model.Event{
		Type: model.EventCommandDone, Completes: true, CommandNo: &rec.No, Kind: string(rec.Kind), Name: rec.Name,
		InputHash: rec.InputHash, Schema: rec.Schema, Payload: rec.Payload.Inline, PayloadRef: rec.Payload.Ref, Token: &token,
	}
	if rec.Err != nil {
		e.Error = mustJSON(rec.Err)
	}
	return e
}

func commandEvent(kind string, cmd durable.Command, token int64) model.Event {
	return model.Event{
		Type: kind, CommandNo: &cmd.No, Kind: string(cmd.Kind), Name: cmd.Name, InputHash: cmd.InputHash, Token: &token,
	}
}

// Commit records a finished command. When snapshot is not nil it also stores all commands so far.
func (r *Repository) Commit(ctx context.Context, l Lease, rec Stored, use Usage, snapshot []Stored, now time.Time) (cancel bool, err error) {
	var packed []byte
	if snapshot != nil {
		if packed, err = pack(snapshot); err != nil {
			return false, err
		}
	}
	err = r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, `recoveries = 0, llm_tokens_used = llm_tokens_used + $6,
			llm_cost_micros = llm_cost_micros + $7`, use.Tokens, use.CostMicros)
		if err != nil {
			return err
		}
		cancel = g.cancel
		if err := appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, doneEvent(rec, l.Token)); err != nil {
			return err
		}
		if rec.Kind == durable.KindEffect {
			state := model.EffectSucceeded
			if rec.Err != nil {
				state = model.EffectRejected
			}
			if err := setEffect(ctx, tx, l, rec.No, state, "", 0, now); err != nil {
				return err
			}
		}
		if packed == nil {
			return nil
		}
		_, err = tx.Exec(ctx, `INSERT INTO snapshots (run_id, tenant_id, upto_seq, upto_command, state, created_at)
			VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (run_id) DO UPDATE
			SET upto_seq = excluded.upto_seq, upto_command = excluded.upto_command, state = excluded.state,
				created_at = excluded.created_at`, l.RunID, l.Tenant, g.lastSeq, rec.No, packed, now)
		return err
	})
	return cancel, err
}

func setEffect(ctx context.Context, tx pgx.Tx, l Lease, no int, state, lastError string, addAttempts int, now time.Time) error {
	tag, err := tx.Exec(ctx, `UPDATE effects SET state = $3, last_error = COALESCE($4, last_error), attempts = attempts + $5,
		updated_at = $6 WHERE run_id = $1 AND command_no = $2`, l.RunID, no, state, textArg(lastError), addAttempts, now)
	if err == nil && tag.RowsAffected() != 1 {
		return fmt.Errorf("effect %d has no intent record", no)
	}
	return err
}

// RetryLater records a failed attempt and releases the run until the given time.
func (r *Repository) RetryLater(ctx context.Context, l Lease, cmd durable.Command, cause string, use Usage, at, now time.Time) error {
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, `status = 'runnable', recoveries = 0, available_at = $6, `+releaseLease+`,
			llm_tokens_used = llm_tokens_used + $7, llm_cost_micros = llm_cost_micros + $8`, at, use.Tokens, use.CostMicros)
		if err != nil {
			return err
		}
		e := commandEvent(model.EventAttemptFailed, cmd, l.Token)
		e.Error = mustJSON(durable.Error{Code: durable.CodeFailed, Message: cause})
		return appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, e)
	})
}

// RegisterWait stores a wait and releases the run, unless a matching signal is already stored. In that case the wait ends
// at once and the run stays owned.
func (r *Repository) RegisterWait(
	ctx context.Context, l Lease, cmd durable.Command, signal string, fireAt, now time.Time, outboxID uuid.UUID,
) (done *Stored, err error) {
	err = r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, `recoveries = 0`)
		if err != nil {
			return err
		}
		if g.cancel {
			return durable.ErrCancelRequested // rolls back
		}
		if err := appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, func() model.Event {
			e := commandEvent(model.EventWaitRegistered, cmd, l.Token)
			e.Payload = mustJSON(map[string]any{"signal": signal, "fire_at": fireAt})
			return e
		}()); err != nil {
			return err
		}
		insertWait := func(state string) error {
			_, err := tx.Exec(ctx, `INSERT INTO waits (run_id, command_no, tenant_id, kind, name, input_hash, signal_name, fire_at, state)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, l.RunID, cmd.No, l.Tenant, string(cmd.Kind), cmd.Name, cmd.InputHash,
				textArg(signal), fireAt, state)
			return err
		}

		if signal != "" {
			var res durable.WaitResult
			var payload []byte
			err := tx.QueryRow(ctx, `UPDATE signals SET state = 'consumed' WHERE run_id = $1 AND signal_id =
				(SELECT signal_id FROM signals WHERE run_id = $1 AND name = $2 AND state = 'pending' ORDER BY received_at, signal_id LIMIT 1)
				RETURNING signal_id, sender, payload`, l.RunID, signal).Scan(&res.SignalID, &res.Sender, &payload)
			if err == nil {
				res.Payload = payload
				done = &Stored{Recorded: durable.Recorded{Command: cmd}, Payload: blob.Payload{Inline: mustJSON(res)}}
				g, err := advance(ctx, tx, l, 1, now, "")
				if err != nil {
					return err
				}
				if err := appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, doneEvent(*done, l.Token)); err != nil {
					return err
				}
				return insertWait("signalled")
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}

		if err := insertWait("open"); err != nil {
			return err
		}
		if signal != "" && l.EffectMode == model.EffectsLive {
			data := map[string]any{"signal": signal, "workflow_id": l.WorkflowID, "deadline": fireAt}
			if err := addOutbox(ctx, tx, outboxID, l.Tenant, l.RunID, model.OutboxSignalRequested, data, now); err != nil {
				return err
			}
		}
		_, err = advance(ctx, tx, l, 0, now, `status = 'waiting', `+releaseLease)
		return err
	})
	if err != nil {
		return nil, err
	}
	return done, nil
}

// BeginEffect records the intent to perform an external action. If another run of the workflow may have performed it under
// the same key, that attempt is returned.
func (r *Repository) BeginEffect(
	ctx context.Context, l Lease, cmd durable.Command, key string, now time.Time,
) (earlier *durable.EffectState, err error) {
	mode := "live"
	if l.EffectMode == model.EffectsSandbox {
		mode = "simulated"
	}
	err = r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, "")
		if err != nil {
			return err
		}
		if mode == "live" {
			var first *time.Time
			err := tx.QueryRow(ctx, `SELECT min(created_at) FROM effects WHERE tenant_id = $1 AND idem_key = $2 AND run_id <> $3
				AND mode = 'live' AND state NOT IN ('rejected', 'not_executed')`, l.Tenant, key, l.RunID).Scan(&first)
			if err != nil {
				return err
			}
			if first != nil {
				earlier = &durable.EffectState{Key: key, CreatedAt: *first}
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO effects
			(run_id, command_no, tenant_id, name, idem_key, payload_hash, mode, state, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8, $8)
			ON CONFLICT (run_id, command_no) DO UPDATE SET state = 'pending', updated_at = $8`,
			l.RunID, cmd.No, l.Tenant, cmd.Name, key, cmd.InputHash, mode, now); err != nil {
			return err
		}
		e := commandEvent(model.EventEffectIntent, cmd, l.Token)
		e.Payload = mustJSON(map[string]string{"key": key, "mode": mode})
		return appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, e)
	})
	return earlier, err
}

// EffectUnknown records an unclear outcome and releases the run until the given time.
func (r *Repository) EffectUnknown(ctx context.Context, l Lease, cmd durable.Command, cause string, at, now time.Time) error {
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, `status = 'runnable', recoveries = 0, available_at = $6, `+releaseLease, at)
		if err != nil {
			return err
		}
		if err := setEffect(ctx, tx, l, cmd.No, model.EffectUnknown, cause, 1, now); err != nil {
			return err
		}
		e := commandEvent(model.EventEffectUnknown, cmd, l.Token)
		e.Error = mustJSON(durable.Error{Code: "unknown_outcome", Message: cause})
		return appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, e)
	})
}

// EscalateEffect stops the run until a person decides.
func (r *Repository) EscalateEffect(ctx context.Context, l Lease, cmd durable.Command, reason string, outboxID uuid.UUID, now time.Time) error {
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		errJSON := mustJSON(durable.Error{Code: "effect_escalated", Message: reason})
		g, err := advance(ctx, tx, l, 1, now, `status = 'escalated', error = $6, `+releaseLease, string(errJSON))
		if err != nil {
			return err
		}
		if err := setEffect(ctx, tx, l, cmd.No, model.EffectEscalated, reason, 0, now); err != nil {
			return err
		}
		e := commandEvent(model.EventEffectEscalated, cmd, l.Token)
		e.Error = errJSON
		if err := appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, e); err != nil {
			return err
		}
		if l.EffectMode == model.EffectsSandbox {
			return nil
		}
		return addOutbox(ctx, tx, outboxID, l.Tenant, l.RunID, model.OutboxRunEscalated,
			map[string]any{"workflow_id": l.WorkflowID, "command_no": cmd.No, "effect": cmd.Name}, now)
	})
}

// ReserveBudget reserves the worst case of a model call. It returns durable.ErrBudgetExceeded if the cap would be passed.
func (r *Repository) ReserveBudget(ctx context.Context, l Lease, cmd durable.Command, use Usage, now time.Time) error {
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, `llm_tokens_used = llm_tokens_used + $6, llm_cost_micros = llm_cost_micros + $7`,
			use.Tokens, use.CostMicros)
		if err != nil {
			return err
		}
		var within bool
		if err := tx.QueryRow(ctx, `SELECT llm_tokens_used <= llm_token_cap AND llm_cost_micros <= llm_cost_cap_micros
			FROM runs WHERE id = $1`, l.RunID).Scan(&within); err != nil {
			return err
		}
		if !within {
			return durable.ErrBudgetExceeded // rolls back
		}
		e := commandEvent(model.EventLLMReserved, cmd, l.Token)
		e.Payload = mustJSON(map[string]int64{"tokens": use.Tokens, "cost_micros": use.CostMicros})
		return appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, e)
	})
}

// Finish closes a run.
func (r *Repository) Finish(
	ctx context.Context, l Lease, status string, output blob.Payload, cause *durable.Error, outboxID uuid.UUID, now time.Time,
) error {
	types := map[string][2]string{
		model.StatusCompleted: {model.EventCompleted, model.OutboxRunCompleted},
		model.StatusFailed:    {model.EventFailed, model.OutboxRunFailed},
		model.StatusCancelled: {model.EventCancelled, model.OutboxRunCancelled},
	}[status]
	var errJSON json.RawMessage
	if cause != nil {
		errJSON = mustJSON(cause)
	}
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		g, err := advance(ctx, tx, l, 1, now, `status = $6, closed_at = $5, output = $7, output_ref = $8, error = $9, `+releaseLease,
			status, jsonArg(output.Inline), textArg(output.Ref), jsonArg(errJSON))
		if err != nil {
			return err
		}
		if err := appendEvents(ctx, tx, l.RunID, l.Tenant, g.lastSeq, now, model.Event{
			Type: types[0], Payload: output.Inline, PayloadRef: output.Ref, Error: errJSON, Token: &l.Token,
		}); err != nil {
			return err
		}
		if l.EffectMode == model.EffectsSandbox {
			return nil
		}
		return addOutbox(ctx, tx, outboxID, l.Tenant, l.RunID, types[1], map[string]any{"workflow_id": l.WorkflowID}, now)
	})
}

// Block stops a run whose code does not match its history. It writes no journal event.
func (r *Repository) Block(ctx context.Context, l Lease, cause durable.Error, now time.Time) error {
	return r.fenced(ctx, l, func(tx pgx.Tx) error {
		_, err := advance(ctx, tx, l, 0, now, `status = 'blocked', error = $6, `+releaseLease, string(mustJSON(cause)))
		return err
	})
}

// DueWait is a wait whose deadline has passed.
type DueWait struct {
	RunID     uuid.UUID
	CommandNo int
}

// DueWaits lists expired waits without locking them.
func (r *Repository) DueWaits(ctx context.Context, now time.Time, limit int) ([]DueWait, error) {
	rows, err := r.db.System.Query(ctx, `SELECT run_id, command_no FROM waits WHERE state = 'open' AND fire_at <= $1
		ORDER BY fire_at LIMIT $2`, now, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[DueWait])
}

// FireTimer ends a wait by timeout. If a signal won, the timer is recorded as ignored. It returns false in that case.
func (r *Repository) FireTimer(ctx context.Context, d DueWait, now time.Time) (fired bool, err error) {
	err = pgx.BeginFunc(ctx, r.db.System, func(tx pgx.Tx) error {
		run, err := scanLocked(tx.QueryRow(ctx, `SELECT `+lockColumns+` FROM runs WHERE id = $1 FOR UPDATE`, d.RunID))
		if err != nil {
			return err
		}
		var w openWait
		var state string
		err = tx.QueryRow(ctx, `SELECT command_no, kind, name, input_hash, fire_at, state FROM waits
			WHERE run_id = $1 AND command_no = $2`, d.RunID, d.CommandNo).
			Scan(&w.commandNo, &w.kind, &w.name, &w.inputHash, &w.fireAt, &state)
		if err != nil {
			return err
		}
		if state == "signalled" {
			return run.append(ctx, tx, now, model.Event{Type: model.EventTimerIgnored, CommandNo: &d.CommandNo, Actor: "scheduler"})
		}
		if state != "open" || run.Status != model.StatusWaiting {
			return nil // another scheduler fired it, or the run was cancelled
		}
		fired = true
		if err := run.append(ctx, tx, now, w.done(durable.WaitResult{TimedOut: true})); err != nil {
			return err
		}
		return endWait(ctx, tx, &run, w, "timed_out", now)
	})
	return fired, err
}

// OutboxEvent is a message waiting to be relayed.
type OutboxEvent struct {
	ID         uuid.UUID       `json:"event_id"`
	Tenant     string          `json:"tenant_id"`
	RunID      uuid.UUID       `json:"run_id"`
	Type       string          `json:"type"`
	Data       json.RawMessage `json:"data"`
	OccurredAt time.Time       `json:"occurred_at"`
}

// RelayOutbox sends unsent events and marks those that were accepted. A crash after sending causes a repeat, so consumers
// must deduplicate on the event ID.
func (r *Repository) RelayOutbox(ctx context.Context, now time.Time, limit int, send func(OutboxEvent) error) (sent int, err error) {
	err = pgx.BeginFunc(ctx, r.db.System, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id, tenant_id, run_id, type, data, occurred_at FROM outbox
			WHERE sent_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OutboxEvent, error) {
			var e OutboxEvent
			var data []byte
			err := row.Scan(&e.ID, &e.Tenant, &e.RunID, &e.Type, &data, &e.OccurredAt)
			e.Data = data
			return e, err
		})
		if err != nil {
			return err
		}
		var ids []uuid.UUID
		var sendErr error
		for _, e := range events {
			if sendErr = send(e); sendErr != nil {
				break // keep what was sent, retry the rest later
			}
			ids = append(ids, e.ID)
		}
		if len(ids) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = $2 WHERE id = ANY($1)`, ids, now); err != nil {
				return err
			}
		}
		sent = len(ids)
		if sent == 0 {
			return sendErr
		}
		return nil
	})
	return sent, err
}
