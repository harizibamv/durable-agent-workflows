// Package engine runs workflows: it claims runs, executes them against the journal and fires timers.
package engine

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/lib/clock"
	"durable-agent-workflows/apps/backend/internal/lib/failpoint"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	"durable-agent-workflows/apps/backend/internal/telemetry"
)

// NewID creates a time-ordered unique ID.
func NewID() uuid.UUID { return uuid.Must(uuid.NewV7()) }

// Deps are the parts shared by workers and schedulers.
type Deps struct {
	Repo    *repository.Repository
	Codec   blob.Codec
	Clock   clock.Clock
	IDs     func() uuid.UUID
	Metrics *telemetry.Metrics
}

// execution implements durable.Executor for one activation. It is used by one goroutine at a time.
type execution struct {
	Deps
	lease         repository.Lease
	loaded        repository.Loaded
	cancel        bool
	usage         repository.Usage // budget correction, saved with the next write
	snapshotEvery int
}

func (e *execution) Info() durable.Info {
	return durable.Info{
		TenantID: e.lease.Tenant, WorkflowID: e.lease.WorkflowID, WorkflowName: e.lease.WorkflowName,
		RunID: e.lease.RunID.String(), CodeVersion: e.lease.CodeVersion, Sandbox: e.lease.EffectMode == model.EffectsSandbox,
	}
}

func (e *execution) Now() time.Time        { return e.Clock.Now() }
func (e *execution) NewID() string         { return e.IDs().String() }
func (e *execution) CancelRequested() bool { return e.cancel }

// write wraps every fenced write with timing, metrics and kill points.
func (e *execution) write(op string, fn func() error) error {
	failpoint.Hit("before-write:" + op)
	start := time.Now()
	err := fn()
	e.Metrics.StoreWrite.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if errors.Is(err, repository.ErrFenced) {
		e.Metrics.FencedWrites.Inc()
	}
	failpoint.Hit("after-write:" + op)
	return err
}

func (e *execution) Commit(ctx context.Context, rec durable.Recorded) error {
	payload, err := e.Codec.Put(ctx, e.lease.Tenant, e.lease.RunID.String(), rec.Output)
	if err != nil {
		return err
	}
	stored := repository.Stored{Recorded: rec, Payload: payload}
	stored.Output = nil
	commands := append(e.loaded.Commands, stored) //nolint:gocritic // assigned back only after the write succeeds
	var snapshot []repository.Stored
	if e.snapshotEvery > 0 && len(commands)%e.snapshotEvery == 0 {
		snapshot = commands
	}
	err = e.write("commit_"+string(rec.Kind), func() error {
		cancel, err := e.Repo.Commit(ctx, e.lease, stored, e.usage, snapshot, e.Now())
		e.cancel = e.cancel || cancel
		return err
	})
	if err != nil {
		return err
	}
	e.usage = repository.Usage{}
	e.loaded.Commands = commands
	return nil
}

func (e *execution) FailedAttempts(no int) int {
	if e.loaded.Open != nil && e.loaded.Open.No == no {
		return e.loaded.FailedAttempts
	}
	return 0
}

func (e *execution) RetryLater(ctx context.Context, cmd durable.Command, cause error, delay time.Duration) error {
	return e.write("retry", func() error {
		now := e.Now()
		return e.Repo.RetryLater(ctx, e.lease, cmd, limit(cause.Error()), e.usage, now.Add(delay), now)
	})
}

func (e *execution) RegisterWait(ctx context.Context, cmd durable.Command, signal string, fireAt time.Time) (rec *durable.Recorded, err error) {
	err = e.write("wait", func() error {
		done, err := e.Repo.RegisterWait(ctx, e.lease, cmd, signal, fireAt, e.Now(), e.IDs())
		if done != nil {
			e.loaded.Commands = append(e.loaded.Commands, *done)
			full := done.Recorded
			full.Output = done.Payload.Inline
			rec = &full
		}
		return err
	})
	return rec, err
}

func (e *execution) Effect(no int) *durable.EffectState {
	if e.loaded.Open == nil || e.loaded.Open.No != no || e.loaded.Effect == nil {
		return nil
	}
	if !e.loaded.Effect.NotExecuted {
		e.Metrics.Reconciliations.Inc()
	}
	return e.loaded.Effect
}

func (e *execution) BeginEffect(ctx context.Context, cmd durable.Command, key string) (earlier *durable.EffectState, err error) {
	err = e.write("effect_intent", func() (err error) {
		earlier, err = e.Repo.BeginEffect(ctx, e.lease, cmd, key, e.Now())
		return err
	})
	return earlier, err
}

func (e *execution) EffectUnknown(ctx context.Context, cmd durable.Command, cause error, delay time.Duration) error {
	return e.write("effect_unknown", func() error {
		now := e.Now()
		return e.Repo.EffectUnknown(ctx, e.lease, cmd, limit(cause.Error()), now.Add(delay), now)
	})
}

func (e *execution) EscalateEffect(ctx context.Context, cmd durable.Command, reason string) error {
	e.Metrics.Escalations.Inc()
	return e.write("effect_escalate", func() error {
		return e.Repo.EscalateEffect(ctx, e.lease, cmd, reason, e.IDs(), e.Now())
	})
}

func (e *execution) Reserve(ctx context.Context, cmd durable.Command, tokens, costMicros int64) error {
	return e.write("llm_reserve", func() error {
		return e.Repo.ReserveBudget(ctx, e.lease, cmd, repository.Usage{Tokens: tokens, CostMicros: costMicros}, e.Now())
	})
}

func (e *execution) Settle(_ context.Context, _ durable.Command, reservedTokens, reservedCost, usedTokens, usedCost int64) error {
	e.usage.Tokens += usedTokens - reservedTokens
	e.usage.CostMicros += usedCost - reservedCost
	return nil
}

// state loads the run and fetches payloads kept outside the database.
func (e *execution) state(ctx context.Context) (durable.State, error) {
	var st durable.State
	loaded, err := e.Repo.Load(ctx, e.lease)
	if err != nil {
		return st, err
	}
	e.loaded, e.cancel = loaded, loaded.CancelRequested
	if st.Input, err = e.Codec.Get(ctx, loaded.Input); err != nil {
		return st, err
	}
	st.Open = loaded.Open
	st.History = make([]durable.Recorded, len(loaded.Commands))
	for i, c := range loaded.Commands {
		st.History[i] = c.Recorded
		if st.History[i].Output, err = e.Codec.Get(ctx, c.Payload); err != nil {
			return st, err
		}
	}
	return st, nil
}

func limit(s string) string {
	const maxLen = 2000
	if len(s) > maxLen {
		return s[:maxLen]
	}
	return s
}
