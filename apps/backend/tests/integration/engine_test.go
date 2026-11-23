//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	kit "durable-agent-workflows/apps/backend/internal/testing"
)

// counter is a step that counts its executions.
type counter struct{ n atomic.Int64 }

func (c *counter) add(_ context.Context, n int) (int, error) { c.n.Add(1); return n + 1, nil }

func steps(name string, version, n int, c *counter) *durable.Definition {
	return durable.Define(name, version, func(ctx *durable.Context, v int) (int, error) {
		var err error
		for i := range n {
			if v, err = durable.Step(ctx, fmt.Sprintf("step_%d", i), c.add, v); err != nil {
				return 0, err
			}
		}
		return v, nil
	})
}

func TestR1_CommittedStepsSurviveAWorkerCrash(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	var first, second counter
	crash := true
	e.Use(durable.Define("two", 1, func(ctx *durable.Context, n int) (int, error) {
		n, err := durable.Step(ctx, "first", first.add, n)
		if err != nil {
			return 0, err
		}
		return durable.Step(ctx, "second", func(c context.Context, n int) (int, error) {
			if crash {
				crash = false
				// The lease passes to another worker while this step runs, as after a long pause.
				e.Clock.Advance(time.Minute)
				_, err := e.Scheduler().Reclaim(t.Context())
				require.NoError(t, err)
				leases, err := e.Worker("other").Claim(t.Context(), 1)
				require.NoError(t, err)
				require.Len(t, leases, 1)
				e.Worker("other").Execute(t.Context(), leases[0])
			}
			return second.add(c, n)
		}, n)
	}))
	run := e.StartRun("two", "w1", 1)
	out, _ := e.Worker("paused").Step()
	require.Equal(t, durable.Abandoned, out.Kind)
	require.ErrorIs(t, out.Err, repository.ErrFenced)
	require.Equal(t, model.StatusCompleted, e.Get(run).Status)
	require.EqualValues(t, 1, first.n.Load(), "the committed step ran once")
	require.Equal(t, 1, strings.Count(e.Types(run), model.EventCompleted))
}

func TestR3_OldFencingTokenIsRejected(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	e.Use(steps("s", 1, 1, &counter{}))
	run := e.StartRun("s", "w1", 1)
	ctx := t.Context()
	old, err := e.Worker("a").Claim(ctx, 1)
	require.NoError(t, err)
	e.Clock.Advance(time.Minute)
	_, err = e.Scheduler().Reclaim(ctx)
	require.NoError(t, err)
	current, err := e.Worker("b").Claim(ctx, 1)
	require.NoError(t, err)
	require.Greater(t, current[0].Token, old[0].Token)

	before := e.Types(run)
	l, now, cmd, id := old[0], e.Clock.Now(), durable.Command{No: 1, Kind: durable.KindEffect, Name: "x"}, e.IDs()
	writes := map[string]func() error{
		"load": func() error { _, err := e.Repo.Load(ctx, l); return err },
		"commit": func() error {
			_, err := e.Repo.Commit(ctx, l, repository.Stored{Recorded: durable.Recorded{Command: cmd}}, repository.Usage{}, nil, now)
			return err
		},
		"retry":    func() error { return e.Repo.RetryLater(ctx, l, cmd, "x", repository.Usage{}, now, now) },
		"wait":     func() error { _, err := e.Repo.RegisterWait(ctx, l, cmd, "s", now, now, id); return err },
		"intent":   func() error { _, err := e.Repo.BeginEffect(ctx, l, cmd, "k", now); return err },
		"unknown":  func() error { return e.Repo.EffectUnknown(ctx, l, cmd, "x", now, now) },
		"escalate": func() error { return e.Repo.EscalateEffect(ctx, l, cmd, "x", id, now) },
		"reserve":  func() error { return e.Repo.ReserveBudget(ctx, l, cmd, repository.Usage{Tokens: 1}, now) },
		"finish":   func() error { return e.Repo.Finish(ctx, l, model.StatusCompleted, blob.Payload{}, nil, id, now) },
		"block":    func() error { return e.Repo.Block(ctx, l, durable.Error{}, now) },
		"release":  func() error { return e.Repo.Release(ctx, l, now, now) },
	}
	for name, write := range writes {
		require.ErrorIs(t, write(), repository.ErrFenced, name)
	}
	require.Equal(t, before, e.Types(run), "rejected writes leave no trace")
	e.Worker("b").Execute(ctx, current[0])
	require.Equal(t, model.StatusCompleted, e.Get(run).Status)
}

func TestR4_MismatchBlocksAndChangesNothing(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	wait := func(step string) *durable.Definition {
		return durable.Define("s", 1, func(ctx *durable.Context, n int) (int, error) {
			n, err := durable.Step(ctx, step, (&counter{}).add, n)
			if err != nil {
				return 0, err
			}
			return n, durable.Sleep(ctx, "pause", time.Hour)
		})
	}
	e.Use(wait("old"))
	run := e.StartRun("s", "w1", 1)
	e.Worker("a").Drain()
	e.Clock.Advance(2 * time.Hour)
	_, err := e.Scheduler().FireTimers(t.Context())
	require.NoError(t, err)

	good := e.Registry
	e.Registry = durable.NewRegistry(wait("new"))
	before := len(e.History(run))
	out, _ := e.Worker("bad").Step()
	require.Equal(t, durable.Blocked, out.Kind)
	got := e.Get(run)
	require.Equal(t, model.StatusBlocked, got.Status)
	require.Contains(t, string(got.Error), "non_deterministic")
	events := e.History(run)
	require.Len(t, events, before+1, "only the lease is recorded")
	require.Equal(t, model.EventLeaseGranted, events[before].Type)

	e.Registry = good
	require.NoError(t, e.Repo.Unblock(t.Context(), kit.Tenant, run.ID, e.Clock.Now()))
	e.Worker("good").Drain()
	require.Equal(t, model.StatusCompleted, e.Get(run).Status)
}

func waitFor(name string) *durable.Definition {
	return durable.Define(name, 1, func(ctx *durable.Context, _ int) (string, error) {
		s, err := durable.WaitSignal[string](ctx, "go", time.Hour)
		if s.TimedOut {
			return "timeout", err
		}
		return "signal " + s.Payload, err
	})
}

func TestR5_WaitingHoldsNothing(t *testing.T) {
	t.Parallel()
	e := kit.New(t, func(c *config.Config) { c.Worker.Slots = 2 })
	e.Use(waitFor("w"))
	const n = 50
	var runs []model.Run
	for i := range n {
		runs = append(runs, e.StartRun("w", fmt.Sprint(i), 0))
	}
	w := e.Worker("only")
	w.Drain()
	for _, r := range runs {
		require.Equal(t, model.StatusWaiting, e.Get(r).Status)
	}
	var owned int
	require.NoError(t, e.Admin.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE lease_owner IS NOT NULL OR lease_expires_at IS NOT NULL`).Scan(&owned))
	require.Zero(t, owned)
	require.Zero(t, e.DB.App.Stat().AcquiredConns()+e.DB.System.Stat().AcquiredConns())

	// No worker exists while the signal arrives. A new one finishes the run.
	require.Equal(t, "consumed", e.Signal(runs[0], "go", "s1", "hi").State)
	e.Worker("later").Drain()
	require.Equal(t, `"signal hi"`, string(e.Get(runs[0]).Output))
}

func TestR6_SignalAndTimeoutRace(t *testing.T) {
	t.Parallel()
	const races, parallel = 1000, 16
	e := kit.New(t, func(c *config.Config) { c.Database.MaxOpenConns, c.Database.SystemMaxConns = parallel, parallel }) // a fair race
	e.Use(waitFor("w"))
	runs := make([]model.Run, races)
	var setup errgroup.Group
	setup.SetLimit(parallel)
	for i := range runs {
		setup.Go(func() error { runs[i] = e.StartRun("w", fmt.Sprint(i), 0); return nil })
	}
	require.NoError(t, setup.Wait())
	w := e.Worker("a")
	w.DrainMany(parallel)
	e.Clock.Advance(2 * time.Hour)

	var signalled, fired, ignored atomic.Int64
	jobs := make(chan model.Run)
	var wg sync.WaitGroup
	for range parallel {
		wg.Go(func() {
			for r := range jobs {
				start := make(chan struct{})
				var pair sync.WaitGroup
				pair.Go(func() {
					<-start
					if e.Signal(r, "go", "s", "x").State == "consumed" {
						signalled.Add(1)
					} else {
						ignored.Add(1)
					}
				})
				pair.Go(func() {
					<-start
					ok, err := e.Repo.FireTimer(t.Context(), repository.DueWait{RunID: r.ID, CommandNo: 1}, e.Clock.Now())
					if err != nil {
						t.Error(err)
					}
					if ok {
						fired.Add(1)
					}
				})
				close(start)
				pair.Wait()
			}
		})
	}
	for _, r := range runs {
		jobs <- r
	}
	close(jobs)
	wg.Wait()
	require.EqualValues(t, races, signalled.Load()+fired.Load())
	require.Equal(t, fired.Load(), ignored.Load(), "every losing signal is recorded as ignored")
	t.Logf("signal won %d, timer won %d", signalled.Load(), fired.Load())
	require.Positive(t, signalled.Load(), "both sides must win sometimes, or this is not a race")
	require.Positive(t, fired.Load())

	w.DrainMany(parallel)
	rows, err := e.Admin.Query(t.Context(), `SELECT string_agg(j.type, ' ' ORDER BY j.seq), r.output::text
		FROM journal j JOIN runs r ON r.id = j.run_id GROUP BY r.id, r.output::text`)
	require.NoError(t, err)
	checked := 0
	var types, out string
	_, err = pgx.ForEachRow(rows, []any{&types, &out}, func() error {
		checked++
		require.Equal(t, 1, strings.Count(types, model.EventCommandDone), types)
		require.Equal(t, 1, strings.Count(types, model.EventSignalIgnored)+strings.Count(types, model.EventTimerIgnored), types)
		require.Equal(t, strings.Contains(types, model.EventSignalIgnored), out == `"timeout"`)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, races, checked)
}

func TestSignalBeforeWaitAndDuplicates(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	e.Use(waitFor("w"))
	run := e.StartRun("w", "w1", 0)
	require.Equal(t, repository.SignalResult{State: "pending"}, e.Signal(run, "go", "s1", "early"))
	require.Equal(t, repository.SignalResult{State: "pending", Duplicate: true}, e.Signal(run, "go", "s1", "changed"))
	e.Worker("a").Drain()
	require.Equal(t, `"signal early"`, string(e.Get(run).Output))
	require.Equal(t, "ignored", e.Signal(run, "go", "s2", "late").State)
}

func TestR7_HistoryIsAppendOnly(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	e.Use(steps("s", 1, 1, &counter{}))
	run := e.StartRun("s", "w1", 1)
	for _, sql := range []string{`UPDATE journal SET type = 'x' WHERE run_id = $1`, `DELETE FROM journal WHERE run_id = $1`} {
		var pg *pgconn.PgError
		_, err := e.Admin.Exec(t.Context(), sql, run.ID) // even the owner is refused
		require.ErrorAs(t, err, &pg)
		require.Equal(t, "DW001", pg.Code)
		_, err = e.DB.System.Exec(t.Context(), sql, run.ID)
		require.ErrorAs(t, err, &pg)
	}
}

func TestSnapshotGivesTheSameResult(t *testing.T) {
	t.Parallel()
	for _, every := range []int{0, 3, 50} {
		t.Run(fmt.Sprint(every), func(t *testing.T) {
			t.Parallel()
			e := kit.New(t, func(c *config.Config) { c.Worker.SnapshotEvery = every })
			var c counter
			e.Use(durable.Define("s", 1, func(ctx *durable.Context, v int) (int, error) {
				var err error
				for i := range 20 {
					if v, err = durable.Step(ctx, "add", c.add, v); err != nil {
						return 0, err
					}
					if i%5 == 4 {
						if err := durable.Sleep(ctx, "pause", time.Minute); err != nil {
							return 0, err
						}
					}
				}
				return v, nil
			}))
			run := e.StartRun("s", "w1", 0)
			for range 5 {
				e.Worker("a").Drain()
				e.Clock.Advance(time.Hour)
				_, err := e.Scheduler().FireTimers(t.Context())
				require.NoError(t, err)
			}
			require.Equal(t, "20", string(e.Get(run).Output))
			require.EqualValues(t, 20, c.n.Load())
			var snapshots int
			require.NoError(t, e.Admin.QueryRow(t.Context(), `SELECT count(*) FROM snapshots`).Scan(&snapshots))
			require.Equal(t, every == 3, snapshots == 1)
		})
	}
}

func TestRetriesAreDurable(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	calls := 0
	e.Use(durable.Define("s", 1, func(ctx *durable.Context, n int) (int, error) {
		return durable.Step(ctx, "flaky", func(context.Context, int) (int, error) {
			if calls++; calls < 3 {
				return 0, errors.New("down")
			}
			return calls, nil
		}, n, durable.WithBackoff(time.Hour))
	}))
	run := e.StartRun("s", "w1", 1)
	w := e.Worker("a")
	_, ok := w.Step()
	require.True(t, ok)
	require.Equal(t, model.StatusRunnable, e.Get(run).Status, "a retry delay holds no slot")
	_, ok = w.Step()
	require.False(t, ok, "it is not due yet")
	e.Worker("b").Drain()
	require.Equal(t, "3", string(e.Get(run).Output))
	require.Equal(t, 2, strings.Count(e.Types(run), model.EventAttemptFailed))
}

func TestCrashLoopIsBlocked(t *testing.T) {
	t.Parallel()
	e := kit.New(t, func(c *config.Config) { c.Scheduler.MaxRecoveries = 3 })
	e.Use(steps("s", 1, 1, &counter{}))
	run := e.StartRun("s", "w1", 1)
	for range 3 {
		leases, err := e.Worker("dies").Claim(t.Context(), 1)
		require.NoError(t, err)
		require.Len(t, leases, 1)
		e.Clock.Advance(time.Minute)
		_, err = e.Scheduler().Reclaim(t.Context())
		require.NoError(t, err)
	}
	require.Equal(t, model.StatusBlocked, e.Get(run).Status)
}

func TestStartIsIdempotent(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	e.Use(steps("s", 1, 1, &counter{}))
	p := repository.StartParams{Tenant: "t", User: "u", WorkflowID: "w", WorkflowName: "s", Queue: "default",
		Input: blob.Payload{Inline: json.RawMessage("1")}, InputHash: "h", Now: e.Clock.Now(), TokenCap: 1, CostCapMicros: 1}
	const parallel = 8
	ids := make(chan string, parallel)
	var created atomic.Int64
	var wg sync.WaitGroup
	for range parallel {
		wg.Go(func() {
			p := p
			p.RunID = e.IDs()
			run, isNew, err := e.Repo.Start(t.Context(), p)
			if err != nil {
				t.Error(err)
			}
			if isNew {
				created.Add(1)
			}
			ids <- run.ID.String()
		})
	}
	wg.Wait()
	close(ids)
	require.EqualValues(t, 1, created.Load())
	first := <-ids
	for id := range ids {
		require.Equal(t, first, id)
	}
	p.RunID, p.InputHash = e.IDs(), "other"
	_, _, err := e.Repo.Start(t.Context(), p)
	require.ErrorIs(t, err, repository.ErrInputMismatch)
}

func TestRowLevelSecurity(t *testing.T) {
	t.Parallel()
	e := kit.New(t)
	e.Use(steps("s", 1, 1, &counter{}))
	e.StartRun("s", "w1", 1)
	for _, table := range []string{"workflows", "runs", "journal", "snapshots", "waits", "signals", "effects", "outbox"} {
		var n int
		require.NoError(t, e.DB.App.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&n))
		require.Zero(t, n, "%s without a tenant", table)
	}
	_, err := e.DB.App.Exec(t.Context(), `INSERT INTO outbox (id, tenant_id, run_id, type, data, occurred_at) VALUES ($1, 'x', $1, 'x', '{}', now())`, e.IDs())
	require.Error(t, err)
}
