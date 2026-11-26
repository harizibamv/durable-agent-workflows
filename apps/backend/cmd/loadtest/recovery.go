package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/engine"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
)

type stepOutput struct {
	Value int    `json:"value"`
	Note  string `json:"note"`
}

// recovery builds runs whose history has a given number of finished steps, wakes them, and times a worker that has never
// seen them: claim, load, replay, and the write that ends the run.
func (t *test) recovery(ctx context.Context, runs int) error {
	const name = "load_recovery"
	note := strings.Repeat("x", 200)
	def := durable.Define(name, 1, func(c *durable.Context, steps int) (int, error) {
		sum := 0
		for i := range steps {
			out, err := durable.Step(c, "work", func(context.Context, int) (stepOutput, error) { return stepOutput{i, note}, nil }, i)
			if err != nil {
				return 0, err
			}
			sum += out.Value
		}
		_, err := durable.WaitSignal[bool](c, "go", time.Hour)
		return sum, err
	})
	t.Registry = durable.NewRegistry(def)
	if err := t.Repo.RegisterVersions(ctx, []string{name}, []int{1}, t.Clock.Now()); err != nil {
		return err
	}
	for _, steps := range []int{10, 100, 1000} {
		for _, every := range []int{0, 50} {
			if err := t.recoveryCell(ctx, name, steps, every, runs); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *test) recoveryCell(ctx context.Context, name string, steps, every, runs int) error {
	cfg := t.Config.Worker
	cfg.Queue, cfg.SnapshotEvery, cfg.Lease = fmt.Sprintf("recovery-%d-%d-%d", steps, every, time.Now().Unix()), every, 10*time.Minute
	w := engine.NewWorker(t.Deps, cfg, t.Registry, zerolog.Nop())
	ids := make([]model.Run, runs)
	for i := range ids {
		id := fmt.Sprintf("%s-%d", cfg.Queue, i)
		payload, err := t.Codec.Put(ctx, tenant, id, json.RawMessage(fmt.Sprint(steps)))
		if err != nil {
			return err
		}
		if ids[i], _, err = t.Repo.Start(ctx, repository.StartParams{Tenant: tenant, User: "loadtest", WorkflowID: id, WorkflowName: name,
			Queue: cfg.Queue, Input: payload, InputHash: id, RunID: t.IDs(), Now: t.Clock.Now(), TokenCap: 1, CostCapMicros: 1}); err != nil {
			return err
		}
	}
	next := func() (durable.Outcome, time.Duration, error) {
		start := time.Now()
		leases, err := w.Claim(ctx, 1)
		if err != nil {
			return durable.Outcome{}, 0, err
		}
		if len(leases) != 1 {
			return durable.Outcome{}, 0, fmt.Errorf("claimed %d runs, want 1", len(leases))
		}
		out := w.Execute(ctx, leases[0])
		return out, time.Since(start), nil
	}
	// Only the resuming below is measured, so the histories may be written in parallel.
	const parallel = 16
	prepare, pctx := errgroup.WithContext(ctx)
	prepare.SetLimit(parallel)
	for range ids {
		prepare.Go(func() error {
			leases, err := w.Claim(pctx, 1)
			if err != nil {
				return err
			}
			for _, l := range leases {
				if out := w.Execute(pctx, l); out.Kind != durable.Suspended {
					return fmt.Errorf("prepare: %v %w", out.Kind, out.Err)
				}
			}
			return nil
		})
	}
	if err := prepare.Wait(); err != nil {
		return err
	}
	for _, r := range ids {
		if _, err := t.Repo.Signal(ctx, repository.SignalParams{Tenant: tenant, Sender: "x", Name: "go", SignalID: "s", RunID: r.ID,
			Payload: json.RawMessage("true"), Now: t.Clock.Now()}); err != nil {
			return err
		}
	}
	var total []time.Duration
	for range ids {
		out, took, err := next()
		if err != nil {
			return err
		}
		if out.Kind != durable.Completed || out.Replayed != steps+1 {
			return fmt.Errorf("resume: %v after %d replayed commands: %w", out.Kind, out.Replayed, out.Err)
		}
		total = append(total, took)
	}
	label := "no snapshots"
	if every > 0 {
		label = fmt.Sprintf("snapshot every %d", every)
	}
	summary(fmt.Sprintf("%d steps, %s", steps, label), total)
	return nil
}
