package engine

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/lib/failpoint"
	"durable-agent-workflows/apps/backend/internal/logger"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
)

const (
	maxClaim       = 64
	releaseTimeout = 5 * time.Second
	releaseDelay   = time.Second
)

// Worker claims runs and executes them. It never claims more runs than it has free slots.
type Worker struct {
	Deps
	cfg      config.Worker
	registry *durable.Registry
	log      zerolog.Logger

	names    []string
	versions []int
	slots    chan struct{}

	mu     sync.Mutex
	active map[uuid.UUID]activation
	wg     sync.WaitGroup
}

type activation struct {
	token  int64
	cancel context.CancelCauseFunc
}

// NewWorker creates a worker for the configured versions of the registry.
func NewWorker(d Deps, cfg config.Worker, registry *durable.Registry, log zerolog.Logger) *Worker {
	w := &Worker{
		Deps: d, cfg: cfg, registry: registry, active: map[uuid.UUID]activation{},
		log: log.With().Str("worker_id", cfg.ID).Logger(), slots: make(chan struct{}, cfg.Slots),
	}
	allowed := map[int]bool{}
	for _, v := range cfg.Versions {
		allowed[v] = true
	}
	for _, def := range registry.All() {
		if len(allowed) == 0 || allowed[def.Version] {
			w.names = append(w.names, def.Name)
			w.versions = append(w.versions, def.Version)
		}
	}
	return w
}

// Run works until ctx ends. It then stops claiming, lets running steps finish for up to drain, and releases the rest.
func (w *Worker) Run(ctx context.Context, drain time.Duration) error {
	if err := w.Repo.RegisterVersions(ctx, w.names, w.versions, w.Clock.Now()); err != nil {
		return err
	}
	work, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	beats, stopBeats := context.WithCancel(work)
	var beating sync.WaitGroup
	beating.Go(func() { w.heartbeatLoop(beats) })

	w.log.Info().Strs("workflows", w.names).Ints("versions", w.versions).Int("slots", w.cfg.Slots).Msg("worker started")
	w.claimLoop(ctx, work)

	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	timer := time.NewTimer(drain)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		w.log.Warn().Msg("drain time is over; releasing unfinished runs")
		stopWork()
		<-done
	}
	stopBeats()
	beating.Wait()
	w.log.Info().Msg("worker stopped")
	return nil
}

func (w *Worker) claimLoop(ctx, work context.Context) {
	wait := w.cfg.PollMin
	for {
		// Wait for one free slot, then take any others that are free.
		select {
		case w.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		held := 1
		for held < maxClaim {
			select {
			case w.slots <- struct{}{}:
				held++
				continue
			default:
			}
			break
		}

		leases, err := w.Claim(ctx, held)
		for range held - len(leases) {
			<-w.slots
		}
		if err != nil && ctx.Err() == nil {
			w.log.Error().Err(err).Msg("claim failed")
		}
		for _, l := range leases {
			w.start(work, l)
		}
		if len(leases) > 0 {
			wait = w.cfg.PollMin
			if len(leases) == held {
				continue // there may be more work
			}
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
		if len(leases) == 0 {
			wait = min(wait*2, w.cfg.PollMax)
		}
	}
}

// Claim takes up to n due runs.
func (w *Worker) Claim(ctx context.Context, n int) ([]repository.Lease, error) {
	now := w.Clock.Now()
	leases, err := w.Repo.Claim(ctx, repository.ClaimParams{
		Worker: w.cfg.ID, Queue: w.cfg.Queue, Names: w.names, Versions: w.versions, Limit: n, Now: now, Lease: w.cfg.Lease,
	})
	for _, l := range leases {
		w.Metrics.PickupDelay.Observe(max(0, now.Sub(l.AvailableAt).Seconds()))
	}
	return leases, err
}

func (w *Worker) start(work context.Context, l repository.Lease) {
	ctx, cancel := context.WithCancelCause(work)
	w.mu.Lock()
	w.active[l.RunID] = activation{token: l.Token, cancel: cancel}
	w.mu.Unlock()
	w.Metrics.SlotsBusy.Inc()
	w.wg.Go(func() {
		defer func() {
			cancel(nil)
			w.mu.Lock()
			if w.active[l.RunID].token == l.Token {
				delete(w.active, l.RunID)
			}
			w.mu.Unlock()
			w.Metrics.SlotsBusy.Dec()
			<-w.slots
		}()
		w.Execute(ctx, l)
	})
}

// Execute runs one activation of a claimed run and stores how it ended.
func (w *Worker) Execute(ctx context.Context, l repository.Lease) durable.Outcome {
	ctx, span := otel.Tracer("engine").Start(ctx, "activation "+l.WorkflowName, trace.WithNewRoot(), trace.WithAttributes(
		attribute.String("run_id", l.RunID.String()), attribute.Int64("fencing_token", l.Token)))
	defer span.End()
	log := logger.WithTrace(ctx, w.log.With().Str("tenant_id", l.Tenant).Str("run_id", l.RunID.String()).
		Str("workflow", l.WorkflowName).Int("version", l.CodeVersion).Int64("token", l.Token).Logger())

	e := &execution{Deps: w.Deps, lease: l, snapshotEvery: w.cfg.SnapshotEvery}
	out := w.run(ctx, e)
	err := w.settle(ctx, e, out)

	w.Metrics.Activations.WithLabelValues(out.Kind.String()).Inc()
	w.Metrics.Replayed.Add(float64(out.Replayed))
	span.SetAttributes(attribute.String("outcome", out.Kind.String()), attribute.Int("replayed", out.Replayed))
	switch {
	case errors.Is(err, repository.ErrFenced), errors.Is(out.Err, repository.ErrFenced),
		errors.Is(context.Cause(ctx), repository.ErrFenced):
		log.Warn().Msg("another worker owns this run; result dropped")
	case err != nil:
		log.Error().Err(err).Msg("could not store the outcome; the lease will expire")
	case out.Kind == durable.Blocked:
		log.Error().Err(out.Err).Msg("run blocked")
	case out.Kind == durable.Abandoned:
		log.Warn().Err(out.Err).Msg("activation abandoned; run released")
	default:
		log.Debug().Str("outcome", out.Kind.String()).Int("replayed", out.Replayed).Msg("activation finished")
	}
	return out
}

func (w *Worker) run(ctx context.Context, e *execution) durable.Outcome {
	def, ok := w.registry.Get(e.lease.WorkflowName, e.lease.CodeVersion)
	if !ok {
		return durable.Outcome{Kind: durable.Abandoned, Err: errors.New("this worker does not have the requested version")}
	}
	st, err := e.state(ctx)
	if err != nil {
		return durable.Outcome{Kind: durable.Abandoned, Err: err}
	}
	return def.Run(ctx, st, e)
}

func (w *Worker) settle(ctx context.Context, e *execution, out durable.Outcome) error {
	finish := func(status string, output json.RawMessage, cause *durable.Error) error {
		payload := blob.Payload{}
		if output != nil {
			var err error
			if payload, err = e.Codec.Put(ctx, e.lease.Tenant, e.lease.RunID.String(), output); err != nil {
				return err
			}
		}
		return e.write("finish", func() error {
			return e.Repo.Finish(ctx, e.lease, status, payload, cause, e.IDs(), e.Now())
		})
	}
	switch out.Kind {
	case durable.Completed:
		return finish(model.StatusCompleted, out.Output, nil)
	case durable.Failed:
		return finish(model.StatusFailed, nil, asError(out.Err))
	case durable.Cancelled:
		return finish(model.StatusCancelled, nil, durable.ErrCancelled)
	case durable.Blocked:
		cause := durable.Error{Code: "workflow_bug", Message: limit(out.Err.Error())}
		var mismatch *durable.NonDeterminismError
		if errors.As(out.Err, &mismatch) {
			cause.Code = "non_deterministic"
			w.Metrics.Mismatches.Inc()
		}
		return e.write("block", func() error { return e.Repo.Block(ctx, e.lease, cause, e.Now()) })
	case durable.Suspended:
		return nil
	default: // Abandoned
		if errors.Is(out.Err, repository.ErrFenced) {
			return nil
		}
		// The original context may be cancelled, so releasing needs its own.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		defer cancel()
		now := e.Now()
		return e.write("release", func() error { return e.Repo.Release(ctx, e.lease, now.Add(releaseDelay), now) })
	}
}

func asError(err error) *durable.Error {
	var e *durable.Error
	if errors.As(err, &e) {
		return e
	}
	return &durable.Error{Code: durable.CodeFailed, Message: limit(err.Error())}
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.Heartbeat)
	defer ticker.Stop()
	for {
		if err := w.Heartbeat(ctx); err != nil && ctx.Err() == nil {
			w.log.Error().Err(err).Msg("heartbeat failed")
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// Heartbeat extends all held leases and stops activations whose run now belongs to another worker.
func (w *Worker) Heartbeat(ctx context.Context) error {
	failpoint.Gate()
	ctx, cancel := context.WithTimeout(ctx, w.cfg.Lease/2)
	defer cancel()
	now := w.Clock.Now()
	if err := w.Repo.WorkerAlive(ctx, w.cfg.ID, w.cfg.Queue, w.names, w.versions, now); err != nil {
		return err
	}
	w.mu.Lock()
	ids, tokens := make([]uuid.UUID, 0, len(w.active)), make([]int64, 0, len(w.active))
	for id, a := range w.active {
		ids, tokens = append(ids, id), append(tokens, a.token)
	}
	w.mu.Unlock()
	if len(ids) == 0 {
		return nil
	}
	owned, err := w.Repo.Heartbeat(ctx, ids, tokens, now.Add(w.cfg.Lease))
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, id := range ids {
		if a, ok := w.active[id]; ok && !owned[id] && a.token == tokens[i] {
			a.cancel(repository.ErrFenced)
		}
	}
	return nil
}
