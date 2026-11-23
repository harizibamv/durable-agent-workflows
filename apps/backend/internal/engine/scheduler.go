package engine

import (
	"context"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"

	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/repository"
)

const (
	timerParallelism = 8
	gaugeInterval    = 15 * time.Second
	tickTimeout      = 30 * time.Second
)

// Scheduler reclaims expired leases, fires timers and relays the outbox. Several instances may run at once.
type Scheduler struct {
	Deps
	cfg  config.Scheduler
	send func(repository.OutboxEvent) error
	log  zerolog.Logger
}

// NewScheduler creates a scheduler. send delivers outbox events and must accept repeats.
func NewScheduler(d Deps, cfg config.Scheduler, send func(repository.OutboxEvent) error, log zerolog.Logger) *Scheduler {
	return &Scheduler{Deps: d, cfg: cfg, send: send, log: log}
}

// Run works until ctx ends. The tasks run separately, so a slow one does not delay the others.
func (s *Scheduler) Run(ctx context.Context) error {
	var g errgroup.Group
	g.Go(func() error { s.loop(ctx, "reclaim", s.cfg.Interval, s.Reclaim); return nil })
	g.Go(func() error { s.loop(ctx, "timers", s.cfg.Interval, s.FireTimers); return nil })
	g.Go(func() error { s.loop(ctx, "outbox", s.cfg.Interval, s.Relay); return nil })
	g.Go(func() error { s.loop(ctx, "gauges", gaugeInterval, s.Gauges); return nil })
	return g.Wait()
}

func (s *Scheduler) loop(ctx context.Context, name string, interval time.Duration, fn func(context.Context) (more bool, err error)) {
	for {
		tick, cancel := context.WithTimeout(ctx, tickTimeout)
		more, err := fn(tick)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			s.log.Error().Err(err).Str("task", name).Msg("scheduler task failed")
		}
		if more && err == nil {
			continue
		}
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return
		}
	}
}

// Reclaim releases runs whose lease expired.
func (s *Scheduler) Reclaim(ctx context.Context) (bool, error) {
	reclaimed, blocked, err := s.Repo.ReclaimExpired(ctx, s.Clock.Now(), s.cfg.BatchSize, s.cfg.MaxRecoveries)
	s.Metrics.Reclaimed.Add(float64(reclaimed + blocked))
	if reclaimed+blocked > 0 {
		s.log.Warn().Int("reclaimed", reclaimed).Int("blocked", blocked).Msg("expired leases")
	}
	return reclaimed+blocked == s.cfg.BatchSize, err
}

// FireTimers ends waits whose deadline has passed.
func (s *Scheduler) FireTimers(ctx context.Context) (bool, error) {
	due, err := s.Repo.DueWaits(ctx, s.Clock.Now(), s.cfg.BatchSize)
	if err != nil {
		return false, err
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(timerParallelism)
	for _, d := range due {
		g.Go(func() error {
			fired, err := s.Repo.FireTimer(ctx, d, s.Clock.Now())
			if err != nil {
				return err
			}
			result := "ignored"
			if fired {
				result = "fired"
			}
			s.Metrics.TimersFired.WithLabelValues(result).Inc()
			return nil
		})
	}
	return len(due) == s.cfg.BatchSize, g.Wait()
}

// Relay sends outbox events.
func (s *Scheduler) Relay(ctx context.Context) (bool, error) {
	n, err := s.Repo.RelayOutbox(ctx, s.Clock.Now(), s.cfg.BatchSize, s.send)
	s.Metrics.OutboxSent.Add(float64(n))
	return n == s.cfg.BatchSize, err
}

// Gauges refreshes the metrics that alerts depend on.
func (s *Scheduler) Gauges(ctx context.Context) (bool, error) {
	st, err := s.Repo.Stats(ctx, s.Clock.Now())
	if err != nil {
		return false, err
	}
	s.Metrics.Runs.Reset()
	for status, n := range st.Runs {
		s.Metrics.Runs.WithLabelValues(status).Set(float64(n))
	}
	s.Metrics.OldestRunnable.Set(st.OldestRunnable.Seconds())
	s.Metrics.OutboxPending.Set(float64(st.OutboxPending))
	s.Metrics.OrphanedRuns.Set(float64(st.Orphaned))
	s.Metrics.DefaultRows.Set(float64(st.DefaultRows))
	return false, nil
}
