package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/engine"
	"durable-agent-workflows/apps/backend/internal/lib/external"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
)

// Asynq task types.
const (
	TaskEvent     = "outbox:event"
	TaskRetention = "maintenance:retention"

	QueueEvents      = "events"
	QueueMaintenance = "maintenance"

	eventTimeout     = 30 * time.Second
	eventMaxRetry    = 10
	retentionTimeout = 10 * time.Minute
	retentionBatch   = 200
	partitionsAhead  = 5
)

// EventSender relays outbox events to Asynq. The event ID is the task ID, so a repeat while the first is queued is ignored.
func EventSender(client *asynq.Client) func(repository.OutboxEvent) error {
	return func(e repository.OutboxEvent) error {
		raw, err := json.Marshal(e)
		if err != nil {
			return err
		}
		_, err = client.Enqueue(asynq.NewTask(TaskEvent, raw), asynq.TaskID(e.ID.String()), asynq.Queue(QueueEvents),
			asynq.MaxRetry(eventMaxRetry), asynq.Timeout(eventTimeout))
		if errors.Is(err, asynq.ErrTaskIDConflict) {
			return nil
		}
		return err
	}
}

// Jobs handles background tasks. Every handler can run more than once.
type Jobs struct {
	engine.Deps
	External *external.Client
	Config   config.Retention
	Log      zerolog.Logger
}

// Mux routes tasks to handlers.
func (j *Jobs) Mux() *asynq.ServeMux {
	mux := asynq.NewServeMux()
	mux.Use(func(next asynq.Handler) asynq.Handler {
		return asynq.HandlerFunc(func(ctx context.Context, t *asynq.Task) error {
			err := next.ProcessTask(ctx, t)
			if err != nil {
				j.Metrics.JobFailures.WithLabelValues(t.Type()).Inc()
				j.Log.Error().Err(err).Str("task", t.Type()).Msg("job failed")
			}
			return err
		})
	})
	mux.HandleFunc(TaskEvent, j.deliver)
	mux.HandleFunc(TaskRetention, func(ctx context.Context, _ *asynq.Task) error { return j.Retention(ctx) })
	return mux
}

// deliver passes an event to the notifier, which deduplicates on the event ID.
func (j *Jobs) deliver(ctx context.Context, t *asynq.Task) error {
	var e repository.OutboxEvent
	if err := json.Unmarshal(t.Payload(), &e); err != nil {
		return fmt.Errorf("%w: unreadable event", asynq.SkipRetry)
	}
	return j.External.Notify(ctx, e.ID.String(), e)
}

// Archive is the stored form of a finished run.
type Archive struct {
	TenantID string        `json:"tenant_id"`
	Run      model.Run     `json:"run"`
	Events   []model.Event `json:"events"`
}

// Retention creates partitions ahead of time, archives old runs, drops old journal partitions and deletes old rows.
func (j *Jobs) Retention(ctx context.Context) error {
	now := j.Clock.Now()
	if _, err := j.Repo.EnsurePartitions(ctx, now, partitionsAhead); err != nil {
		return fmt.Errorf("create partitions: %w", err)
	}
	cutoff := now.Add(-j.Config.Journal)
	for {
		batch, err := j.Repo.ArchiveCandidates(ctx, cutoff, retentionBatch)
		if err != nil {
			return fmt.Errorf("read runs to archive: %w", err)
		}
		for _, c := range batch {
			if err := j.archive(ctx, c); err != nil {
				return err
			}
			if err := j.Repo.MarkArchived(ctx, c.Run.ID, now); err != nil {
				return err
			}
		}
		if len(batch) < retentionBatch {
			break
		}
	}
	if _, err := j.Repo.DropPartitions(ctx, cutoff); err != nil {
		return fmt.Errorf("drop partitions: %w", err)
	}
	for {
		n, err := j.Repo.Purge(ctx, now.Add(-j.Config.Operational), now.Add(-j.Config.Effects), now, retentionBatch)
		if err != nil {
			return fmt.Errorf("purge: %w", err)
		}
		if n == 0 {
			return nil
		}
	}
}

func (j *Jobs) archive(ctx context.Context, c repository.ArchiveCandidate) error {
	doc := Archive{TenantID: c.Tenant, Run: c.Run, Events: slices.Clone(c.Events)}
	doc.Run.Output = redact(doc.Run.Output, j.Config.RedactFields)
	for i := range doc.Events {
		doc.Events[i].Payload = redact(doc.Events[i].Payload, j.Config.RedactFields)
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := json.NewEncoder(zw).Encode(doc); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	key := fmt.Sprintf("archive/%s/%s.json.gz", c.Tenant, c.Run.ID)
	if err := j.Codec.Store.Put(ctx, key, buf.Bytes()); err != nil {
		return fmt.Errorf("write archive: %w", err)
	}
	// Read it back before anything is deleted.
	saved, err := j.Codec.Store.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("verify archive: %w", err)
	}
	if !bytes.Equal(saved, buf.Bytes()) {
		return fmt.Errorf("archive of run %s does not match what was written", c.Run.ID)
	}
	return nil
}

// redact replaces the named fields at any depth.
func redact(raw json.RawMessage, fields []string) json.RawMessage {
	if len(raw) == 0 || len(fields) == 0 {
		return raw
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return json.RawMessage(`"[unreadable]"`)
	}
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, inner := range v {
				if slices.Contains(fields, k) {
					v[k] = "[redacted]"
				} else {
					walk(inner)
				}
			}
		case []any:
			for _, inner := range v {
				walk(inner)
			}
		}
	}
	walk(v)
	out, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(`"[unreadable]"`)
	}
	return out
}

// RunJobs processes tasks and schedules retention until ctx ends, then finishes running tasks.
func RunJobs(ctx context.Context, redis asynq.RedisClientOpt, j *Jobs, shutdown time.Duration) error {
	srv := asynq.NewServer(redis, asynq.Config{
		Concurrency: 10, Queues: map[string]int{QueueEvents: 9, QueueMaintenance: 1}, ShutdownTimeout: shutdown,
		LogLevel: asynq.WarnLevel,
	})
	if err := srv.Start(j.Mux()); err != nil {
		return err
	}
	cron := asynq.NewScheduler(redis, &asynq.SchedulerOpts{Location: time.UTC, LogLevel: asynq.WarnLevel})
	task := asynq.NewTask(TaskRetention, nil)
	if _, err := cron.Register("17 * * * *", task, asynq.Queue(QueueMaintenance), asynq.Timeout(retentionTimeout),
		asynq.Unique(time.Hour/2), asynq.MaxRetry(2)); err != nil {
		return err
	}
	if err := cron.Start(); err != nil {
		return err
	}
	<-ctx.Done()
	cron.Shutdown()
	srv.Shutdown()
	return nil
}
