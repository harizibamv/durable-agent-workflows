// Package telemetry provides Prometheus metrics and OpenTelemetry traces. Neither needs a paid account.
package telemetry

import (
	"context"
	"fmt"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"

	"durable-agent-workflows/apps/backend/internal/config"
)

// Metrics holds every metric of the service.
type Metrics struct {
	Registry *prometheus.Registry

	HTTPDuration    *prometheus.HistogramVec
	RateLimited     *prometheus.CounterVec
	RedisFallback   prometheus.Counter
	StoreWrite      *prometheus.HistogramVec
	PickupDelay     prometheus.Histogram
	Activations     *prometheus.CounterVec
	Replayed        prometheus.Counter
	FencedWrites    prometheus.Counter
	Mismatches      prometheus.Counter
	Reclaimed       prometheus.Counter
	Reconciliations prometheus.Counter
	Escalations     prometheus.Counter
	TimersFired     *prometheus.CounterVec
	OutboxSent      prometheus.Counter
	SlotsBusy       prometheus.Gauge
	Runs            *prometheus.GaugeVec
	OldestRunnable  prometheus.Gauge
	OutboxPending   prometheus.Gauge
	OrphanedRuns    prometheus.Gauge
	DefaultRows     prometheus.Gauge
	JobFailures     *prometheus.CounterVec
	LLMTokens       *prometheus.CounterVec
}

// NewMetrics registers the metrics in a new registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	f := promauto.With(reg)
	counter := func(name, help string) prometheus.Counter {
		return f.NewCounter(prometheus.CounterOpts{Name: "durable_" + name, Help: help})
	}
	counterVec := func(name, help string, labels ...string) *prometheus.CounterVec {
		return f.NewCounterVec(prometheus.CounterOpts{Name: "durable_" + name, Help: help}, labels)
	}
	gauge := func(name, help string) prometheus.Gauge {
		return f.NewGauge(prometheus.GaugeOpts{Name: "durable_" + name, Help: help})
	}
	latency := []float64{.001, .0025, .005, .01, .02, .035, .05, .075, .1, .25, .5, 1, 2.5, 5}
	return &Metrics{
		Registry: reg,
		HTTPDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "durable_http_request_seconds", Help: "HTTP request duration.", Buckets: latency,
		}, []string{"method", "route", "status"}),
		RateLimited:   counterVec("rate_limited_total", "Requests refused by the rate limiter.", "route"),
		RedisFallback: counter("rate_limit_fallback_total", "Rate-limit checks made locally because Redis was unavailable."),
		StoreWrite: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "durable_store_write_seconds", Help: "Duration of fenced writes, including commit.", Buckets: latency,
		}, []string{"op"}),
		PickupDelay: f.NewHistogram(prometheus.HistogramOpts{
			Name: "durable_pickup_delay_seconds", Help: "Time from a run becoming runnable to a worker claiming it.",
			Buckets: []float64{.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 300},
		}),
		Activations:     counterVec("activations_total", "Workflow activations by outcome.", "outcome"),
		Replayed:        counter("commands_replayed_total", "Commands answered from history."),
		FencedWrites:    counter("fenced_writes_total", "Writes rejected because the fencing token was old."),
		Mismatches:      counter("replay_mismatches_total", "Activations stopped because code did not match history."),
		Reclaimed:       counter("runs_reclaimed_total", "Runs taken back after a lease expired."),
		Reconciliations: counter("effects_reconciled_total", "Side effects whose outcome had to be reconciled."),
		Escalations:     counter("effects_escalated_total", "Side effects that need a person."),
		TimersFired:     counterVec("timers_total", "Timers by result.", "result"),
		OutboxSent:      counter("outbox_sent_total", "Outbox events relayed."),
		SlotsBusy:       gauge("worker_slots_busy", "Worker slots in use."),
		Runs: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "durable_runs", Help: "Open runs by status.",
		}, []string{"status"}),
		OldestRunnable: gauge("oldest_runnable_seconds", "Age of the oldest run that is due and not claimed."),
		OutboxPending:  gauge("outbox_pending", "Outbox events not yet relayed."),
		OrphanedRuns:   gauge("orphaned_runs", "Open runs pinned to a version that no live worker serves."),
		DefaultRows:    gauge("journal_default_partition_rows", "Rows in the catch-all journal partition. Should be zero."),
		JobFailures:    counterVec("job_failures_total", "Background job failures.", "type"),
		LLMTokens:      counterVec("llm_tokens_total", "Model tokens used.", "direction"),
	}
}

// SetupTracing installs the global tracer. Without an endpoint, spans are created for log correlation but not exported.
func SetupTracing(ctx context.Context, cfg *config.Config, log zerolog.Logger, mode string) (func(context.Context) error, error) {
	res := resource.NewSchemaless(
		attribute.String("service.name", config.ServiceName+"-"+mode),
		attribute.String("deployment.environment.name", cfg.Env),
	)
	opts := []trace.TracerProviderOption{
		trace.WithResource(res),
		trace.WithSampler(trace.ParentBased(trace.TraceIDRatioBased(cfg.Telemetry.SampleRatio))),
	}
	if cfg.Telemetry.OTLPEndpoint != "" {
		// The setting is a base address, as in the OpenTelemetry specification. The option wants the full path.
		endpoint := strings.TrimSuffix(cfg.Telemetry.OTLPEndpoint, "/") + "/v1/traces"
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
		if err != nil {
			return nil, fmt.Errorf("create trace exporter: %w", err)
		}
		opts = append(opts, trace.WithBatcher(exporter))
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		log.Warn().Err(err).Msg("tracing failed; workflows are not affected")
	}))
	tp := trace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return tp.Shutdown, nil
}
