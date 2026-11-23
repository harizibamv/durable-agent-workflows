// Package logger creates structured loggers. Callers must never log payloads, prompts, tokens or personal data.
package logger

import (
	"context"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/trace"

	"durable-agent-workflows/apps/backend/internal/config"
)

// New creates the process logger.
func New(cfg *config.Config, mode string) zerolog.Logger {
	level, err := zerolog.ParseLevel(cfg.Log.Level)
	if err != nil {
		level = zerolog.InfoLevel
	}
	var w io.Writer = os.Stdout
	if cfg.Log.Format == "console" {
		w = zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.TimeOnly}
	}
	return zerolog.New(w).Level(level).With().Timestamp().
		Str("service", config.ServiceName).Str("env", cfg.Env).Str("mode", mode).Logger()
}

// WithTrace adds the trace ID from the context, if there is one.
func WithTrace(ctx context.Context, log zerolog.Logger) zerolog.Logger {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return log.With().Str("trace_id", sc.TraceID().String()).Logger()
	}
	return log
}
