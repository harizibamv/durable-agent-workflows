package telemetry

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"durable-agent-workflows/apps/backend/internal/config"
)

func TestTracesReachTheStandardPathAndFailuresAreLogged(t *testing.T) {
	status := http.StatusOK
	paths := make(chan string, 10)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		w.WriteHeader(status)
	}))
	defer collector.Close()
	cfg := config.Default()
	cfg.Telemetry.OTLPEndpoint, cfg.Telemetry.SampleRatio = collector.URL, 1

	send := func() (string, error) {
		var logs bytes.Buffer
		shutdown, err := SetupTracing(t.Context(), cfg, zerolog.New(&logs), "test")
		require.NoError(t, err)
		_, span := otel.Tracer("test").Start(t.Context(), "x")
		span.End()
		err = shutdown(t.Context()) // sends what is left
		require.Equal(t, "/v1/traces", <-paths)
		return logs.String(), err
	}
	_, err := send()
	require.NoError(t, err)

	status = http.StatusBadRequest
	logs, err := send()
	require.True(t, err != nil || bytes.Contains([]byte(logs), []byte("tracing failed")), "a refused export must be visible")
}
