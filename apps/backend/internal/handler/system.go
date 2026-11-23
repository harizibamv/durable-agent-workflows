package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/static"
)

const readyTimeout = 2 * time.Second

// Check is one dependency that must work before the process takes traffic.
type Check struct {
	Name string
	Ping func(context.Context) error
}

// Live reports only that the process answers. It checks no dependency, so a slow database does not cause restarts.
func Live(c *echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{"status": "alive"})
}

// Ready reports whether the required dependencies work. Error details go to the log, not to the client.
func Ready(log zerolog.Logger, checks ...Check) echo.HandlerFunc {
	return func(c *echo.Context) error {
		ctx, cancel := context.WithTimeout(c.Request().Context(), readyTimeout)
		defer cancel()
		status, results := http.StatusOK, map[string]string{}
		for _, check := range checks {
			results[check.Name] = "ok"
			if err := check.Ping(ctx); err != nil {
				log.Warn().Err(err).Str("check", check.Name).Msg("not ready")
				status, results[check.Name] = http.StatusServiceUnavailable, "unavailable"
			}
		}
		return c.JSON(status, map[string]any{"ready": status == http.StatusOK, "checks": results})
	}
}

// Docs serves the API reference page.
func Docs(c *echo.Context) error { return c.HTMLBlob(http.StatusOK, static.OpenAPIHTML) }

// OpenAPI serves the specification.
func OpenAPI(c *echo.Context) error { return c.JSONBlob(http.StatusOK, static.OpenAPIJSON) }
