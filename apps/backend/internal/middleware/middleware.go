// Package middleware holds the cross-cutting HTTP concerns.
package middleware

import (
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/errs"
	"durable-agent-workflows/apps/backend/internal/logger"
	"durable-agent-workflows/apps/backend/internal/sqlerr"
	"durable-agent-workflows/apps/backend/internal/telemetry"
)

const (
	RequestIDHeader = "X-Request-ID"
	requestIDKey    = "request_id"
	identityKey     = "identity"
)

var validRequestID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// RequestID accepts a well-formed ID from the client or creates one.
func RequestID() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			id := c.Request().Header.Get(RequestIDHeader)
			if !validRequestID.MatchString(id) {
				id = uuid.NewString()
			}
			c.Set(requestIDKey, id)
			c.Response().Header().Set(RequestIDHeader, id)
			return next(c)
		}
	}
}

// Observe traces, measures and logs each request. It runs outside authentication but logs afterwards, so the log line
// includes the verified tenant and user.
func Observe(log zerolog.Logger, m *telemetry.Metrics) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			start := time.Now()
			req := c.Request()
			ctx := otel.GetTextMapPropagator().Extract(req.Context(), propagation.HeaderCarrier(req.Header))
			ctx, span := otel.Tracer("http").Start(ctx, req.Method+" "+c.Path(), trace.WithSpanKind(trace.SpanKindServer))
			defer span.End()
			c.SetRequest(req.WithContext(ctx))

			err := next(c)
			if err != nil {
				respond(c, err)
			}
			_, status := echo.ResolveResponseStatus(c.Response(), nil)

			elapsed := time.Since(start)
			m.HTTPDuration.WithLabelValues(req.Method, c.Path(), strconv.Itoa(status)).Observe(elapsed.Seconds())
			span.SetAttributes(attribute.Int("http.response.status_code", status))
			l := logger.WithTrace(ctx, log)
			event := l.Info()
			if status >= http.StatusInternalServerError {
				event = l.Error().Err(err)
			}
			if id, ok := Identity(c); ok {
				event = event.Str("tenant_id", id.Tenant).Str("user_id", id.User)
			}
			if runID := c.Param("id"); runID != "" {
				event = event.Str("run_id", runID)
			}
			requestID, _ := c.Get(requestIDKey).(string)
			event.Str("request_id", requestID).Str("method", req.Method).Str("route", c.Path()).Int("status", status).
				Dur("latency_ms", elapsed).Msg("request")
			return nil
		}
	}
}

// respond turns an error into a response. Clients never see internal error text.
func respond(c *echo.Context, err error) {
	if res, unwrapErr := echo.UnwrapResponse(c.Response()); unwrapErr == nil && res.Committed {
		return
	}
	var out *errs.HTTPError
	if !errors.As(err, &out) {
		if status := echo.StatusCode(err); status != 0 {
			out = &errs.HTTPError{
				Code: errs.MakeUpperCaseWithUnderscores(http.StatusText(status)), Message: http.StatusText(status), Status: status,
			}
		} else if !errors.As(sqlerr.HandleError(err), &out) {
			out = errs.NewInternalServerError()
		}
	}
	_ = c.JSON(out.Status, out)
}

// ErrorHandler handles errors that reach Echo itself.
func ErrorHandler(c *echo.Context, err error) { respond(c, err) }

// Auth verifies the bearer token.
func Auth(v auth.Verifier) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			token, ok := strings.CutPrefix(c.Request().Header.Get("Authorization"), "Bearer ")
			if !ok || token == "" {
				return errs.NewUnauthorizedError("Unauthorized", false)
			}
			id, err := v.Verify(c.Request().Context(), token)
			if err != nil {
				return errs.NewUnauthorizedError("Unauthorized", false)
			}
			c.Set(identityKey, id)
			return next(c)
		}
	}
}

// Identity returns the verified caller.
func Identity(c *echo.Context) (auth.Identity, bool) {
	id, ok := c.Get(identityKey).(auth.Identity)
	return id, ok
}
