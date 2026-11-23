// Package handler translates between HTTP and the service layer.
package handler

import (
	"github.com/labstack/echo/v5"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/errs"
	"durable-agent-workflows/apps/backend/internal/middleware"
	"durable-agent-workflows/apps/backend/internal/validation"
)

// request is a pointer to a request type that can validate itself.
type request[T any] interface {
	*T
	validation.Validatable
}

// Handle binds and validates a request, runs fn and writes its result as JSON. Every call gets its own request value, so
// concurrent requests cannot see each other's data and omitted fields are always empty.
func Handle[Req any, PReq request[Req], Res any](status int, fn func(*echo.Context, auth.Identity, PReq) (Res, error)) echo.HandlerFunc {
	return func(c *echo.Context) error {
		id, ok := middleware.Identity(c)
		if !ok {
			return errs.NewUnauthorizedError("Unauthorized", false)
		}
		req := PReq(new(Req))
		if err := validation.BindAndValidate(c, req); err != nil {
			return err
		}
		res, err := fn(c, id, req)
		if err != nil {
			return err
		}
		if s, ok := any(res).(interface{ HTTPStatus() int }); ok {
			return c.JSON(s.HTTPStatus(), res)
		}
		return c.JSON(status, res)
	}
}
