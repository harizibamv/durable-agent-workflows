// Package router maps URLs to handlers.
package router

import (
	"github.com/labstack/echo/v5"
	echomw "github.com/labstack/echo/v5/middleware"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/handler"
	"durable-agent-workflows/apps/backend/internal/middleware"
	"durable-agent-workflows/apps/backend/internal/telemetry"
)

const maxBody = 1 << 20

// Params are the parts the router connects.
type Params struct {
	Config   *config.Config
	Log      zerolog.Logger
	Metrics  *telemetry.Metrics
	Verifier auth.Verifier
	Limiter  *middleware.RateLimiter
	Workflow *handler.Workflow
	Checks   []handler.Check
}

func New(p Params) *echo.Echo {
	e := echo.New()
	e.HTTPErrorHandler = middleware.ErrorHandler
	e.Use(middleware.RequestID(), middleware.Observe(p.Log, p.Metrics), echomw.Recover(), echomw.Secure())
	if len(p.Config.Server.CORSAllowedOrigins) > 0 {
		e.Use(echomw.CORS(p.Config.Server.CORSAllowedOrigins...))
	}

	e.GET("/livez", handler.Live)
	e.GET("/readyz", handler.Ready(p.Log, p.Checks...))
	e.GET("/docs", handler.Docs)
	e.GET("/openapi.json", handler.OpenAPI)

	v1 := e.Group("/api/v1", middleware.Auth(p.Verifier), p.Limiter.Middleware(), echomw.BodyLimit(maxBody))
	h := p.Workflow
	v1.POST("/workflows", h.Start())
	v1.GET("/runs", h.List())
	v1.GET("/runs/:id", h.Get())
	v1.GET("/runs/:id/history", h.History())
	v1.GET("/runs/:id/timeline", h.Timeline)
	v1.POST("/runs/:id/signals", h.Signal())
	v1.POST("/runs/:id/cancel", h.Cancel())
	v1.POST("/runs/:id/fork", h.Fork())
	v1.POST("/runs/:id/unblock", h.Unblock())
	v1.POST("/runs/:id/effects/:command_no/resolve", h.Resolve())
	return e
}
