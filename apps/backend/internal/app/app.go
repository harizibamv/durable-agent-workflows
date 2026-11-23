// Package app connects configuration to the parts that every mode shares.
package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/database"
	"durable-agent-workflows/apps/backend/internal/engine"
	"durable-agent-workflows/apps/backend/internal/handler"
	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/lib/clock"
	"durable-agent-workflows/apps/backend/internal/lib/external"
	"durable-agent-workflows/apps/backend/internal/lib/llm"
	"durable-agent-workflows/apps/backend/internal/middleware"
	"durable-agent-workflows/apps/backend/internal/repository"
	"durable-agent-workflows/apps/backend/internal/router"
	"durable-agent-workflows/apps/backend/internal/service"
	"durable-agent-workflows/apps/backend/internal/telemetry"
	"durable-agent-workflows/apps/backend/internal/workflows"
)

const bucketTimeout = 15 * time.Second

// App holds the shared parts. Creating it starts no background work.
type App struct {
	engine.Deps
	Config   *config.Config
	Log      zerolog.Logger
	DB       *database.Database
	Redis    *redis.Client
	External *external.Client
	LLM      llm.Provider
	Registry *durable.Registry
}

// SignalRules says who may send which signal.
func SignalRules() map[string]service.SignalRule {
	return map[string]service.SignalRule{
		workflows.SignalApproval: {Role: auth.RoleApprover, SeparateFromStarter: true, Validate: workflows.ValidateApproval},
	}
}

// New connects to the stores.
func New(ctx context.Context, cfg *config.Config, log zerolog.Logger) (*App, error) {
	if cfg.Worker.ID == "" {
		cfg.Worker.ID = workerID()
	}
	provider, err := llm.New(cfg.LLM)
	if err != nil {
		return nil, err
	}
	db, err := database.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	var store blob.Store = blob.NewMemory()
	if cfg.Storage.Endpoint != "" {
		s3 := blob.NewS3(cfg.Storage)
		if err := ensureBucket(ctx, s3); err != nil {
			db.Close()
			return nil, err
		}
		store = s3
	} else {
		log.Warn().Msg("no object storage is configured; large payloads are kept in memory and will be lost")
	}
	a := &App{
		Deps: engine.Deps{
			Repo: repository.New(db), Codec: blob.Codec{Store: store, InlineLimit: cfg.Storage.InlineLimit},
			Clock: clock.System{}, IDs: engine.NewID, Metrics: telemetry.NewMetrics(),
		},
		Config: cfg, Log: log, DB: db, LLM: provider, External: external.NewClient(cfg.Services),
		Redis: redis.NewClient(&redis.Options{Addr: cfg.Redis.Address, DialTimeout: time.Second}),
	}
	a.Registry = durable.NewRegistry(a.Activities().Definitions()...)
	return a, nil
}

func ensureBucket(ctx context.Context, s3 *blob.S3) error {
	ctx, cancel := context.WithTimeout(ctx, bucketTimeout)
	defer cancel()
	if err := s3.EnsureBucket(ctx); err != nil {
		return fmt.Errorf("prepare object storage: %w", err)
	}
	return nil
}

// Activities connects the payout workflow to the configured systems.
func (a *App) Activities() *workflows.Activities {
	auditor := &workflows.Auditor{Provider: a.LLM, Config: a.Config.LLM, Metrics: a.Metrics}
	return &workflows.Activities{
		ParseInvoice: a.External.ParseInvoice, Audit: auditor.Audit,
		Payouts: a.External.Payouts(external.BankCapabilities), Reversals: a.External.Reversals(external.BankCapabilities),
		Accounting: a.External.Accounting(), ApprovalTimeout: a.Config.Services.ApprovalTimeout,
		LLMTimeout: a.Config.LLM.Timeout, Backoff: time.Second,
	}
}

// API builds the HTTP handler.
func (a *App) API() (http.Handler, error) {
	verifier, err := auth.New(a.Config)
	if err != nil {
		return nil, err
	}
	svc := service.NewWorkflowService(a.Deps, a.Config, a.Registry, SignalRules())
	return router.New(router.Params{
		Config: a.Config, Log: a.Log, Metrics: a.Metrics, Verifier: verifier,
		Limiter:  middleware.NewRateLimiter(a.Redis, a.Config.RateLimit, a.Metrics),
		Workflow: handler.NewWorkflow(svc),
		// Redis is not listed: the API works without it.
		Checks: []handler.Check{{Name: "database", Ping: a.DB.App.Ping}},
	}), nil
}

// Close releases the stores.
func (a *App) Close() {
	_ = a.Redis.Close()
	a.DB.Close()
}

func workerID() string {
	host, _ := os.Hostname()
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}
