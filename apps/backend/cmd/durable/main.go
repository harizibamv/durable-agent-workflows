// Command durable runs one part of the system, chosen by its first argument.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hibiken/asynq"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/internal/app"
	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/database"
	"durable-agent-workflows/apps/backend/internal/engine"
	"durable-agent-workflows/apps/backend/internal/fakes"
	"durable-agent-workflows/apps/backend/internal/logger"
	"durable-agent-workflows/apps/backend/internal/server"
	"durable-agent-workflows/apps/backend/internal/service"
	"durable-agent-workflows/apps/backend/internal/telemetry"
)

const usage = `usage: durable <mode>

services:  api  worker  scheduler  jobs  fakes
one-off:   migrate
           versions                          list workflow versions and their open runs
           activate <workflow> <version>     send new runs to a version
           token -tenant T -user U -roles R  issue a development token
           health <url>                      exit 0 if the URL answers 200`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1) //nolint:gocritic // stop only releases the signal handler
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	mode, args := args[0], args[1:]
	switch mode { // modes that need no configuration
	case "health":
		return health(ctx, args)
	case "fakes":
		return runFakes(ctx)
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := logger.New(cfg, mode)
	switch mode {
	case "migrate":
		return database.Migrate(ctx, &log, cfg)
	case "token":
		return token(cfg, args)
	}

	shutdownTracing, err := telemetry.SetupTracing(ctx, cfg, log, mode)
	if err != nil {
		return err
	}
	a, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	srv := server.New(log, cfg.Server.ShutdownTimeout)
	srv.OnClose(func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(flush)
	})
	srv.OnClose(a.Close)
	if cfg.Server.MetricsPort > 0 {
		srv.HTTP(metricsServer(cfg, a))
	}

	switch mode {
	case "api":
		handler, err := a.API()
		if err != nil {
			return err
		}
		srv.HTTP(&http.Server{
			Addr: fmt.Sprintf(":%d", cfg.Server.Port), Handler: handler, ReadHeaderTimeout: cfg.Server.ReadTimeout,
			ReadTimeout: cfg.Server.ReadTimeout, WriteTimeout: cfg.Server.WriteTimeout, IdleTimeout: cfg.Server.IdleTimeout,
		})
	case "worker":
		w := engine.NewWorker(a.Deps, cfg.Worker, a.Registry, log)
		srv.Work(func(ctx context.Context) error { return w.Run(ctx, cfg.Server.ShutdownTimeout) })
	case "scheduler":
		client := asynq.NewClient(asynq.RedisClientOpt{Addr: cfg.Redis.Address})
		srv.OnClose(func() { _ = client.Close() })
		srv.Work(engine.NewScheduler(a.Deps, cfg.Scheduler, service.EventSender(client), log).Run)
	case "jobs":
		jobs := &service.Jobs{Deps: a.Deps, External: a.External, Config: cfg.Retention, Log: log}
		srv.Work(func(ctx context.Context) error {
			return service.RunJobs(ctx, asynq.RedisClientOpt{Addr: cfg.Redis.Address}, jobs, cfg.Server.ShutdownTimeout)
		})
	case "versions":
		defer a.Close()
		return listVersions(ctx, a)
	case "activate":
		defer a.Close()
		return activate(ctx, a, args)
	default:
		a.Close()
		return errors.New(usage)
	}
	return srv.Run(ctx)
}

func metricsServer(cfg *config.Config, a *app.App) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.Metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return &http.Server{
		Addr: fmt.Sprintf(":%d", cfg.Server.MetricsPort), Handler: mux,
		ReadHeaderTimeout: cfg.Server.ReadTimeout, WriteTimeout: cfg.Server.WriteTimeout,
	}
}

func health(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: durable health <url>")
	}
	const timeout = 3 * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, args[0], nil) //nolint:gosec // the operator chooses the URL on the command line
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req) //nolint:gosec // as above
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}

func runFakes(ctx context.Context) error {
	const timeout = 30 * time.Second
	log := zerolog.New(os.Stdout).With().Timestamp().Str("mode", "fakes").Logger()
	srv := server.New(log, timeout)
	srv.HTTP(&http.Server{Addr: ":8090", Handler: fakes.New().Handler(), ReadHeaderTimeout: timeout, WriteTimeout: timeout})
	return srv.Run(ctx)
}

func token(cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("token", flag.ContinueOnError)
	tenant := fs.String("tenant", "", "tenant ID")
	user := fs.String("user", "", "user ID")
	roles := fs.String("roles", auth.RoleViewer, "comma-separated roles")
	ttl := fs.Duration("ttl", time.Hour, "lifetime")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *tenant == "" || *user == "" {
		return errors.New("tenant and user are required")
	}
	issuer, err := auth.NewLocal(cfg)
	if err != nil {
		return err
	}
	t, err := issuer.Issue(auth.Identity{Tenant: *tenant, User: *user, Roles: strings.Split(*roles, ",")}, *ttl)
	if err != nil {
		return err
	}
	fmt.Println(t)
	return nil
}

func listVersions(ctx context.Context, a *app.App) error {
	versions, err := a.Repo.Versions(ctx)
	for _, v := range versions {
		fmt.Printf("%s v%d  %-10s  %d open runs\n", v.Name, v.Version, v.State, v.OpenRuns)
	}
	return err
}

func activate(ctx context.Context, a *app.App, args []string) error {
	var version int
	if len(args) != 2 {
		return errors.New("usage: durable activate <workflow> <version>")
	}
	if _, err := fmt.Sscan(args[1], &version); err != nil {
		return errors.New("the version must be a number")
	}
	if err := a.Repo.Activate(ctx, args[0], version, a.Clock.Now()); err != nil {
		return err
	}
	fmt.Printf("new runs of %s use v%d\n", args[0], version)
	return nil
}
