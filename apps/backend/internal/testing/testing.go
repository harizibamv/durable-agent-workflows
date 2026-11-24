// Package testing starts real PostgreSQL and Redis servers for tests and gives each test its own database.
package testing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"golang.org/x/sync/errgroup"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/app"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/database"
	"durable-agent-workflows/apps/backend/internal/engine"
	"durable-agent-workflows/apps/backend/internal/fakes"
	"durable-agent-workflows/apps/backend/internal/lib/blob"
	"durable-agent-workflows/apps/backend/internal/lib/clock"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	"durable-agent-workflows/apps/backend/internal/service"
	"durable-agent-workflows/apps/backend/internal/workflows"
)

// Images match compose.yaml.
const (
	PostgresImage = "postgres:18-alpine"
	RedisImage    = "redis:8.8-alpine"
	template      = "durable_template"
	startTimeout  = 2 * time.Minute
	password      = "test-only-password"
	Tenant        = "tenant_a"
)

var (
	base  config.Config
	admin *pgxpool.Pool
	next  atomic.Int64
	// copying makes tests take turns. Many copies at once stall the server for everyone.
	copying sync.Mutex
)

// Main starts the servers, runs the tests and removes the servers. Call it from TestMain.
func Main(m *testing.M) {
	code, err := run(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "test setup:", err)
		code = 1
	}
	os.Exit(code)
}

func run(m *testing.M) (code int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()
	if socketEnv := "TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE"; runtime.GOOS == "windows" && os.Getenv(socketEnv) == "" {
		// The Windows named pipe cannot be mounted into the cleanup container. This is the socket inside the Docker VM.
		if err := os.Setenv(socketEnv, "/var/run/docker.sock"); err != nil {
			return 1, err
		}
	}
	base = *config.Default()
	base.Env = "test"
	base.Database.AdminPassword, base.Database.AppPassword, base.Database.SystemPassword = password, password, password
	base.Database.MaxIdleConns = 0
	base.Auth.LocalSecret = "test-only-secret-with-32-characters"

	// Tests kill workers, not the database, so the database may skip its own crash safety.
	pg, err := testcontainers.Run(ctx, PostgresImage,
		testcontainers.WithEnv(map[string]string{"POSTGRES_PASSWORD": password}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql": "rw,size=1500m"}),
		testcontainers.WithCmd("postgres", "-c", "fsync=off", "-c", "full_page_writes=off", "-c", "max_connections=500"),
		testcontainers.WithWaitStrategy(wait.ForLog("ready to accept connections").WithOccurrence(2), wait.ForListeningPort("5432/tcp")))
	defer func() {
		if err != nil {
			err = fmt.Errorf("%w\nserver log:\n%s", err, serverLog(pg))
		}
		_ = testcontainers.TerminateContainer(pg)
	}()
	if err != nil {
		return 1, err
	}
	redis, err := testcontainers.Run(ctx, RedisImage, testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")))
	defer func() { _ = testcontainers.TerminateContainer(redis) }()
	if err != nil {
		return 1, err
	}
	if base.Database.Host, base.Database.Port, err = address(ctx, pg, "5432/tcp"); err != nil {
		return 1, err
	}
	redisHost, redisPort, err := address(ctx, redis, "6379/tcp")
	if err != nil {
		return 1, err
	}
	base.Redis.Address = fmt.Sprintf("%s:%d", redisHost, redisPort)

	base.Database.Name = "postgres"
	if admin, err = pgxpool.New(ctx, base.Database.DSN("postgres", password)); err != nil {
		return 1, err
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+template); err != nil {
		return 1, err
	}
	base.Database.Name = template
	log := zerolog.Nop()
	// On a heavily loaded computer the first connections were sometimes reset. The cause is not known, so a lasting
	// failure prints the server log.
	for {
		if err = database.Migrate(ctx, &log, &base); err == nil {
			break
		}
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return 1, err
		}
	}
	return m.Run(), nil
}

// serverLog returns the end of a container's log.
func serverLog(c testcontainers.Container) string {
	const timeout, keep = 5 * time.Second, 3000
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	r, err := c.Logs(ctx)
	if err != nil {
		return err.Error()
	}
	defer func() { _ = r.Close() }()
	raw, _ := io.ReadAll(r)
	return string(raw[max(0, len(raw)-keep):])
}

func address(ctx context.Context, c testcontainers.Container, port string) (string, int, error) {
	host, err := c.Host(ctx)
	if err != nil {
		return "", 0, err
	}
	if host == "localhost" {
		host = "127.0.0.1" // avoids slow IPv6 attempts on Windows
	}
	p, err := c.MappedPort(ctx, port)
	if err != nil {
		return "", 0, err
	}
	n, err := strconv.Atoi(p.Port())
	return host, n, err
}

// Config returns settings that point at a new migrated database.
func Config(t testing.TB) *config.Config {
	t.Helper()
	cfg := base
	cfg.Database.Name = fmt.Sprintf("test_%d_%d", os.Getpid(), next.Add(1))
	copying.Lock()
	defer copying.Unlock()
	_, err := admin.Exec(t.Context(), "CREATE DATABASE "+cfg.Database.Name+" TEMPLATE "+template)
	require.NoError(t, err)
	t.Cleanup(func() {
		// The space matters in long suites. A database that cannot be dropped goes away with the server.
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+cfg.Database.Name+" WITH (FORCE)")
	})
	return &cfg
}

// Env is a complete system in one process, with fake external services and, by default, a fake clock.
type Env struct {
	*app.App
	T     testing.TB
	Clock *clock.Fake
	Fakes *fakes.Server
	Blobs *blob.Memory
	Admin *pgx.Conn // bypasses row-level security, for checks and for breaking things
	Log   zerolog.Logger
}

// Start is the time shown by a new fake clock.
func Start() time.Time { return time.Now().UTC().Truncate(time.Second) }

// New creates an environment. Changes to the settings go in tune.
func New(t testing.TB, tune ...func(*config.Config)) *Env {
	t.Helper()
	cfg := Config(t)
	f := fakes.New()
	srv := httptest.NewServer(f.Handler())
	t.Cleanup(srv.Close)
	cfg.Services.BankURL, cfg.Services.OCRURL, cfg.Services.AccountingURL, cfg.Services.NotifyURL = srv.URL, srv.URL, srv.URL, srv.URL
	cfg.Worker.ID = "worker"
	for _, fn := range tune {
		fn(cfg)
	}
	require.NoError(t, cfg.Validate())

	log := zerolog.New(io.Discard)
	if os.Getenv("TEST_LOG") != "" {
		log = zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.DebugLevel)
	}
	a, err := app.New(t.Context(), cfg, log)
	require.NoError(t, err)
	t.Cleanup(a.Close)
	conn, err := pgx.Connect(t.Context(), cfg.Database.DSN("postgres", password))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	e := &Env{App: a, T: t, Clock: clock.NewFake(Start()), Fakes: f, Admin: conn, Log: log}
	e.App.Clock = e.Clock
	e.Blobs, _ = a.Codec.Store.(*blob.Memory)
	return e
}

// RealTime switches to the system clock, for tests that run separate processes.
func (e *Env) RealTime() { e.App.Clock = clock.System{} }

// ProcessEnv returns the environment for a durable process that joins this test system.
func (e *Env) ProcessEnv(extra ...string) []string {
	c := e.Config
	return append(append(os.Environ(),
		"DURABLE_ENV=test", "DURABLE_SERVER__METRICS_PORT=0", "DURABLE_AUTH__LOCAL_SECRET="+c.Auth.LocalSecret,
		"DURABLE_DATABASE__HOST="+c.Database.Host, fmt.Sprintf("DURABLE_DATABASE__PORT=%d", c.Database.Port),
		"DURABLE_DATABASE__NAME="+c.Database.Name, "DURABLE_DATABASE__APP_PASSWORD="+password,
		"DURABLE_DATABASE__SYSTEM_PASSWORD="+password, "DURABLE_DATABASE__MAX_OPEN_CONNS=2",
		"DURABLE_DATABASE__SYSTEM_MAX_CONNS=2", "DURABLE_DATABASE__MAX_IDLE_CONNS=0", "DURABLE_REDIS__ADDRESS="+c.Redis.Address,
		"DURABLE_SERVICES__BANK_URL="+c.Services.BankURL, "DURABLE_SERVICES__OCR_URL="+c.Services.OCRURL,
		"DURABLE_SERVICES__ACCOUNTING_URL="+c.Services.AccountingURL, "DURABLE_SERVICES__NOTIFY_URL="+c.Services.NotifyURL,
	), extra...)
}

// Use replaces the workflow definitions and registers them.
func (e *Env) Use(defs ...*durable.Definition) {
	e.T.Helper()
	e.Registry = durable.NewRegistry(defs...)
	e.Worker("register").register(e.T)
}

// TestWorker is a worker that is driven by hand.
type TestWorker struct {
	*engine.Worker
	env *Env
	cfg config.Worker
	reg *durable.Registry
}

// Worker creates a worker for the given versions, or for all versions when none are given.
func (e *Env) Worker(id string, versions ...int) *TestWorker {
	cfg := e.Config.Worker
	cfg.ID = id
	if len(versions) > 0 {
		cfg.Versions = versions
	}
	return &TestWorker{Worker: engine.NewWorker(e.Deps, cfg, e.Registry, e.Log), env: e, cfg: cfg, reg: e.Registry}
}

func (w *TestWorker) register(t testing.TB) {
	t.Helper()
	var names []string
	var versions []int
	for _, d := range w.reg.All() {
		names, versions = append(names, d.Name), append(versions, d.Version)
	}
	require.NoError(t, w.env.Repo.RegisterVersions(t.Context(), names, versions, w.env.Clock.Now()))
}

// Step claims and executes at most one run. It returns false if none was due.
func (w *TestWorker) Step() (durable.Outcome, bool) {
	w.env.T.Helper()
	leases, err := w.Claim(w.env.T.Context(), 1)
	require.NoError(w.env.T, err)
	if len(leases) == 0 {
		return durable.Outcome{}, false
	}
	return w.Execute(w.env.T.Context(), leases[0]), true
}

// Drain executes runs until none is due. It moves the clock past retry delays, but not to timers.
func (w *TestWorker) Drain() {
	w.env.T.Helper()
	const limit = 10_000
	for range limit {
		if _, ok := w.Step(); ok {
			continue
		}
		var at *time.Time
		err := w.env.Admin.QueryRow(w.env.T.Context(), `SELECT min(available_at) FROM runs WHERE status = 'runnable'
			AND code_version = ANY (SELECT unnest($1::int[]))`, w.versions()).Scan(&at)
		require.NoError(w.env.T, err)
		if at == nil {
			return
		}
		w.env.Clock.Advance(max(at.Sub(w.env.Clock.Now()), 0))
	}
	require.Fail(w.env.T, "the runs never settle")
}

// DrainMany executes due runs in parallel until none is left. It does not move the clock.
func (w *TestWorker) DrainMany(parallel int) {
	w.env.T.Helper()
	for {
		leases, err := w.Claim(w.env.T.Context(), 4*parallel)
		require.NoError(w.env.T, err)
		if len(leases) == 0 {
			return
		}
		var g errgroup.Group
		g.SetLimit(parallel)
		for _, l := range leases {
			g.Go(func() error { w.Execute(w.env.T.Context(), l); return nil })
		}
		_ = g.Wait()
	}
}

func (w *TestWorker) versions() []int {
	if len(w.cfg.Versions) > 0 {
		return w.cfg.Versions
	}
	var out []int
	for _, d := range w.reg.All() {
		out = append(out, d.Version)
	}
	return out
}

// Scheduler returns a scheduler that delivers events directly to the notifier.
func (e *Env) Scheduler() *engine.Scheduler {
	return engine.NewScheduler(e.Deps, e.Config.Scheduler, func(ev repository.OutboxEvent) error {
		return e.External.Notify(e.T.Context(), ev.ID.String(), ev)
	}, e.Log)
}

// StartRun starts a workflow.
func (e *Env) StartRun(workflow, id string, input any) model.Run {
	e.T.Helper()
	raw, err := json.Marshal(input)
	require.NoError(e.T, err)
	payload, err := e.Codec.Put(e.T.Context(), Tenant, "input-"+id, raw)
	require.NoError(e.T, err)
	run, _, err := e.Repo.Start(e.T.Context(), repository.StartParams{
		Tenant: Tenant, User: "starter", WorkflowID: id, WorkflowName: workflow, Queue: e.Config.Worker.Queue, Input: payload,
		InputHash: "hash", RunID: e.IDs(), Now: e.App.Clock.Now(), TokenCap: e.Config.LLM.RunTokenCap, CostCapMicros: e.Config.LLM.RunCostMicros,
	})
	require.NoError(e.T, err)
	return run
}

// Get returns the current state of a run.
func (e *Env) Get(run model.Run) model.Run {
	e.T.Helper()
	got, _, err := e.Repo.Get(e.T.Context(), Tenant, run.ID)
	require.NoError(e.T, err)
	return got
}

// History returns all events of a run.
func (e *Env) History(run model.Run) []model.Event {
	e.T.Helper()
	const all = 100_000
	events, err := e.Repo.History(e.T.Context(), Tenant, run.ID, 0, all)
	require.NoError(e.T, err)
	return events
}

// Types returns the event types of a run as one string.
func (e *Env) Types(run model.Run) string {
	e.T.Helper()
	var out []string
	for _, ev := range e.History(run) {
		out = append(out, ev.Type)
	}
	return strings.Join(out, " ")
}

// Signal sends a signal.
func (e *Env) Signal(run model.Run, name, id string, payload any) repository.SignalResult {
	e.T.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(e.T, err)
	res, err := e.Repo.Signal(e.T.Context(), repository.SignalParams{
		Tenant: Tenant, Sender: "approver", Name: name, SignalID: id, RunID: run.ID, Payload: raw, Now: e.App.Clock.Now(),
	})
	require.NoError(e.T, err)
	return res
}

// Approve sends a finance approval.
func (e *Env) Approve(run model.Run) {
	e.T.Helper()
	require.Equal(e.T, "consumed", e.Signal(run, workflows.SignalApproval, "approval-1", workflows.Approval{Approved: true}).State)
}

// Payout returns a valid settlement input for the amount.
func Payout(paise int64) workflows.SettlementInput {
	return workflows.SettlementInput{
		RestaurantID: "rest_123", AmountPaise: paise, BeneficiaryRef: "ben_456", PeriodStart: "2026-12-21",
		InvoiceText: fmt.Sprintf("Orders: %d.%02d\nTOTAL: %d.%02d\n", paise/100, paise%100, paise/100, paise%100),
	}
}

// Jobs returns the background job handlers.
func (e *Env) Jobs() *service.Jobs {
	return &service.Jobs{Deps: e.Deps, External: e.External, Config: e.Config.Retention, Log: e.Log}
}
