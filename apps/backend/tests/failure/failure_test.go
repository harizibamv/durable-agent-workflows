//go:build failure

// Package failure kills and pauses real worker processes and compares the bank's ledger with what the workflows report.
package failure

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	kit "durable-agent-workflows/apps/backend/internal/testing"
	"durable-agent-workflows/apps/backend/internal/workflows"
)

func TestMain(m *testing.M) { kit.Main(m) }

const (
	amount      = 18_500_00
	maxKills    = 4
	maxRestarts = 5  // of the workers that are not killed
	hitsPerRun  = 26 // journal writes and external calls of one payout, counting before and after
)

func buildWorker(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "durable")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	out, err := exec.CommandContext(t.Context(), "go", "build", "-tags", "failpoint", "-o", bin, "../../cmd/durable").CombinedOutput()
	require.NoError(t, err, string(out))
	return bin
}

func intEnv(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return def
}

func setup(t *testing.T) *kit.Env {
	t.Helper()
	e := kit.New(t, func(c *config.Config) {
		c.Scheduler.Interval = 50 * time.Millisecond
		c.Scheduler.MaxRecoveries = 1000 // a slow computer can expire many short leases; crash loops have their own test
	})
	e.RealTime()
	e.Use(e.Activities().Definitions()...)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Scheduler().Run(ctx) }()
	t.Cleanup(func() { stop(); <-done })
	return e
}

type process struct {
	cmd  *exec.Cmd
	out  bytes.Buffer
	dead chan struct{}
}

func spawn(ctx context.Context, e *kit.Env, bin, queue string, extra ...string) (*process, error) {
	p := &process{cmd: exec.CommandContext(ctx, bin, "worker"), dead: make(chan struct{})}
	p.cmd.Env = e.ProcessEnv(append([]string{
		"DURABLE_WORKER__QUEUE=" + queue, "DURABLE_WORKER__SLOTS=1", "DURABLE_WORKER__LEASE=1s", "DURABLE_WORKER__HEARTBEAT=250ms",
		"DURABLE_WORKER__POLL_MIN=10ms", "DURABLE_WORKER__POLL_MAX=50ms",
	}, extra...)...)
	p.cmd.Stdout, p.cmd.Stderr = &p.out, &p.out
	if err := p.cmd.Start(); err != nil {
		return nil, err
	}
	go func() { _ = p.cmd.Wait(); close(p.dead) }()
	return p, nil
}

func (p *process) kill() {
	_ = p.cmd.Process.Kill()
	<-p.dead
}

func start(e *kit.Env, queue string) (model.Run, error) {
	raw, err := json.Marshal(kit.Payout(amount))
	if err != nil {
		return model.Run{}, err
	}
	payload, err := e.Codec.Put(e.T.Context(), kit.Tenant, queue, raw)
	if err != nil {
		return model.Run{}, err
	}
	run, _, err := e.Repo.Start(e.T.Context(), repository.StartParams{
		Tenant: kit.Tenant, User: "starter", WorkflowID: queue, WorkflowName: workflows.SettlementPayout, Queue: queue, Input: payload,
		InputHash: "h", RunID: e.IDs(), Now: e.App.Clock.Now(), TokenCap: 1 << 40, CostCapMicros: 1 << 40,
	})
	return run, err
}

func approve(e *kit.Env, run model.Run) error {
	_, err := e.Repo.Signal(e.T.Context(), repository.SignalParams{Tenant: kit.Tenant, Sender: "approver", Name: workflows.SignalApproval,
		SignalID: "a", RunID: run.ID, Payload: json.RawMessage(`{"approved":true}`), Now: e.App.Clock.Now()})
	return err
}

// watch approves the run once it waits and returns when it is closed, stopped, or the process has died.
func watch(e *kit.Env, run model.Run, p *process, killAfter <-chan time.Time) (string, error) {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-e.T.Context().Done():
			return "", e.T.Context().Err()
		case <-p.dead:
			return "died", nil
		case <-killAfter:
			p.kill()
			return "killed", nil
		case <-tick.C:
		}
		got, _, err := e.Repo.Get(e.T.Context(), kit.Tenant, run.ID)
		if err != nil {
			return "", err
		}
		switch {
		case got.Status == model.StatusWaiting:
			if err := approve(e, run); err != nil {
				return "", err
			}
		case model.Closed(got.Status), got.Status == model.StatusBlocked, got.Status == model.StatusEscalated:
			return got.Status, nil
		}
	}
}

// schedule runs one payout while its workers are killed at points chosen by the seed.
func schedule(e *kit.Env, bin, logs string, seed uint64) (kills int, err error) {
	rng := rand.New(rand.NewPCG(seed, 1))
	queue := fmt.Sprintf("seed-%d", seed)
	run, err := start(e, queue)
	if err != nil {
		return 0, err
	}
	if rng.IntN(4) == 0 { // sometimes the approval arrives before the wait
		if err := approve(e, run); err != nil {
			return 0, err
		}
	}
	planned := 1 + rng.IntN(maxKills)
	for attempt := range planned + maxRestarts {
		env := []string{"FAILPOINT_LOG=" + filepath.Join(logs, fmt.Sprintf("%d-%d", seed, attempt))}
		var after <-chan time.Time
		switch {
		case attempt >= planned: // these workers are left alone
		case rng.IntN(5) == 0: // die at an arbitrary moment, for example in the middle of a request
			after = time.After(time.Duration(100+rng.IntN(500)) * time.Millisecond)
		default:
			env = append(env, fmt.Sprintf("FAILPOINT_KILL_AT=%d", 1+rng.IntN(hitsPerRun/(attempt+1))))
		}
		p, err := spawn(e.T.Context(), e, bin, queue, env...)
		if err != nil {
			return kills, err
		}
		status, err := watch(e, run, p, after)
		p.kill()
		if err != nil {
			return kills, err
		}
		switch status {
		case "died", "killed":
			if attempt >= planned {
				// Nobody killed it. Restart it like a supervisor would, for example when the database was unreachable.
				restarts.Add(1)
				e.T.Logf("seed %d: a worker stopped by itself: %s", seed, p.out.String())
				continue
			}
			kills++
		case model.StatusCompleted:
			return kills, nil
		default:
			return kills, fmt.Errorf("seed %d ended as %s: %s", seed, status, p.out.String())
		}
	}
	return kills, fmt.Errorf("seed %d never finished", seed)
}

// restarts counts workers that stopped although the test did not kill them.
var restarts atomic.Int64

func TestR1_R2_RandomKills(t *testing.T) {
	seeds, parallel, first := intEnv("KILL_SEEDS", 1000), intEnv("KILL_PARALLEL", 8), intEnv("KILL_FIRST_SEED", 1)
	e, bin, logs := setup(t), buildWorker(t), t.TempDir()
	began := time.Now()
	kills := make([]int, seeds)
	var g errgroup.Group
	g.SetLimit(parallel)
	for i := range seeds {
		g.Go(func() (err error) {
			kills[i], err = schedule(e, bin, logs, uint64(first+i))
			return err
		})
	}
	failed := g.Wait() // reported after the ledger check, which matters more

	payouts := map[string][]string{}
	for _, m := range e.Fakes.Ledger("") {
		require.Equal(t, "payout", m.Kind)
		require.EqualValues(t, amount, m.AmountPaise)
		payouts[m.Reference] = append(payouts[m.Reference], m.TxnRef)
	}
	rows, err := e.Admin.Query(t.Context(), `SELECT workflow_id, output->>'outcome', output->>'txn_ref' FROM runs
		WHERE status = 'completed'`)
	require.NoError(t, err)
	var id, outcome, ref string
	checked := 0
	_, err = pgx.ForEachRow(rows, []any{&id, &outcome, &ref}, func() error {
		checked++
		require.Equal(t, workflows.OutcomePaid, outcome, id)
		require.Equal(t, []string{ref}, payouts[id], "%s: the bank must show exactly the one payout that the workflow reports", id)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, failed)
	require.Equal(t, seeds, checked)

	var repeated int
	require.NoError(t, e.Admin.QueryRow(t.Context(), `SELECT count(*) FROM journal done JOIN journal later USING (run_id, command_no)
		WHERE done.completes AND later.seq > done.seq`).Scan(&repeated))
	require.Zero(t, repeated, "nothing may happen to a command after it was committed")

	total := 0
	for _, k := range kills {
		total += k
	}
	points := killPoints(t, logs)
	t.Logf("%d schedules, %d kills, 0 duplicate or missing payouts, %d unplanned restarts, %s", seeds, total, restarts.Load(), time.Since(began).Round(time.Second))
	for _, p := range points {
		t.Log(p)
	}
	if seeds >= 1000 {
		require.GreaterOrEqual(t, len(points), 20, "the kills must cover the whole workflow")
	}
}

func killPoints(t *testing.T, dir string) []string {
	t.Helper()
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	count := map[string]int{}
	for _, f := range files {
		raw, err := os.ReadFile(filepath.Join(dir, f.Name()))
		require.NoError(t, err)
		count[strings.TrimSpace(string(raw))]++
	}
	var out []string
	for name, n := range count {
		out = append(out, fmt.Sprintf("%-32s %d", name, n))
	}
	sort.Strings(out)
	return out
}

// A worker stops for longer than its lease, another one takes over, and then the first one continues.
func TestR3_WorkerPausedPastItsLease(t *testing.T) {
	e, bin := setup(t), buildWorker(t)
	for _, point := range []string{
		"after-call:ocr", "before-write:commit_step", "before-write:effect_intent", "before-call:bank", "after-call:bank",
		"before-write:commit_effect", "before-write:finish",
	} {
		t.Run(point, func(t *testing.T) {
			t.Parallel()
			queue := strings.ReplaceAll(point, ":", "-")
			run, err := start(e, queue)
			require.NoError(t, err)
			require.NoError(t, approve(e, run))
			logFile := filepath.Join(t.TempDir(), "log")
			paused, err := spawn(t.Context(), e, bin, queue, "FAILPOINT_PAUSE_ON="+point, "FAILPOINT_PAUSE_FOR=6s", "FAILPOINT_LOG="+logFile)
			require.NoError(t, err)
			defer paused.kill()
			require.Eventually(t, func() bool { _, err := os.Stat(logFile); return err == nil }, 30*time.Second, 20*time.Millisecond)
			other, err := spawn(t.Context(), e, bin, queue)
			require.NoError(t, err)
			status, err := watch(e, run, other, nil)
			other.kill()
			require.NoError(t, err)
			require.Equal(t, model.StatusCompleted, status, other.out.String())
			before, err := e.Repo.History(t.Context(), kit.Tenant, run.ID, 0, 1000)
			require.NoError(t, err)

			time.Sleep(7 * time.Second) // let the paused worker wake up and try to continue; this is the point of the test
			paused.kill()
			require.Contains(t, paused.out.String(), "another worker owns this run")
			after, err := e.Repo.History(t.Context(), kit.Tenant, run.ID, 0, 1000)
			require.NoError(t, err)
			require.Equal(t, before, after, "the paused worker changed nothing")
			require.Len(t, e.Fakes.Ledger(queue), 1)
		})
	}
}
