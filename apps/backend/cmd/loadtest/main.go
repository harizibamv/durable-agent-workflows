// Command loadtest measures the running Compose stack. See docs/RESULTS.md for how to run it and what it found.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/internal/app"
	"durable-agent-workflows/apps/backend/internal/config"
)

const usage = `usage: loadtest <test> [flags]
  starts    start payouts at a steady rate through the API
  waiting   fill the database with waiting payouts, then release some at once
  recovery  measure resuming runs with short and long histories, with and without snapshots`

// test holds what every measurement needs.
type test struct {
	*app.App
	workers []string // metrics addresses
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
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
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	rate := fs.Int("rate", 50, "starts per second")
	duration := fs.Duration("duration", 10*time.Minute, "how long to start payouts")
	count := fs.Int("count", 250_000, "waiting payouts to create")
	release := fs.Int("release", 10_000, "waiting payouts to release at once")
	runs := fs.Int("runs", 100, "runs per history length")
	api := fs.String("api", "http://api:8080", "API address")
	workers := fs.String("workers", "worker-v1:9090,worker-v2:9090", "worker metrics addresses")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	cfg.Database.MaxOpenConns = 32
	a, err := app.New(ctx, cfg, zerolog.Nop())
	if err != nil {
		return err
	}
	defer a.Close()
	t := &test{App: a, workers: strings.Split(*workers, ",")}
	fmt.Printf("%s  loadtest %s\n", time.Now().UTC().Format(time.RFC3339), strings.Join(args, " "))
	switch args[0] {
	case "starts":
		return t.starts(ctx, *api, *rate, *duration)
	case "waiting":
		return t.waiting(ctx, *count, *release)
	case "recovery":
		return t.recovery(ctx, *runs)
	}
	return errors.New(usage)
}

// summary prints exact percentiles.
func summary(name string, d []time.Duration) {
	if len(d) == 0 {
		fmt.Printf("%-34s no samples\n", name)
		return
	}
	slices.Sort(d)
	at := func(q float64) time.Duration {
		return d[min(len(d)-1, int(q*float64(len(d))))].Round(10 * time.Microsecond)
	}
	fmt.Printf("%-34s n=%-7d p50=%-9v p95=%-9v p99=%-9v max=%v\n", name, len(d), at(0.5), at(0.95), at(0.99), d[len(d)-1].Round(time.Microsecond))
}

// histogram is a Prometheus histogram summed over workers.
type histogram map[float64]uint64

// writes reads the workers' store-write histograms, by operation.
func (t *test) writes(ctx context.Context) (map[string]histogram, error) {
	out := map[string]histogram{}
	for _, addr := range t.workers {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
		if err != nil {
			return nil, err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		parser := expfmt.NewTextParser(model.UTF8Validation)
		families, err := parser.TextToMetricFamilies(res.Body)
		_ = res.Body.Close()
		if err != nil {
			return nil, err
		}
		family, ok := families["durable_store_write_seconds"]
		if !ok {
			continue // this worker has not written yet
		}
		for _, m := range family.GetMetric() {
			op := label(m, "op")
			if out[op] == nil {
				out[op] = histogram{}
			}
			for _, b := range m.GetHistogram().GetBucket() {
				out[op][b.GetUpperBound()] += b.GetCumulativeCount()
			}
		}
	}
	return out, nil
}

func label(m *dto.Metric, name string) string {
	for _, l := range m.GetLabel() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

// printWrites shows the change between two readings. Quantiles are interpolated within buckets.
func printWrites(before, after map[string]histogram) {
	ops := make([]string, 0, len(after))
	for op := range after {
		ops = append(ops, op)
	}
	slices.Sort(ops)
	all := histogram{}
	for _, op := range ops {
		h := histogram{}
		for bound, n := range after[op] {
			h[bound] = n - before[op][bound]
			all[bound] += h[bound]
		}
		h.print("store write " + op)
	}
	all.print("store write, all operations")
}

func (h histogram) print(name string) {
	bounds := make([]float64, 0, len(h))
	for b := range h {
		bounds = append(bounds, b)
	}
	slices.Sort(bounds)
	if len(bounds) == 0 || h[bounds[len(bounds)-1]] == 0 {
		return
	}
	total := float64(h[bounds[len(bounds)-1]])
	at := func(q float64) string {
		low, below := 0.0, 0.0
		for _, b := range bounds {
			n := float64(h[b])
			if n >= q*total {
				if b > 1e9 {
					return fmt.Sprintf(">%.0fms", low*1000)
				}
				return fmt.Sprintf("~%.1fms", (low+(b-low)*(q*total-below)/max(n-below, 1))*1000)
			}
			low, below = b, n
		}
		return "?"
	}
	fmt.Printf("%-34s n=%-7.0f p50=%-9s p95=%-9s p99=%s\n", name, total, at(0.5), at(0.95), at(0.99))
}
