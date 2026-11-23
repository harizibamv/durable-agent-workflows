package durable_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"

	"durable-agent-workflows/apps/backend/durable"
)

// op is one durable call in a generated workflow.
type op struct {
	Kind   string
	Name   string
	Branch bool // run the next operation only if the result so far is even
}

func program(ops []op, bank *bank, runs map[string]int) *durable.Definition {
	return durable.Define("test", 1, func(c *durable.Context, n int) (int, error) {
		skip := false
		for i, o := range ops {
			if skip {
				skip = false
				continue
			}
			var err error
			switch o.Kind {
			case "step", "failing":
				var got int
				got, err = durable.Step(c, o.Name, func(_ context.Context, n int) (int, error) {
					runs[fmt.Sprintf("%d", i)]++
					if o.Kind == "failing" {
						return 0, durable.Permanent(errors.New("no"))
					}
					return n*3 + 1, nil
				}, n)
				if err == nil {
					n = got
				} else {
					n, err = n+7, nil // workflows may handle errors
				}
			case "effect":
				_, err = durable.SideEffect(c, o.Name, bank, n)
			case "sleep":
				err = durable.Sleep(c, o.Name, time.Minute)
			case "id":
				var id string
				id, err = durable.NewID(c)
				n += len(id)
			case "now":
				var now time.Time
				now, err = durable.Now(c)
				n += now.Second()
			case "version":
				var v int
				v, err = durable.Version(c, o.Name+fmt.Sprint(i), 1, 2)
				n += v
			}
			if err != nil {
				return 0, err
			}
			skip = o.Branch && n%2 == 0
		}
		return n, nil
	})
}

func genOps(t *rapid.T) []op {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) op {
		return op{
			Kind:   rapid.SampledFrom([]string{"step", "step", "failing", "effect", "sleep", "id", "now", "version"}).Draw(t, "kind"),
			Name:   rapid.SampledFrom([]string{"a", "b", "c"}).Draw(t, "name"),
			Branch: rapid.Bool().Draw(t, "branch"),
		}
	}), 1, 12).Draw(t, "ops")
}

// Every prefix of a history must replay without a mismatch, and the commands and values in it must be used unchanged.
func TestR4_AnyHistoryPrefixReplaysConsistently(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ops := genOps(t)
		full := newMemory(rapid.IntRange(0, 100).Draw(t, "input"))
		want := full.finish(program(ops, newBank(fullBank), map[string]int{}))
		require.Equal(t, durable.Completed, want.Kind, "%v", want.Err)

		again := full.activate(program(ops, newBank(fullBank), map[string]int{}))
		require.Equal(t, string(want.Output), string(again.Output))
		require.Equal(t, len(full.history), again.Replayed)

		for n := range full.history {
			part := newMemory(0)
			part.input, part.history = full.input, append([]durable.Recorded(nil), full.history[:n]...)
			out := part.finish(program(ops, newBank(fullBank), map[string]int{}))
			require.Equal(t, durable.Completed, out.Kind, "prefix %d: %v", n, out.Err)
			require.Equal(t, full.history[:n], part.history[:n])
			require.Equal(t, full.history[n].Command, part.history[n].Command, "the first new command depends only on the prefix")
		}
	})
}

// A crash before or after any single write must not repeat a committed step or a payment.
func TestR1_R2_CrashAtAnyWrite(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ops := genOps(t)
		clean := newMemory(5)
		cleanBank := newBank(fullBank)
		clean.finish(program(ops, cleanBank, map[string]int{}))

		m := newMemory(5)
		m.crashAt = rapid.IntRange(1, clean.writes+1).Draw(t, "crash")
		m.after = rapid.Bool().Draw(t, "after")
		b, runs := newBank(fullBank), map[string]int{}
		out := m.finish(program(ops, b, runs))
		require.Equal(t, durable.Completed, out.Kind, "%v", out.Err)
		for key, n := range b.paid {
			require.Equal(t, 1, n, key)
		}
		repeated := 0
		for _, n := range runs {
			repeated += n - 1
		}
		if m.after {
			require.Zero(t, repeated, "every finished step was committed, so none may run again")
		} else {
			require.LessOrEqual(t, repeated, 1, "only the uncommitted step may run again")
		}
	})
}
