package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"durable-agent-workflows/apps/backend/durable"
)

var fullBank = durable.Capabilities{IdempotencyKeys: true, Lookup: true, KeyRetention: 24 * time.Hour}

func double(_ context.Context, n int) (int, error) { return n * 2, nil }

func TestR1_CommittedStepIsNotRepeated(t *testing.T) {
	calls := 0
	count := func(_ context.Context, n int) (int, error) { calls++; return n + 1, nil }
	d := durable.Define("test", 1, func(c *durable.Context, n int) (int, error) {
		a, err := durable.Step(c, "a", count, n)
		if err != nil {
			return 0, err
		}
		if err := durable.Sleep(c, "pause", time.Hour); err != nil {
			return 0, err
		}
		return durable.Step(c, "b", count, a)
	})
	m := newMemory(1)
	out := m.finish(d)
	require.Equal(t, durable.Completed, out.Kind, "%v", out.Err)
	require.JSONEq(t, "3", string(out.Output))
	require.Equal(t, 2, calls)
}

func TestR4_ChangedCodeIsDetected(t *testing.T) {
	step := func(name string, in int) func(*durable.Context, int) (int, error) {
		return func(c *durable.Context, _ int) (int, error) { return durable.Step(c, name, double, in) }
	}
	original := durable.Define("test", 1, step("a", 1))
	cases := map[string]*durable.Definition{
		"renamed step":  durable.Define("test", 1, step("b", 1)),
		"changed input": durable.Define("test", 1, step("a", 2)),
		"changed kind": durable.Define("test", 1, func(c *durable.Context, _ int) (int, error) {
			return 0, durable.Sleep(c, "a", time.Second)
		}),
		"removed step": durable.Define("test", 1, func(*durable.Context, int) (int, error) { return 0, nil }),
		"extra step first": durable.Define("test", 1, func(c *durable.Context, _ int) (int, error) {
			if _, err := durable.NewID(c); err != nil {
				return 0, err
			}
			return durable.Step(c, "a", double, 1)
		}),
	}
	for name, changed := range cases {
		t.Run(name, func(t *testing.T) {
			m := newMemory(1)
			require.Equal(t, durable.Completed, m.finish(original).Kind)
			writes := m.writes
			out := m.activate(changed)
			require.Equal(t, durable.Blocked, out.Kind)
			var mismatch *durable.NonDeterminismError
			require.ErrorAs(t, out.Err, &mismatch)
			require.Equal(t, 1, mismatch.Position)
			require.Equal(t, writes, m.writes, "a mismatch must not write")
		})
	}
}

func TestR4_ChangedCodeIsDetectedAtAnOpenCommand(t *testing.T) {
	bank := newBank(fullBank)
	pay := func(name string) *durable.Definition {
		return durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
			return durable.SideEffect(c, name, bank, n)
		})
	}
	m := newMemory(1)
	bank.loseNext = true
	require.Equal(t, durable.Suspended, m.activate(pay("pay")).Kind)
	out := m.activate(pay("transfer"))
	require.Equal(t, durable.Blocked, out.Kind)
	require.Equal(t, 1, bank.total())
}

func TestR2_LostReplyIsReconciled(t *testing.T) {
	for name, caps := range map[string]durable.Capabilities{
		"keys and lookup": fullBank, "keys only": {IdempotencyKeys: true}, "lookup only": {Lookup: true},
	} {
		t.Run(name, func(t *testing.T) {
			bank := newBank(caps)
			bank.loseNext = true
			m := newMemory(1)
			out := m.finish(durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
				return durable.SideEffect(c, "pay", bank, n)
			}))
			require.Equal(t, durable.Completed, out.Kind, "%v", out.Err)
			require.JSONEq(t, `"receipt t1:w1:pay:1"`, string(out.Output))
			require.Equal(t, 1, bank.total())
		})
	}
}

func TestR2_NoGuaranteesStopsForAPerson(t *testing.T) {
	bank := newBank(durable.Capabilities{})
	bank.loseNext = true
	m := newMemory(1)
	d := durable.Define("test", 1, func(c *durable.Context, n int) (string, error) { return durable.SideEffect(c, "pay", bank, n) })
	require.Equal(t, durable.Suspended, m.finish(d).Kind)
	require.Contains(t, m.escal, "could repeat")
	require.Equal(t, 1, bank.calls)
}

func TestR2_ExpiredKeyIsNotTrusted(t *testing.T) {
	bank := newBank(fullBank)
	d := durable.Define("test", 1, func(c *durable.Context, n int) (string, error) { return durable.SideEffect(c, "pay", bank, n) })
	m := newMemory(1)
	m.crashAt, m.after = 1, true // the intent is stored, the bank is never called
	require.Equal(t, durable.Abandoned, m.activate(d).Kind)
	m.now = m.now.Add(25 * time.Hour)
	require.Equal(t, durable.Suspended, m.activate(d).Kind)
	require.NotEmpty(t, m.escal)
	require.Zero(t, bank.calls)
}

func TestR2_EarlierRunWithTheSameKeyIsReconciled(t *testing.T) {
	bank := newBank(fullBank)
	bank.paid["t1:w1:pay:1"] = 1
	m := newMemory(1)
	m.earlier = &durable.EffectState{CreatedAt: m.now.Add(-48 * time.Hour)}
	out := m.finish(durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
		return durable.SideEffect(c, "pay", bank, n)
	}))
	require.Equal(t, durable.Completed, out.Kind)
	require.Zero(t, bank.calls)
	require.Equal(t, 1, bank.total())
}

func TestR7_SandboxOnlySimulates(t *testing.T) {
	bank := newBank(fullBank)
	m := newMemory(1)
	m.sandbox = true
	out := m.finish(durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
		return durable.SideEffect(c, "pay", bank, n)
	}))
	require.Equal(t, durable.Completed, out.Kind)
	require.Zero(t, bank.calls+bank.lookups)
	require.Equal(t, 1, bank.simul)
}

func TestStepRetriesThenFails(t *testing.T) {
	calls := 0
	d := durable.Define("test", 1, func(c *durable.Context, n int) (int, error) {
		return durable.Step(c, "a", func(context.Context, int) (int, error) { calls++; return 0, errors.New("down") }, n,
			durable.WithMaxAttempts(3))
	})
	out := newMemory(1).finish(d)
	require.Equal(t, durable.Failed, out.Kind)
	require.Equal(t, 3, calls)
}

func TestStepPermanentErrorAndPanic(t *testing.T) {
	calls := 0
	run := func(fn func(context.Context, int) (int, error)) durable.Outcome {
		calls = 0
		return newMemory(1).finish(durable.Define("test", 1, func(c *durable.Context, n int) (int, error) {
			return durable.Step(c, "a", fn, n, durable.WithMaxAttempts(2))
		}))
	}
	out := run(func(context.Context, int) (int, error) { calls++; return 0, durable.Permanent(errors.New("bad")) })
	require.Equal(t, durable.Failed, out.Kind)
	require.Equal(t, 1, calls)
	out = run(func(context.Context, int) (int, error) { calls++; panic("boom") })
	require.Equal(t, durable.Failed, out.Kind)
	require.Equal(t, 2, calls)
}

func TestWorkflowPanicBlocks(t *testing.T) {
	out := newMemory(1).finish(durable.Define("test", 1, func(*durable.Context, int) (int, error) { panic("bug") }))
	require.Equal(t, durable.Blocked, out.Kind)
}

func TestCompensationRunsInReverseOrder(t *testing.T) {
	bank := newBank(fullBank)
	bad := newBank(fullBank)
	bad.reject = true
	m := newMemory(1)
	out := m.finish(durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
		for _, name := range []string{"one", "two"} {
			if _, err := durable.SideEffect(c, name, bank, n); err != nil {
				return "", err
			}
			durable.OnFailure(c, "undo_"+name, bank, n)
		}
		return durable.SideEffect(c, "three", bad, n)
	}))
	require.Equal(t, durable.Failed, out.Kind)
	var names []string
	for _, h := range m.history {
		names = append(names, h.Name)
	}
	require.Equal(t, []string{"one", "two", "three", "undo_two", "undo_one"}, names)
}

func TestRejectedCompensationStopsForAPerson(t *testing.T) {
	bank, bad := newBank(fullBank), newBank(fullBank)
	bad.reject = true
	m := newMemory(1)
	out := m.finish(durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
		if _, err := durable.SideEffect(c, "pay", bank, n); err != nil {
			return "", err
		}
		durable.OnFailure(c, "undo", bad, n)
		return "", errors.New("later failure")
	}))
	require.Equal(t, durable.Suspended, out.Kind)
	require.Contains(t, m.escal, "compensation")
}

func TestCancelCompensates(t *testing.T) {
	bank := newBank(fullBank)
	d := durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
		if _, err := durable.SideEffect(c, "pay", bank, n); err != nil {
			return "", err
		}
		durable.OnFailure(c, "undo", bank, n)
		_, err := durable.WaitSignal[bool](c, "go", time.Hour)
		return "", err
	})
	m := newMemory(1)
	require.Equal(t, durable.Suspended, m.finish(d).Kind)
	m.cancel, m.waiting, m.open = true, "", nil
	require.Equal(t, durable.Cancelled, m.finish(d).Kind)
	require.Equal(t, 1, bank.paid["t1:w1:undo:1"])
	require.Equal(t, durable.Cancelled, m.activate(d).Kind, "replay of a cancelled run ends the same way")
}

func TestVersionGate(t *testing.T) {
	old := durable.Define("test", 1, func(c *durable.Context, n int) (int, error) {
		if err := durable.Sleep(c, "pause", time.Hour); err != nil {
			return 0, err
		}
		return durable.Step(c, "a", double, n)
	})
	gated := durable.Define("test", 1, func(c *durable.Context, n int) (int, error) {
		v, err := durable.Version(c, "triple", 1, 2)
		if err != nil {
			return 0, err
		}
		if err := durable.Sleep(c, "pause", time.Hour); err != nil {
			return 0, err
		}
		if v == 2 {
			n++
		}
		return durable.Step(c, "a", double, n)
	})
	m := newMemory(1)
	require.Equal(t, durable.Suspended, m.activate(old).Kind)
	m.wake(durable.WaitResult{TimedOut: true})
	out := m.finish(gated)
	require.Equal(t, durable.Completed, out.Kind, "%v", out.Err)
	require.JSONEq(t, "2", string(out.Output), "an open run keeps the old path")

	out = newMemory(1).finish(gated)
	require.JSONEq(t, "4", string(out.Output), "a new run takes the new path")
}

func TestUpcast(t *testing.T) {
	type v2 struct{ Value, Extra int }
	d1 := durable.Define("test", 1, func(c *durable.Context, n int) (int, error) { return durable.Step(c, "a", double, n) })
	step := func(_ context.Context, n int) (v2, error) { return v2{n * 2, 1}, nil }
	d2 := func() *durable.Definition {
		return durable.Define("test", 1, func(c *durable.Context, n int) (v2, error) {
			return durable.Step(c, "a", step, n, durable.WithSchema(2))
		})
	}
	m := newMemory(1)
	m.finish(d1)
	require.Equal(t, durable.Blocked, m.activate(d2()).Kind, "a missing converter must not be guessed")
	out := m.activate(d2().Upcast("a", 1, func(raw json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"Value":` + string(raw) + `,"Extra":0}`), nil
	}))
	require.Equal(t, durable.Completed, out.Kind, "%v", out.Err)
	require.JSONEq(t, `{"Value":2,"Extra":0}`, string(out.Output))
}

func TestRecordedTimeAndIDsAreStable(t *testing.T) {
	d := durable.Define("test", 1, func(c *durable.Context, _ int) ([]string, error) {
		now, err := durable.Now(c)
		if err != nil {
			return nil, err
		}
		id, err := durable.NewID(c)
		return []string{now.String(), id}, err
	})
	m := newMemory(1)
	first := m.activate(d)
	require.Equal(t, string(first.Output), string(m.activate(d).Output))
}

func TestOversizedResultFails(t *testing.T) {
	out := newMemory(1).finish(durable.Define("test", 1, func(c *durable.Context, n int) (string, error) {
		return durable.Step(c, "a", func(context.Context, int) (string, error) { return strings.Repeat("x", durable.MaxPayloadBytes), nil }, n)
	}))
	require.Equal(t, durable.Failed, out.Kind)
	require.ErrorIs(t, out.Err, &durable.Error{Code: durable.CodePayloadTooLarge})
}
