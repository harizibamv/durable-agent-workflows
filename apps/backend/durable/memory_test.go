package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"durable-agent-workflows/apps/backend/durable"
)

var errCrash = errors.New("crash")

// memory is an Executor that keeps one run in memory. It can crash before or after any write.
type memory struct {
	now     time.Time
	ids     int
	input   json.RawMessage
	history []durable.Recorded
	open    *durable.Command
	fails   int
	effect  *durable.EffectState
	earlier *durable.EffectState
	cancel  bool
	sandbox bool
	signals map[string]json.RawMessage
	waiting string // signal name, or "timer"
	escal   string
	budget  int64

	writes  int
	crashAt int // write number, 0 for never
	after   bool
}

func newMemory(input any) *memory {
	raw, _ := json.Marshal(input)
	return &memory{now: time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC), input: raw, signals: map[string]json.RawMessage{}, budget: 1000}
}

// write applies fn unless a crash is planned for this write.
func (m *memory) write(fn func()) error {
	m.writes++
	if m.writes == m.crashAt && !m.after {
		return errCrash
	}
	fn()
	if m.writes == m.crashAt {
		return errCrash
	}
	return nil
}

func (m *memory) Info() durable.Info {
	return durable.Info{TenantID: "t1", WorkflowID: "w1", WorkflowName: "test", RunID: "r1", CodeVersion: 1, Sandbox: m.sandbox}
}
func (m *memory) Now() time.Time        { m.now = m.now.Add(time.Second); return m.now }
func (m *memory) NewID() string         { m.ids++; return fmt.Sprintf("id-%d", m.ids) }
func (m *memory) CancelRequested() bool { return m.cancel }

func (m *memory) Commit(_ context.Context, rec durable.Recorded) error {
	return m.write(func() {
		m.history = append(m.history, rec)
		m.open, m.fails, m.effect = nil, 0, nil
	})
}

func (m *memory) FailedAttempts(int) int { return m.fails }

func (m *memory) RetryLater(_ context.Context, cmd durable.Command, _ error, d time.Duration) error {
	return m.write(func() { m.open = &cmd; m.fails++; m.now = m.now.Add(d) })
}

func (m *memory) RegisterWait(_ context.Context, cmd durable.Command, signal string, _ time.Time) (*durable.Recorded, error) {
	if m.cancel {
		return nil, durable.ErrCancelRequested
	}
	var rec *durable.Recorded
	err := m.write(func() {
		if payload, ok := m.signals[signal]; ok && signal != "" {
			delete(m.signals, signal)
			raw, _ := json.Marshal(durable.WaitResult{SignalID: "s", Sender: "u", Payload: payload})
			rec = &durable.Recorded{Command: cmd, Output: raw}
			m.history = append(m.history, *rec)
			return
		}
		m.open, m.waiting = &cmd, signal
		if signal == "" {
			m.waiting = "timer"
		}
	})
	return rec, err
}

// wake ends the open wait.
func (m *memory) wake(res durable.WaitResult) {
	raw, _ := json.Marshal(res)
	m.history = append(m.history, durable.Recorded{Command: *m.open, Output: raw})
	m.open, m.waiting = nil, ""
}

func (m *memory) Effect(int) *durable.EffectState { return m.effect }

func (m *memory) BeginEffect(_ context.Context, cmd durable.Command, key string) (*durable.EffectState, error) {
	return m.earlier, m.write(func() { m.open = &cmd; m.effect = &durable.EffectState{Key: key, CreatedAt: m.now} })
}

func (m *memory) EffectUnknown(_ context.Context, _ durable.Command, _ error, d time.Duration) error {
	return m.write(func() { m.effect.Attempts++; m.now = m.now.Add(d) })
}

func (m *memory) EscalateEffect(_ context.Context, _ durable.Command, reason string) error {
	return m.write(func() { m.escal = reason })
}

func (m *memory) Reserve(_ context.Context, _ durable.Command, tokens, _ int64) error {
	if tokens > m.budget {
		return durable.ErrBudgetExceeded
	}
	m.budget -= tokens
	return nil
}

func (m *memory) Settle(_ context.Context, _ durable.Command, reserved, _, used, _ int64) error {
	m.budget += reserved - used
	return nil
}

// activate runs the workflow once from its stored state.
func (m *memory) activate(d *durable.Definition) durable.Outcome {
	history := append([]durable.Recorded(nil), m.history...)
	return d.Run(context.Background(), durable.State{Input: m.input, History: history, Open: m.open}, m)
}

// finish activates until the run ends, stops for a person, or waits for a signal. Timers fire at once and crashes recover.
func (m *memory) finish(d *durable.Definition) durable.Outcome {
	for {
		out := m.activate(d)
		switch {
		case out.Kind == durable.Suspended && m.waiting == "timer":
			m.wake(durable.WaitResult{TimedOut: true})
		case out.Kind == durable.Suspended && (m.waiting != "" || m.escal != ""):
			return out
		case out.Kind == durable.Suspended, out.Kind == durable.Abandoned:
			// A crash can land after the wait was stored.
			if m.waiting == "timer" {
				m.wake(durable.WaitResult{TimedOut: true})
			} else if m.waiting != "" || m.escal != "" {
				return out
			}
		default:
			return out
		}
	}
}

// bank is a provider that records what it did.
type bank struct {
	caps     durable.Capabilities
	paid     map[string]int // transfers by key
	calls    int
	lookups  int
	loseNext bool // perform the next payment but report an error
	reject   bool
	simul    int
}

func newBank(caps durable.Capabilities) *bank { return &bank{caps: caps, paid: map[string]int{}} }

func (b *bank) Capabilities() durable.Capabilities { return b.caps }

func (b *bank) Execute(_ context.Context, key string, _ int) (string, error) {
	b.calls++
	if b.reject {
		return "", durable.Rejected(errors.New("account closed"))
	}
	if b.paid[key] == 0 || !b.caps.IdempotencyKeys {
		b.paid[key]++
	}
	if b.loseNext {
		b.loseNext = false
		return "", errors.New("timeout")
	}
	return "receipt " + key, nil
}

func (b *bank) Lookup(_ context.Context, key string) (string, durable.LookupStatus, error) {
	b.lookups++
	if b.paid[key] == 0 {
		return "", durable.LookupNotFound, nil
	}
	return "receipt " + key, durable.LookupSucceeded, nil
}

func (b *bank) Simulate(context.Context, string, int) (string, error) {
	b.simul++
	return "simulated", nil
}

func (b *bank) total() (n int) {
	for _, v := range b.paid {
		n += v
	}
	return n
}
