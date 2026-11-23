package durable

import (
	"encoding/json"
	"errors"
	"time"
)

// Signal is the result of WaitSignal.
type Signal[T any] struct {
	// TimedOut is true when the deadline passed first. The other fields are then empty.
	TimedOut bool
	ID       string
	Sender   string
	Payload  T
}

// WaitResult is the recorded result of a wait or sleep. The engine writes it when the wait ends.
type WaitResult struct {
	TimedOut bool            `json:"timed_out"`
	SignalID string          `json:"signal_id,omitempty"`
	Sender   string          `json:"sender,omitempty"`
	Payload  json.RawMessage `json:"payload,omitempty"`
}

// WaitSignal waits for a signal or the timeout, whichever is stored first. While it waits, the run holds no goroutine,
// connection or worker slot.
func WaitSignal[T any](c *Context, name string, timeout time.Duration) (Signal[T], error) {
	var out Signal[T]
	res, err := c.wait(KindWait, name, name, timeout)
	if err != nil {
		return out, err
	}
	out.TimedOut, out.ID, out.Sender = res.TimedOut, res.SignalID, res.Sender
	if !res.TimedOut && len(res.Payload) > 0 {
		if err := json.Unmarshal(res.Payload, &out.Payload); err != nil {
			return out, &Error{Code: CodeFailed, Message: "decode signal " + name + ": " + err.Error()}
		}
	}
	return out, nil
}

// Sleep pauses the workflow without holding a worker.
func Sleep(c *Context, name string, d time.Duration) error {
	_, err := c.wait(KindSleep, name, "", d)
	return err
}

// wait does not include the timeout in the command hash, so changing a configured timeout does not break open runs.
func (c *Context) wait(kind Kind, name, signal string, timeout time.Duration) (WaitResult, error) {
	cmd, rec, ok := c.begin(kind, name, signal)
	if !ok {
		return WaitResult{}, ErrCancelled
	}
	if rec == nil {
		var err error
		rec, err = c.exec.RegisterWait(c.ctx, cmd, signal, c.exec.Now().Add(timeout))
		if errors.Is(err, ErrCancelRequested) && !c.compensating {
			c.observeCancel()
			return WaitResult{}, ErrCancelled
		}
		c.must(err)
		if rec == nil {
			c.stop(Outcome{Kind: Suspended})
		}
		c.pos++
	}
	return decode[WaitResult](c, rec, 0)
}
