package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"runtime"
	"time"
)

// Context is passed to workflow code. It must not be used from other goroutines.
type Context struct {
	ctx   context.Context
	def   *Definition
	exec  Executor
	state State

	pos          int // commands finished so far
	replayed     int
	names        map[string]int
	cancelled    bool
	compensating bool
	undo         []func()
	outcome      Outcome
}

// Info returns the identity of the run.
func (c *Context) Info() Info { return c.exec.Info() }

// stop ends the workflow goroutine. Workflow code cannot intercept it, unlike a panic or a returned error.
func (c *Context) stop(o Outcome) {
	c.outcome = o
	runtime.Goexit()
}

func (c *Context) mismatch(expected, actual string) {
	err := &NonDeterminismError{Position: c.pos + 1, Expected: expected, Actual: actual}
	c.stop(Outcome{Kind: Blocked, Err: err})
}

// must ends the activation when progress could not be stored.
func (c *Context) must(err error) {
	if err != nil {
		c.stop(Outcome{Kind: Abandoned, Err: err})
	}
}

// begin numbers the next command. It returns the recorded result when there is one. The second result is false when
// the run is cancelled and the caller must return ErrCancelled.
func (c *Context) begin(kind Kind, name string, input any) (Command, *Recorded, bool) {
	if c.cancelled && !c.compensating {
		return Command{}, nil, false
	}
	cmd := Command{No: c.pos + 1, Kind: kind, Name: name, InputHash: hashInput(input)}

	if c.pos < len(c.state.History) {
		rec := c.state.History[c.pos]
		if rec.Kind == KindCancel && !c.compensating {
			c.pos++
			c.replayed++
			c.cancelled = true
			return cmd, nil, false
		}
		if rec.Command != cmd {
			c.mismatch(rec.Command.String(), cmd.String())
		}
		c.pos++
		c.replayed++
		return cmd, &rec, true
	}

	// A command that was started but not finished must be the one the code asks for now.
	if o := c.state.Open; o != nil && o.No == cmd.No && *o != cmd {
		c.mismatch(o.String(), cmd.String())
	}
	// An effect that may already have happened is resolved before cancellation takes effect.
	openEffect := c.state.Open != nil && c.state.Open.No == cmd.No && c.state.Open.Kind == KindEffect
	if c.exec.CancelRequested() && !c.compensating && !openEffect {
		c.observeCancel()
		return cmd, nil, false
	}
	return cmd, nil, true
}

func (c *Context) observeCancel() {
	c.commit(Recorded{Command: Command{No: c.pos + 1, Kind: KindCancel, Name: "cancel"}})
	c.cancelled = true
}

func (c *Context) commit(rec Recorded) {
	c.must(c.exec.Commit(c.ctx, rec))
	c.pos++
}

func hashInput(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("durable: input is not JSON-encodable: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}

// decode turns a finished command into the caller's type, converting old schemas first.
func decode[Out any](c *Context, rec *Recorded, want int) (Out, error) {
	var out Out
	if rec.Err != nil {
		return out, rec.Err
	}
	raw := rec.Output
	for v := max(rec.Schema, 1); v < want; v++ {
		up, ok := c.def.upcasters[upcastKey{rec.Name, v}]
		if !ok {
			c.stop(Outcome{Kind: Blocked, Err: fmt.Errorf("no upcaster for %q from schema %d to %d", rec.Name, v, v+1)})
		}
		next, err := up(raw)
		if err != nil {
			c.stop(Outcome{Kind: Blocked, Err: fmt.Errorf("upcast %q from schema %d: %w", rec.Name, v, err)})
		}
		raw = next
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		c.stop(Outcome{Kind: Blocked, Err: fmt.Errorf("decode recorded result of %q: %w", rec.Name, err)})
	}
	return out, nil
}

// encode prepares a result for storage. Results that cannot be stored become recorded failures.
func encode(rec *Recorded, out any) {
	raw, err := json.Marshal(out)
	switch {
	case err != nil:
		rec.Err = &Error{Code: CodeFailed, Message: "encode result: " + err.Error()}
	case len(raw) > MaxPayloadBytes:
		rec.Err = &Error{Code: CodePayloadTooLarge, Message: fmt.Sprintf("result is %d bytes", len(raw))}
	default:
		rec.Output = raw
	}
}

// Now returns the current time. Replay returns the recorded time.
func Now(c *Context) (time.Time, error) {
	return record(c, KindNow, "now", func() time.Time { return c.exec.Now().UTC() })
}

// NewID returns a new unique ID. Replay returns the recorded ID.
func NewID(c *Context) (string, error) {
	return record(c, KindID, "id", c.exec.NewID)
}

func record[T any](c *Context, kind Kind, name string, fn func() T) (T, error) {
	cmd, rec, ok := c.begin(kind, name, nil)
	if !ok {
		var zero T
		return zero, ErrCancelled
	}
	if rec == nil {
		rec = &Recorded{Command: cmd}
		encode(rec, fn())
		c.commit(*rec)
	}
	return decode[T](c, rec, 0)
}

// Version lets code change while runs are open. New runs record and return maxV. A run whose history was written before
// the gate existed gets minV and keeps following the old path.
func Version(c *Context, gate string, minV, maxV int) (int, error) {
	inHistory := c.pos < len(c.state.History)
	if inHistory {
		next := c.state.History[c.pos]
		if next.Kind != KindCancel && (next.Kind != KindVersion || next.Name != gate) {
			return minV, nil
		}
	} else if o := c.state.Open; o != nil && o.No == c.pos+1 {
		return minV, nil
	}
	v, err := record(c, KindVersion, gate, func() int { return maxV })
	if err != nil {
		return 0, err
	}
	if v < minV || v > maxV {
		c.mismatch(fmt.Sprintf("version %d of gate %q", v, gate), fmt.Sprintf("a version from %d to %d", minV, maxV))
	}
	return v, nil
}
