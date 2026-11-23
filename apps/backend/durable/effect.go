package durable

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Capabilities states what a provider guarantees. They decide whether a retry after an unknown outcome is safe.
type Capabilities struct {
	// IdempotencyKeys means that a second request with the same key has no further effect.
	IdempotencyKeys bool
	// Lookup means that the provider can report the outcome for a key.
	Lookup bool
	// KeyRetention is how long the provider remembers a key. Zero means without limit.
	KeyRetention time.Duration
}

// LookupStatus is the answer to a lookup by key.
type LookupStatus int

const (
	LookupNotFound LookupStatus = iota
	LookupSucceeded
	LookupRejected
)

// Effect is an external action that must not happen twice.
type Effect[In, Out any] interface {
	Capabilities() Capabilities
	// Execute performs the action. Return Rejected(err) only for a definite refusal.
	Execute(ctx context.Context, key string, in In) (Out, error)
	// Lookup reports what happened to an earlier Execute with this key.
	Lookup(ctx context.Context, key string) (Out, LookupStatus, error)
	// Simulate stands in for Execute in a sandboxed fork. It must not contact the provider.
	Simulate(ctx context.Context, key string, in In) (Out, error)
}

// SideEffect performs an external action. The intent is stored first, then the call is made with an idempotency key, then
// the result is stored. After a crash or an unclear reply it asks the provider before trying again, and stops for a
// person when a retry could repeat the action.
func SideEffect[In, Out any](c *Context, name string, eff Effect[In, Out], in In, opts ...Option) (Out, error) {
	o := buildOptions(8, opts)
	cmd, rec, ok := c.begin(KindEffect, name, in)
	if !ok {
		var zero Out
		return zero, ErrCancelled
	}
	info := c.exec.Info()
	c.names[name]++
	// The key belongs to the workflow, not the run, so a fork with live effects cannot pay a second time.
	key := fmt.Sprintf("%s:%s:%s:%d", info.TenantID, info.WorkflowID, name, c.names[name])
	if rec != nil {
		return decode[Out](c, rec, o.schema)
	}

	r := effectRun[In, Out]{c: c, eff: eff, cmd: cmd, key: key, in: in, opts: o}
	if info.Sandbox {
		return r.simulate()
	}
	st := c.exec.Effect(cmd.No)
	if st == nil {
		earlier, err := c.exec.BeginEffect(c.ctx, cmd, key)
		c.must(err)
		if earlier != nil {
			return r.reconcile(earlier) // another run of this workflow already used the key
		}
		return r.execute()
	}
	r.failures = st.Attempts
	if st.NotExecuted {
		_, err := c.exec.BeginEffect(c.ctx, cmd, key)
		c.must(err)
		return r.execute()
	}
	return r.reconcile(st)
}

type effectRun[In, Out any] struct {
	c        *Context
	eff      Effect[In, Out]
	cmd      Command
	key      string
	in       In
	opts     options
	failures int
}

func (r *effectRun[In, Out]) simulate() (Out, error) {
	_, err := r.c.exec.BeginEffect(r.c.ctx, r.cmd, r.key)
	r.c.must(err)
	out, err := call(r.c.ctx, r.opts.timeout, func(ctx context.Context) (Out, error) {
		return r.eff.Simulate(ctx, r.key, r.in)
	})
	return r.finish(out, err)
}

func (r *effectRun[In, Out]) execute() (Out, error) {
	out, err := call(r.c.ctx, r.opts.timeout, func(ctx context.Context) (Out, error) {
		return r.eff.Execute(ctx, r.key, r.in)
	})
	var person *needsPersonError
	if errors.As(err, &person) {
		r.escalate(err.Error())
	}
	var rejected *rejectedError
	if err != nil && !errors.As(err, &rejected) {
		r.unknown(err)
	}
	return r.finish(out, err)
}

// reconcile runs when an intent exists without a result.
func (r *effectRun[In, Out]) reconcile(st *EffectState) (Out, error) {
	caps := r.eff.Capabilities()
	keyTrusted := caps.IdempotencyKeys &&
		(caps.KeyRetention == 0 || r.c.exec.Now().Sub(st.CreatedAt) < caps.KeyRetention)

	if caps.Lookup {
		type found struct {
			out    Out
			status LookupStatus
		}
		f, err := call(r.c.ctx, r.opts.timeout, func(ctx context.Context) (found, error) {
			out, status, err := r.eff.Lookup(ctx, r.key)
			return found{out, status}, err
		})
		switch {
		case err != nil:
			r.unknown(fmt.Errorf("lookup: %w", err))
		case f.status == LookupSucceeded:
			return r.finish(f.out, nil)
		case f.status == LookupRejected:
			return r.finish(f.out, Rejected(errors.New("provider reports the request was rejected")))
		}
	}
	if !keyTrusted {
		r.escalate("the outcome is unknown and a retry could repeat the action")
	}
	return r.execute()
}

func (r *effectRun[In, Out]) unknown(err error) {
	if r.c.ctx.Err() != nil {
		r.c.must(r.c.ctx.Err()) // stopping or fenced; the next owner reconciles
	}
	if r.failures+1 >= r.opts.maxAttempts {
		r.escalate("the outcome is still unknown after " + fmt.Sprint(r.failures+1) + " attempts: " + err.Error())
	}
	r.c.must(r.c.exec.EffectUnknown(r.c.ctx, r.cmd, err, r.opts.delay(r.failures+1)))
	r.c.stop(Outcome{Kind: Suspended})
}

func (r *effectRun[In, Out]) escalate(reason string) {
	r.c.must(r.c.exec.EscalateEffect(r.c.ctx, r.cmd, truncate(reason, 1000)))
	r.c.stop(Outcome{Kind: Suspended})
}

func (r *effectRun[In, Out]) finish(out Out, err error) (Out, error) {
	rec := &Recorded{Command: r.cmd, Schema: r.opts.schema}
	if err != nil {
		if r.c.compensating {
			r.escalate("compensation was rejected: " + err.Error())
		}
		rec.Err = toRecorded(err, CodeRejected)
	} else {
		encode(rec, out)
	}
	r.c.commit(*rec)
	return decode[Out](r.c, rec, r.opts.schema)
}

// OnFailure registers an undo action. If the workflow later fails or is cancelled, registered actions run in reverse
// order as side effects with their own keys. An undo that is rejected stops the run for a person.
func OnFailure[In, Out any](c *Context, name string, eff Effect[In, Out], in In, opts ...Option) {
	c.undo = append(c.undo, func() {
		// Rejections and unknown outcomes end the activation inside SideEffect, so there is no error to handle here.
		_, _ = SideEffect(c, name, eff, in, opts...)
	})
}

func (c *Context) compensate() {
	c.compensating = true
	for i := len(c.undo) - 1; i >= 0; i-- {
		c.undo[i]()
	}
}
