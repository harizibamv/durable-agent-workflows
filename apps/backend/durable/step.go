package durable

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const maxBackoff = 10 * time.Minute

type options struct {
	maxAttempts int
	timeout     time.Duration
	backoff     time.Duration
	schema      int
}

// Option adjusts a Step or SideEffect.
type Option func(*options)

// WithMaxAttempts limits how often the work is tried before it fails or, for a side effect, escalates.
func WithMaxAttempts(n int) Option { return func(o *options) { o.maxAttempts = n } }

// WithTimeout limits one attempt.
func WithTimeout(d time.Duration) Option { return func(o *options) { o.timeout = d } }

// WithBackoff sets the first retry delay. It doubles each time, up to ten minutes.
func WithBackoff(d time.Duration) Option { return func(o *options) { o.backoff = d } }

// WithSchema sets the schema version of the recorded result. See Definition.Upcast.
func WithSchema(v int) Option { return func(o *options) { o.schema = v } }

func buildOptions(attempts int, opts []Option) options {
	o := options{maxAttempts: attempts, timeout: 30 * time.Second, backoff: time.Second, schema: 1}
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

func (o options) delay(failures int) time.Duration {
	d := o.backoff
	for range failures - 1 {
		d *= 2
		if d >= maxBackoff {
			return maxBackoff
		}
	}
	return d
}

// StepInfo is available to step code through StepInfoFrom.
type StepInfo struct {
	Info
	Command Command
	Attempt int
	Budget  Budget
}

type stepInfoKey struct{}

// StepInfoFrom returns details of the running step.
func StepInfoFrom(ctx context.Context) (StepInfo, bool) {
	si, ok := ctx.Value(stepInfoKey{}).(StepInfo)
	return si, ok
}

// Step runs fn once and records its result. It retries errors with a durable backoff that holds no worker slot. If a
// worker crashes after fn returns and before the result is stored, fn runs again.
func Step[In, Out any](
	c *Context, name string, fn func(context.Context, In) (Out, error), in In, opts ...Option,
) (Out, error) {
	o := buildOptions(5, opts)
	cmd, rec, ok := c.begin(KindStep, name, in)
	if !ok {
		var zero Out
		return zero, ErrCancelled
	}
	if rec != nil {
		return decode[Out](c, rec, o.schema)
	}

	failures := c.exec.FailedAttempts(cmd.No)
	info := StepInfo{Info: c.exec.Info(), Command: cmd, Attempt: failures + 1, Budget: c.exec}
	out, err := call(context.WithValue(c.ctx, stepInfoKey{}, info), o.timeout, func(ctx context.Context) (Out, error) {
		return fn(ctx, in)
	})
	if c.ctx.Err() != nil {
		c.must(c.ctx.Err()) // the worker is stopping or lost the run; this is not the step's failure
	}
	rec = &Recorded{Command: cmd, Schema: o.schema}
	if err == nil {
		encode(rec, out)
	} else {
		var permanent *permanentError
		var coded *Error
		if !errors.As(err, &permanent) && !errors.As(err, &coded) && failures+1 < o.maxAttempts {
			c.must(c.exec.RetryLater(c.ctx, cmd, err, o.delay(failures+1)))
			c.stop(Outcome{Kind: Suspended})
		}
		rec.Err = toRecorded(err, CodeFailed)
	}
	c.commit(*rec)
	return decode[Out](c, rec, o.schema)
}

// call runs external work with a deadline and turns panics into errors.
func call[Out any](ctx context.Context, timeout time.Duration, fn func(context.Context) (Out, error)) (out Out, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return fn(ctx)
}
