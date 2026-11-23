package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sort"
	"sync"
)

// Upcaster converts a recorded result from one schema version to the next.
type Upcaster func(json.RawMessage) (json.RawMessage, error)

// Definition is one version of a workflow.
type Definition struct {
	Name    string
	Version int

	run       func(*Context, json.RawMessage) (any, error)
	validate  func(json.RawMessage) error
	upcasters map[upcastKey]Upcaster
}

type upcastKey struct {
	command string
	from    int
}

// Define creates a workflow definition.
func Define[In, Out any](name string, version int, fn func(*Context, In) (Out, error)) *Definition {
	return &Definition{
		Name:      name,
		Version:   version,
		upcasters: map[upcastKey]Upcaster{},
		validate: func(raw json.RawMessage) error {
			var in In
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&in); err != nil {
				return err
			}
			if v, ok := any(in).(interface{ Validate() error }); ok {
				return v.Validate()
			}
			return nil
		},
		run: func(c *Context, raw json.RawMessage) (any, error) {
			var in In
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("decode workflow input: %w", err)
			}
			return fn(c, in)
		},
	}
}

// ValidateInput checks input before a run is created. Unknown fields are errors.
func (d *Definition) ValidateInput(raw json.RawMessage) error { return d.validate(raw) }

// Upcast registers a converter for results of the named command, from schema version `from` to `from+1`.
func (d *Definition) Upcast(command string, from int, u Upcaster) *Definition {
	d.upcasters[upcastKey{command, from}] = u
	return d
}

// Registry holds the workflow versions that a process can run.
type Registry struct {
	defs map[string]map[int]*Definition
}

// NewRegistry creates a registry. It panics on duplicates, which are programming errors.
func NewRegistry(defs ...*Definition) *Registry {
	r := &Registry{defs: map[string]map[int]*Definition{}}
	for _, d := range defs {
		if r.defs[d.Name] == nil {
			r.defs[d.Name] = map[int]*Definition{}
		}
		if _, dup := r.defs[d.Name][d.Version]; dup {
			panic(fmt.Sprintf("workflow %s v%d registered twice", d.Name, d.Version))
		}
		r.defs[d.Name][d.Version] = d
	}
	return r
}

// Get returns a definition.
func (r *Registry) Get(name string, version int) (*Definition, bool) {
	d, ok := r.defs[name][version]
	return d, ok
}

// All returns every definition ordered by name and version.
func (r *Registry) All() []*Definition {
	var out []*Definition
	for _, versions := range r.defs {
		for _, d := range versions {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// OutcomeKind says how an activation ended.
type OutcomeKind int

const (
	// Abandoned means that storage failed or ownership was lost. Another worker will continue.
	Abandoned OutcomeKind = iota
	// Suspended means that the run was released and will be woken later.
	Suspended
	Completed
	Failed
	Cancelled
	// Blocked means that the code does not match the history, or that it panicked.
	Blocked
)

func (k OutcomeKind) String() string {
	return [...]string{"abandoned", "suspended", "completed", "failed", "cancelled", "blocked"}[k]
}

// Outcome is the result of one activation.
type Outcome struct {
	Kind   OutcomeKind
	Output json.RawMessage
	Err    error
	// Replayed is the number of commands answered from history.
	Replayed int
}

// Run executes the workflow against its recorded state until it finishes or suspends. The workflow function runs in its
// own goroutine, which has ended by the time Run returns.
func (d *Definition) Run(ctx context.Context, st State, exec Executor) Outcome {
	c := &Context{ctx: ctx, def: d, exec: exec, state: st, names: map[string]int{}}
	var wg sync.WaitGroup
	wg.Go(func() {
		defer func() {
			if p := recover(); p != nil {
				buf := make([]byte, 4096)
				buf = buf[:runtime.Stack(buf, false)]
				c.outcome = Outcome{Kind: Blocked, Err: fmt.Errorf("workflow panicked: %v\n%s", p, buf)}
			}
		}()
		c.outcome = c.execute()
	})
	wg.Wait()
	c.outcome.Replayed = c.replayed
	return c.outcome
}

func (c *Context) execute() Outcome {
	out, err := c.def.run(c, c.state.Input)
	if err != nil {
		c.compensate()
	}
	if c.pos < len(c.state.History) {
		c.mismatch(c.state.History[c.pos].Command.String(), "end of workflow")
	}
	if c.state.Open != nil && c.state.Open.No > c.pos {
		c.mismatch(c.state.Open.String(), "end of workflow")
	}
	if err != nil {
		if c.cancelled {
			return Outcome{Kind: Cancelled, Err: err}
		}
		return Outcome{Kind: Failed, Err: toRecorded(err, CodeFailed)}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return Outcome{Kind: Failed, Err: &Error{Code: CodeFailed, Message: "encode workflow output: " + err.Error()}}
	}
	return Outcome{Kind: Completed, Output: raw}
}
