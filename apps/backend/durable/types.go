package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Kind identifies what a command does.
type Kind string

const (
	KindStep    Kind = "step"
	KindEffect  Kind = "effect"
	KindWait    Kind = "wait"
	KindSleep   Kind = "sleep"
	KindNow     Kind = "now"
	KindID      Kind = "id"
	KindVersion Kind = "version"
	KindCancel  Kind = "cancel"
)

// MaxPayloadBytes is the largest result a single command may record.
const MaxPayloadBytes = 5 << 20

// Command identifies one durable call within a run.
type Command struct {
	No        int    `json:"no"`
	Kind      Kind   `json:"kind"`
	Name      string `json:"name"`
	InputHash string `json:"input_hash"`
}

func (c Command) String() string {
	return fmt.Sprintf("#%d %s %q (input %.8s)", c.No, c.Kind, c.Name, c.InputHash)
}

// Recorded is a finished command. It is what replay returns instead of doing the work again.
type Recorded struct {
	Command

	Schema int             `json:"schema,omitempty"`
	Output json.RawMessage `json:"output,omitempty"`
	Err    *Error          `json:"err,omitempty"`
}

// State is everything needed to resume a run.
type State struct {
	Input   json.RawMessage
	History []Recorded
	// Open is a command that was started but has no result yet, such as a side effect whose outcome is unknown.
	Open *Command
}

// Info describes the run a workflow or step belongs to.
type Info struct {
	TenantID     string
	WorkflowID   string
	WorkflowName string
	RunID        string
	CodeVersion  int
	Sandbox      bool
}

// EffectState is the stored progress of a side effect.
type EffectState struct {
	Key       string
	Attempts  int
	CreatedAt time.Time
	// NotExecuted is set when a person confirmed that the provider never performed the effect.
	NotExecuted bool
}

// ErrCancelRequested is returned by Executor.RegisterWait when the run was cancelled before the wait was stored.
var ErrCancelRequested = errors.New("cancel requested")

// Executor stores progress. Every method that writes must fail if the caller no longer owns the run.
type Executor interface {
	Info() Info
	Now() time.Time
	NewID() string
	CancelRequested() bool

	// Commit records a finished command.
	Commit(ctx context.Context, rec Recorded) error
	// FailedAttempts returns how often the command has already failed.
	FailedAttempts(no int) int
	// RetryLater records a failed attempt and releases the run until the delay has passed.
	RetryLater(ctx context.Context, cmd Command, cause error, delay time.Duration) error

	// RegisterWait stores a wait and releases the run. If a matching signal was already stored it returns the
	// finished command instead, and the run stays owned. An empty signal name means a plain timer.
	RegisterWait(ctx context.Context, cmd Command, signal string, fireAt time.Time) (*Recorded, error)

	// Effect returns the stored progress of a side effect, or nil if it was never started.
	Effect(no int) *EffectState
	// BeginEffect records the intent before the external call. It returns the attempt of an earlier run that used the same
	// key, if there is one that may have succeeded.
	BeginEffect(ctx context.Context, cmd Command, key string) (earlier *EffectState, err error)
	// EffectUnknown records an unclear outcome and releases the run until the delay has passed.
	EffectUnknown(ctx context.Context, cmd Command, cause error, delay time.Duration) error
	// EscalateEffect stops the run until a person resolves the effect.
	EscalateEffect(ctx context.Context, cmd Command, reason string) error

	Budget
}

// Budget limits model usage for a run. Usage is reserved before a call so that a crash cannot hide it.
type Budget interface {
	Reserve(ctx context.Context, cmd Command, tokens, costMicros int64) error
	Settle(ctx context.Context, cmd Command, reservedTokens, reservedCost, usedTokens, usedCost int64) error
}
