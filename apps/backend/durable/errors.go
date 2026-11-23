package durable

import (
	"errors"
	"fmt"
)

// Error codes recorded in history.
const (
	CodeFailed          = "failed"
	CodeRejected        = "rejected"
	CodeCancelled       = "cancelled"
	CodeBudgetExceeded  = "budget_exceeded"
	CodePayloadTooLarge = "payload_too_large"
)

// Error is a failure recorded in history. Replay returns an equal value.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// Is matches errors by code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error) //nolint:errorlint // compares the sentinel itself, not a chain
	return ok && t.Code == e.Code
}

// ErrCancelled is returned by durable calls after the run has been cancelled.
var ErrCancelled = &Error{Code: CodeCancelled, Message: "workflow was cancelled"}

// ErrBudgetExceeded is returned when a model call would exceed the run's token or cost limit.
var ErrBudgetExceeded = &Error{Code: CodeBudgetExceeded, Message: "model budget for this run is exhausted"}

type permanentError struct{ err error }

func (p *permanentError) Error() string { return p.err.Error() }
func (p *permanentError) Unwrap() error { return p.err }

// Permanent marks a step error that must not be retried.
func Permanent(err error) error { return &permanentError{err: err} }

type rejectedError struct{ err error }

func (r *rejectedError) Error() string { return r.err.Error() }
func (r *rejectedError) Unwrap() error { return r.err }

// Rejected marks a definite refusal by a side-effect provider: the effect did not happen and never will under this key.
// Any other error from Execute means that the outcome is unknown.
func Rejected(err error) error { return &rejectedError{err: err} }

type needsPersonError struct{ err error }

func (n *needsPersonError) Error() string { return n.err.Error() }
func (n *needsPersonError) Unwrap() error { return n.err }

// NeedsPerson marks a side-effect error that no retry can settle, such as a key that was already used for other data. The
// run is escalated.
func NeedsPerson(err error) error { return &needsPersonError{err: err} }

// NonDeterminismError means that the workflow code no longer matches the recorded history.
type NonDeterminismError struct {
	Position int
	Expected string
	Actual   string
}

func (e *NonDeterminismError) Error() string {
	return fmt.Sprintf("non-deterministic workflow at command %d: history has %s, code asked for %s; "+
		"restore the old code, pin the run to its version, or add a version gate", e.Position, e.Expected, e.Actual)
}

func toRecorded(err error, code string) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return &Error{Code: code, Message: truncate(err.Error(), 2000)}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
