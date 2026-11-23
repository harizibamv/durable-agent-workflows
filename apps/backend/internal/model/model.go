// Package model holds the types shared by the repository, service and handler layers.
package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Run statuses.
const (
	StatusRunnable  = "runnable"
	StatusRunning   = "running"
	StatusWaiting   = "waiting"
	StatusEscalated = "escalated"
	StatusBlocked   = "blocked"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

// Closed reports whether a status is final.
func Closed(status string) bool {
	return status == StatusCompleted || status == StatusFailed || status == StatusCancelled
}

// Effect modes of a run.
const (
	EffectsLive    = "live"
	EffectsSandbox = "sandbox"
)

// Journal event types.
const (
	EventStarted         = "WorkflowStarted"
	EventForked          = "WorkflowForked"
	EventLeaseGranted    = "LeaseGranted"
	EventLeaseExpired    = "LeaseExpired"
	EventCommandDone     = "CommandCompleted"
	EventAttemptFailed   = "AttemptFailed"
	EventLLMReserved     = "LLMBudgetReserved"
	EventWaitRegistered  = "WaitRegistered"
	EventSignalReceived  = "SignalReceived"
	EventSignalIgnored   = "SignalIgnored"
	EventTimerIgnored    = "TimerIgnored"
	EventEffectIntent    = "EffectIntent"
	EventEffectUnknown   = "EffectUnknown"
	EventEffectEscalated = "EffectEscalated"
	EventEffectResolved  = "EffectResolved"
	EventCancelRequested = "CancelRequested"
	EventCompleted       = "WorkflowCompleted"
	EventFailed          = "WorkflowFailed"
	EventCancelled       = "WorkflowCancelled"
)

// Effect states.
const (
	EffectPending     = "pending"
	EffectUnknown     = "unknown"
	EffectSucceeded   = "succeeded"
	EffectRejected    = "rejected"
	EffectEscalated   = "escalated"
	EffectNotExecuted = "not_executed"
)

// Outbox event types.
const (
	OutboxSignalRequested = "signal.requested.v1"
	OutboxRunCompleted    = "run.completed.v1"
	OutboxRunFailed       = "run.failed.v1"
	OutboxRunCancelled    = "run.cancelled.v1"
	OutboxRunEscalated    = "run.escalated.v1"
)

// Run is the public view of a run.
type Run struct {
	ID                uuid.UUID       `json:"id"`
	WorkflowID        string          `json:"workflow_id"`
	WorkflowName      string          `json:"workflow_name"`
	CodeVersion       int             `json:"code_version"`
	Status            string          `json:"status"`
	EffectMode        string          `json:"effect_mode"`
	ParentRunID       *uuid.UUID      `json:"parent_run_id,omitempty"`
	ForkedFromCommand *int            `json:"forked_from_command,omitempty"`
	CancelRequested   bool            `json:"cancel_requested"`
	FencingToken      int64           `json:"fencing_token"`
	Output            json.RawMessage `json:"output,omitempty"`
	Error             json.RawMessage `json:"error,omitempty"`
	LLMTokensUsed     int64           `json:"llm_tokens_used"`
	LLMCostMicros     int64           `json:"llm_cost_micros"`
	CreatedBy         string          `json:"created_by"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
	ClosedAt          *time.Time      `json:"closed_at,omitempty"`
}

// Event is one journal row.
type Event struct {
	Seq        int64           `json:"seq"`
	Type       string          `json:"type"`
	Completes  bool            `json:"completes,omitempty"`
	CommandNo  *int            `json:"command_no,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	Name       string          `json:"name,omitempty"`
	InputHash  string          `json:"input_hash,omitempty"`
	Schema     int             `json:"schema,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	PayloadRef string          `json:"payload_ref,omitempty"`
	Error      json.RawMessage `json:"error,omitempty"`
	Token      *int64          `json:"token,omitempty"`
	Actor      string          `json:"actor,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
}

// Page is one page of a keyset-paginated list.
type Page[T any] struct {
	Data       []T    `json:"data"`
	NextCursor string `json:"next_cursor,omitempty"`
}
