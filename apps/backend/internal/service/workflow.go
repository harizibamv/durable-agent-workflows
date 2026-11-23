// Package service holds the business rules.
package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/engine"
	"durable-agent-workflows/apps/backend/internal/errs"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
)

const (
	openCountTTL     = 10 * time.Second
	maxSignalPayload = 8 << 10
	maxTenantsCached = 10_000
)

// SignalRule says who may send a signal.
type SignalRule struct {
	Role string
	// SeparateFromStarter forbids the person who started the workflow from sending the signal.
	SeparateFromStarter bool
	// Validate checks the payload, so that a malformed signal is refused instead of failing the workflow.
	Validate func(json.RawMessage) error
}

// WorkflowService starts, inspects and controls workflows.
type WorkflowService struct {
	engine.Deps
	cfg      *config.Config
	registry *durable.Registry
	rules    map[string]SignalRule

	mu   sync.Mutex
	open map[string]openCount
}

type openCount struct {
	n  int
	at time.Time
}

func NewWorkflowService(d engine.Deps, cfg *config.Config, registry *durable.Registry, rules map[string]SignalRule) *WorkflowService {
	return &WorkflowService{Deps: d, cfg: cfg, registry: registry, rules: rules, open: map[string]openCount{}}
}

// StartInput is a request to start a workflow.
type StartInput struct {
	Workflow   string
	WorkflowID string
	Input      json.RawMessage
}

// Start creates a workflow. Repeating the same request returns the existing run.
func (s *WorkflowService) Start(ctx context.Context, id auth.Identity, in StartInput) (run model.Run, created bool, err error) {
	if err := require(id, auth.RoleOperator); err != nil {
		return run, false, err
	}
	var def *durable.Definition
	for _, d := range s.registry.All() {
		if d.Name == in.Workflow {
			def = d
		}
	}
	if def == nil {
		return run, false, errs.NewNotFoundError("Unknown workflow", true, new("WORKFLOW_UNKNOWN"))
	}
	if err := def.ValidateInput(in.Input); err != nil {
		return run, false, errs.NewBadRequestError("The workflow input is invalid", true, new("INVALID_INPUT"),
			[]errs.FieldError{{Field: "input", Error: err.Error()}}, nil)
	}
	if err := s.checkOpenRuns(ctx, id.Tenant); err != nil {
		return run, false, err
	}

	runID := s.IDs()
	canonical, err := canonicalJSON(in.Input)
	if err != nil {
		return run, false, err
	}
	payload, err := s.Codec.Put(ctx, id.Tenant, runID.String(), canonical)
	if err != nil {
		return run, false, err
	}
	sum := sha256.Sum256(canonical)
	run, created, err = s.Repo.Start(ctx, repository.StartParams{
		Tenant: id.Tenant, User: id.User, WorkflowID: in.WorkflowID, WorkflowName: in.Workflow, Queue: s.cfg.Worker.Queue,
		Input: payload, InputHash: hex.EncodeToString(sum[:]), RunID: runID, Now: s.Clock.Now(),
		TokenCap: s.cfg.LLM.RunTokenCap, CostCapMicros: s.cfg.LLM.RunCostMicros,
	})
	return run, created, translate(err)
}

// canonicalJSON makes equal inputs equal regardless of spacing and key order.
func canonicalJSON(raw json.RawMessage) (json.RawMessage, error) {
	var v map[string]json.RawMessage
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func (s *WorkflowService) checkOpenRuns(ctx context.Context, tenant string) error {
	now := s.Clock.Now()
	s.mu.Lock()
	c, ok := s.open[tenant]
	s.mu.Unlock()
	if !ok || now.Sub(c.at) > openCountTTL {
		n, err := s.Repo.CountOpen(ctx, tenant)
		if err != nil {
			return err
		}
		c = openCount{n: n, at: now}
	}
	c.n++
	s.mu.Lock()
	if len(s.open) >= maxTenantsCached {
		clear(s.open)
	}
	s.open[tenant] = c
	s.mu.Unlock()
	if c.n > s.cfg.Server.MaxOpenRuns {
		return errs.NewTooManyRequestsError("This tenant has too many open runs")
	}
	return nil
}

// Get returns a run with its output.
func (s *WorkflowService) Get(ctx context.Context, id auth.Identity, runID uuid.UUID) (model.Run, []repository.EffectView, error) {
	if err := require(id, auth.RoleViewer); err != nil {
		return model.Run{}, nil, err
	}
	run, output, err := s.Repo.Get(ctx, id.Tenant, runID)
	if err != nil {
		return run, nil, translate(err)
	}
	if run.Output, err = s.Codec.Get(ctx, output); err != nil {
		return run, nil, err
	}
	effects, err := s.Repo.Effects(ctx, id.Tenant, runID)
	return run, effects, err
}

// List returns a page of runs, newest first.
func (s *WorkflowService) List(ctx context.Context, id auth.Identity, status, cursor string, limit int) (page model.Page[model.Run], err error) {
	if err := require(id, auth.RoleViewer); err != nil {
		return page, err
	}
	var before *uuid.UUID
	if cursor != "" {
		parsed, err := uuid.Parse(cursor)
		if err != nil {
			return page, errs.NewBadRequestError("The cursor is invalid", true, nil, nil, nil)
		}
		before = &parsed
	}
	runs, err := s.Repo.List(ctx, id.Tenant, status, before, limit+1)
	if err != nil {
		return page, err
	}
	if len(runs) > limit {
		runs = runs[:limit]
		page.NextCursor = runs[limit-1].ID.String()
	}
	page.Data = runs
	return page, nil
}

// History returns a page of journal events.
func (s *WorkflowService) History(ctx context.Context, id auth.Identity, runID uuid.UUID, after int64, limit int) (page model.Page[model.Event], err error) {
	if err := require(id, auth.RoleViewer); err != nil {
		return page, err
	}
	events, err := s.Repo.History(ctx, id.Tenant, runID, after, limit+1)
	if err != nil {
		return page, translate(err)
	}
	if len(events) > limit {
		events = events[:limit]
		page.NextCursor = fmt.Sprint(events[limit-1].Seq)
	}
	page.Data = events
	return page, nil
}

// Signal delivers a signal under the caller's identity.
func (s *WorkflowService) Signal(
	ctx context.Context, id auth.Identity, runID uuid.UUID, name, signalID string, payload json.RawMessage,
) (res repository.SignalResult, err error) {
	rule, ok := s.rules[name]
	if !ok {
		rule = SignalRule{Role: auth.RoleOperator}
	}
	if err := require(id, rule.Role); err != nil {
		return res, err
	}
	if len(payload) > maxSignalPayload {
		return res, errs.NewBadRequestError("The signal payload must be at most 8 KB", true, nil, nil, nil)
	}
	if rule.Validate != nil {
		if err := rule.Validate(payload); err != nil {
			return res, errs.NewBadRequestError("The signal payload is invalid", true, new("INVALID_PAYLOAD"),
				[]errs.FieldError{{Field: "payload", Error: err.Error()}}, nil)
		}
	}
	if rule.SeparateFromStarter {
		run, _, err := s.Repo.Get(ctx, id.Tenant, runID)
		if err != nil {
			return res, translate(err)
		}
		starter, err := s.Repo.Starter(ctx, id.Tenant, run.WorkflowID)
		if err != nil {
			return res, translate(err)
		}
		if id.User == starter || id.User == run.CreatedBy {
			return res, errs.NewForbiddenError("The person who started a workflow cannot send this signal", true)
		}
	}
	res, err = s.Repo.Signal(ctx, repository.SignalParams{
		Tenant: id.Tenant, Sender: id.User, Name: name, SignalID: signalID, RunID: runID, Payload: payload, Now: s.Clock.Now(),
	})
	return res, translate(err)
}

// Cancel asks a run to stop.
func (s *WorkflowService) Cancel(ctx context.Context, id auth.Identity, runID uuid.UUID) error {
	if err := require(id, auth.RoleOperator); err != nil {
		return err
	}
	return translate(s.Repo.Cancel(ctx, id.Tenant, id.User, runID, s.Clock.Now()))
}

// Unblock retries a blocked run.
func (s *WorkflowService) Unblock(ctx context.Context, id auth.Identity, runID uuid.UUID) error {
	if err := require(id, auth.RoleAdmin); err != nil {
		return err
	}
	return translate(s.Repo.Unblock(ctx, id.Tenant, runID, s.Clock.Now()))
}

// ForkInput is a request to fork a run.
type ForkInput struct {
	AfterCommand int
	CodeVersion  int
	LiveEffects  bool
}

// Fork creates a new run from the finished commands of another. Live side effects need the admin role.
func (s *WorkflowService) Fork(ctx context.Context, id auth.Identity, runID uuid.UUID, in ForkInput) (model.Run, error) {
	role := auth.RoleOperator
	if in.LiveEffects {
		role = auth.RoleAdmin
	}
	if err := require(id, role); err != nil {
		return model.Run{}, err
	}
	run, err := s.Repo.Fork(ctx, repository.ForkParams{
		Tenant: id.Tenant, User: id.User, ParentID: runID, NewID: s.IDs(), AfterCommand: in.AfterCommand,
		CodeVersion: in.CodeVersion, LiveEffects: in.LiveEffects, Now: s.Clock.Now(),
	})
	return run, translate(err)
}

// ResolveInput is a person's decision about an escalated effect.
type ResolveInput struct {
	CommandNo int
	Succeeded bool
	Receipt   json.RawMessage
	Reason    string
}

// ResolveEffect settles an escalated side effect.
func (s *WorkflowService) ResolveEffect(ctx context.Context, id auth.Identity, runID uuid.UUID, in ResolveInput) error {
	if err := require(id, auth.RoleAdmin); err != nil {
		return err
	}
	return translate(s.Repo.ResolveEffect(ctx, repository.ResolveParams{
		Tenant: id.Tenant, User: id.User, Reason: in.Reason, RunID: runID, CommandNo: in.CommandNo,
		Succeeded: in.Succeeded, Receipt: in.Receipt, Now: s.Clock.Now(),
	}))
}

func require(id auth.Identity, role string) error {
	if id.Tenant == "" || !id.Has(role) {
		return errs.NewForbiddenError("This action needs the role "+role, true)
	}
	return nil
}

func translate(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pgx.ErrNoRows):
		return errs.NewNotFoundError("Not found", true, nil)
	case errors.Is(err, repository.ErrInputMismatch):
		return errs.NewConflictError(err.Error(), "WORKFLOW_ID_REUSED")
	case errors.Is(err, repository.ErrState):
		return errs.NewConflictError(err.Error(), "INVALID_STATE")
	case errors.Is(err, repository.ErrNoActiveVersion):
		return errs.NewConflictError(err.Error(), "NO_SUCH_VERSION")
	case errors.Is(err, repository.ErrInvalidFork):
		return errs.NewBadRequestError(err.Error(), true, new("INVALID_FORK_POINT"), nil, nil)
	}
	return err
}
