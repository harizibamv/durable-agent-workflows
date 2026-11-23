package handler

import (
	"encoding/json"
	"net/http"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/errs"
	"durable-agent-workflows/apps/backend/internal/middleware"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	"durable-agent-workflows/apps/backend/internal/service"
	"durable-agent-workflows/apps/backend/internal/validation"
)

const defaultPage = 50

// Workflow serves the workflow API.
type Workflow struct {
	svc *service.WorkflowService
}

func NewWorkflow(svc *service.WorkflowService) *Workflow { return &Workflow{svc: svc} }

// RunPath holds the run ID from the URL. It cannot be set from the body. It is exported because Echo only binds exported
// fields.
type RunPath struct {
	RunID string `param:"id" json:"-" validate:"required,uuid"`
}

func (p RunPath) id() uuid.UUID { return uuid.MustParse(p.RunID) } // validated before use

type startRequest struct {
	Workflow   string          `json:"workflow" validate:"required,max=100"`
	WorkflowID string          `json:"workflow_id" validate:"required,max=128,printascii"`
	Input      json.RawMessage `json:"input" validate:"required"`
}

func (r *startRequest) Validate() error { return validation.Struct(r) }

type startResponse struct {
	Run     model.Run `json:"run"`
	Created bool      `json:"created"`
}

func (r startResponse) HTTPStatus() int {
	if r.Created {
		return http.StatusCreated
	}
	return http.StatusOK
}

func (h *Workflow) Start() echo.HandlerFunc {
	return Handle(http.StatusCreated, func(c *echo.Context, id auth.Identity, r *startRequest) (startResponse, error) {
		run, created, err := h.svc.Start(c.Request().Context(), id, service.StartInput{
			Workflow: r.Workflow, WorkflowID: r.WorkflowID, Input: r.Input,
		})
		return startResponse{Run: run, Created: created}, err
	})
}

type listRequest struct {
	Status string `query:"status" json:"-" validate:"omitempty,oneof=runnable running waiting escalated blocked completed failed cancelled"`
	Cursor string `query:"cursor" json:"-" validate:"omitempty,uuid"`
	Limit  int    `query:"limit" json:"-" validate:"min=0,max=100"`
}

func (r *listRequest) Validate() error { return validation.Struct(r) }

func (h *Workflow) List() echo.HandlerFunc {
	return Handle(http.StatusOK, func(c *echo.Context, id auth.Identity, r *listRequest) (model.Page[model.Run], error) {
		return h.svc.List(c.Request().Context(), id, r.Status, r.Cursor, pageSize(r.Limit))
	})
}

func pageSize(n int) int {
	if n == 0 {
		return defaultPage
	}
	return n
}

type getRequest struct{ RunPath }

func (r *getRequest) Validate() error { return validation.Struct(r) }

type runResponse struct {
	model.Run

	Effects []repository.EffectView `json:"effects"`
}

func (h *Workflow) Get() echo.HandlerFunc {
	return Handle(http.StatusOK, func(c *echo.Context, id auth.Identity, r *getRequest) (runResponse, error) {
		run, effects, err := h.svc.Get(c.Request().Context(), id, r.id())
		return runResponse{Run: run, Effects: effects}, err
	})
}

type historyRequest struct {
	RunPath

	Cursor int64 `query:"cursor" json:"-" validate:"min=0"`
	Limit  int   `query:"limit" json:"-" validate:"min=0,max=100"`
}

func (r *historyRequest) Validate() error { return validation.Struct(r) }

func (h *Workflow) History() echo.HandlerFunc {
	return Handle(http.StatusOK, func(c *echo.Context, id auth.Identity, r *historyRequest) (model.Page[model.Event], error) {
		return h.svc.History(c.Request().Context(), id, r.id(), r.Cursor, pageSize(r.Limit))
	})
}

// Timeline returns text, so it does not use the JSON wrapper.
func (h *Workflow) Timeline(c *echo.Context) error {
	id, ok := middleware.Identity(c)
	if !ok {
		return errs.NewUnauthorizedError("Unauthorized", false)
	}
	var req getRequest
	if err := validation.BindAndValidate(c, &req); err != nil {
		return err
	}
	text, err := h.svc.Timeline(c.Request().Context(), id, req.id())
	if err != nil {
		return err
	}
	return c.String(http.StatusOK, text)
}

type signalRequest struct {
	RunPath

	Name     string          `json:"name" validate:"required,max=100"`
	SignalID string          `json:"signal_id" validate:"required,max=128,printascii"`
	Payload  json.RawMessage `json:"payload"`
}

func (r *signalRequest) Validate() error { return validation.Struct(r) }

func (h *Workflow) Signal() echo.HandlerFunc {
	return Handle(http.StatusAccepted, func(c *echo.Context, id auth.Identity, r *signalRequest) (repository.SignalResult, error) {
		return h.svc.Signal(c.Request().Context(), id, r.id(), r.Name, r.SignalID, r.Payload)
	})
}

type accepted struct {
	Accepted bool `json:"accepted"`
}

type actionRequest struct{ RunPath }

func (r *actionRequest) Validate() error { return validation.Struct(r) }

func (h *Workflow) Cancel() echo.HandlerFunc {
	return Handle(http.StatusAccepted, func(c *echo.Context, id auth.Identity, r *actionRequest) (accepted, error) {
		return accepted{true}, h.svc.Cancel(c.Request().Context(), id, r.id())
	})
}

func (h *Workflow) Unblock() echo.HandlerFunc {
	return Handle(http.StatusAccepted, func(c *echo.Context, id auth.Identity, r *actionRequest) (accepted, error) {
		return accepted{true}, h.svc.Unblock(c.Request().Context(), id, r.id())
	})
}

type forkRequest struct {
	RunPath

	AfterCommand     int  `json:"after_command" validate:"min=0"`
	CodeVersion      int  `json:"code_version" validate:"min=0"`
	AllowSideEffects bool `json:"allow_side_effects"`
}

func (r *forkRequest) Validate() error { return validation.Struct(r) }

func (h *Workflow) Fork() echo.HandlerFunc {
	return Handle(http.StatusCreated, func(c *echo.Context, id auth.Identity, r *forkRequest) (model.Run, error) {
		return h.svc.Fork(c.Request().Context(), id, r.id(), service.ForkInput{
			AfterCommand: r.AfterCommand, CodeVersion: r.CodeVersion, LiveEffects: r.AllowSideEffects,
		})
	})
}

type resolveRequest struct {
	RunPath

	CommandNo int             `param:"command_no" json:"-" validate:"min=1"`
	Outcome   string          `json:"outcome" validate:"required,oneof=succeeded not_executed"`
	Receipt   json.RawMessage `json:"receipt" validate:"required_if=Outcome succeeded"`
	Reason    string          `json:"reason" validate:"required,max=500"`
}

func (r *resolveRequest) Validate() error { return validation.Struct(r) }

func (h *Workflow) Resolve() echo.HandlerFunc {
	return Handle(http.StatusAccepted, func(c *echo.Context, id auth.Identity, r *resolveRequest) (accepted, error) {
		return accepted{true}, h.svc.ResolveEffect(c.Request().Context(), id, r.id(), service.ResolveInput{
			CommandNo: r.CommandNo, Succeeded: r.Outcome == "succeeded", Receipt: r.Receipt, Reason: r.Reason,
		})
	})
}
