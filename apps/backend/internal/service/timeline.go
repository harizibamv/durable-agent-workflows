package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/model"
)

const maxTimeline = 2000

// Timeline renders a run's history as text. It shows names, states and codes, but no payloads.
func (s *WorkflowService) Timeline(ctx context.Context, id auth.Identity, runID uuid.UUID) (string, error) {
	run, _, err := s.Get(ctx, id, runID)
	if err != nil {
		return "", err
	}
	page, err := s.History(ctx, id, runID, 0, maxTimeline)
	if err != nil {
		return "", err
	}
	return render(run, page.Data, page.NextCursor != ""), nil
}

func render(run model.Run, events []model.Event, truncated bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s  workflow %s v%d  run %s\nstatus %s  effects %s  fencing token %d\n", run.WorkflowID, run.WorkflowName,
		run.CodeVersion, run.ID, run.Status, run.EffectMode, run.FencingToken)
	if run.ParentRunID != nil && run.ForkedFromCommand != nil {
		fmt.Fprintf(&b, "forked from run %s after command %d\n", run.ParentRunID, *run.ForkedFromCommand)
	}
	b.WriteString("\n")
	var prev time.Time
	for _, e := range events {
		if gap := e.CreatedAt.Sub(prev); !prev.IsZero() && gap >= time.Minute {
			fmt.Fprintf(&b, "     ... %s pass ...\n", gap.Round(time.Second))
		}
		prev = e.CreatedAt
		fmt.Fprintf(&b, "%4d  %s  %-18s", e.Seq, e.CreatedAt.UTC().Format("2006-01-02 15:04:05.000"), e.Type)
		if e.CommandNo != nil {
			fmt.Fprintf(&b, "  #%d", *e.CommandNo)
		}
		for _, part := range []string{e.Kind, e.Name} {
			if part != "" {
				b.WriteString(" " + part)
			}
		}
		if e.Token != nil {
			fmt.Fprintf(&b, "  token=%d", *e.Token)
		}
		if e.Actor != "" {
			b.WriteString("  by " + e.Actor)
		}
		if len(e.Error) > 0 {
			b.WriteString("  error=" + string(e.Error))
		}
		b.WriteString("\n")
	}
	if truncated {
		fmt.Fprintf(&b, "... only the first %d events are shown\n", maxTimeline)
	}
	return b.String()
}
