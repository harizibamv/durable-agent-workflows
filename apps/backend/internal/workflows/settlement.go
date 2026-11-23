// Package workflows holds the workflow definitions, by version.
package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/lib/external"
)

const (
	// SettlementPayout is the workflow name. The workflow ID is the settlement ID.
	SettlementPayout = "settlement_payout"
	// SignalApproval carries the finance decision.
	SignalApproval = "finance.approved"

	OutcomePaid     = "paid"
	OutcomeRejected = "rejected"
	OutcomeTimedOut = "approval_timed_out"

	maxAmountPaise  = 100_000_000_00 // ten crore rupees
	maxInvoiceBytes = 512 << 10
	maxRef          = 128
)

// SettlementInput describes one weekly settlement. All money is in paise.
type SettlementInput struct {
	RestaurantID   string `json:"restaurant_id"`
	AmountPaise    int64  `json:"amount_paise"`
	BeneficiaryRef string `json:"beneficiary_ref"`
	PeriodStart    string `json:"period_start"`
	InvoiceText    string `json:"invoice_text"`
}

// Validate checks the input before a run is created.
func (in SettlementInput) Validate() error {
	switch {
	case in.RestaurantID == "" || len(in.RestaurantID) > maxRef:
		return errors.New("restaurant_id is required and must be at most 128 characters")
	case in.AmountPaise <= 0 || in.AmountPaise > maxAmountPaise:
		return errors.New("amount_paise is out of range")
	case in.BeneficiaryRef == "" || len(in.BeneficiaryRef) > maxRef:
		return errors.New("beneficiary_ref is required and must be at most 128 characters")
	case in.InvoiceText == "" || len(in.InvoiceText) > maxInvoiceBytes:
		return errors.New("invoice_text is required and must be at most 512 KB")
	}
	if _, err := time.Parse(time.DateOnly, in.PeriodStart); err != nil {
		return errors.New("period_start must be a date such as 2026-12-21")
	}
	return nil
}

// Approval is the payload of the approval signal.
type Approval struct {
	Approved bool   `json:"approved"`
	Comment  string `json:"comment,omitempty"`
}

// ValidateApproval requires an explicit decision.
func ValidateApproval(raw json.RawMessage) error {
	var a struct {
		Approved *bool  `json:"approved"`
		Comment  string `json:"comment"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil || a.Approved == nil {
		return errors.New("must be an object with approved set to true or false, and an optional comment")
	}
	return nil
}

// SettlementResult is the output of the workflow.
type SettlementResult struct {
	Outcome    string `json:"outcome"`
	TxnRef     string `json:"txn_ref,omitempty"`
	EntryID    string `json:"entry_id,omitempty"`
	ApprovedBy string `json:"approved_by,omitempty"`
	RiskTier   string `json:"risk_tier,omitempty"`
}

// Activities is the outside work that the workflow uses.
type Activities struct {
	ParseInvoice    func(context.Context, external.DocumentRequest) (external.ParsedInvoice, error)
	Audit           func(context.Context, auditInput) (AuditReport, error)
	Payouts         durable.Effect[external.PayoutRequest, external.Receipt]
	Reversals       durable.Effect[external.ReversalRequest, external.Receipt]
	Accounting      durable.Effect[external.AccountingEntry, external.AccountingReceipt]
	ApprovalTimeout time.Duration
	LLMTimeout      time.Duration
	Backoff         time.Duration
}

// Definitions returns every version that is still supported.
func (a *Activities) Definitions() []*durable.Definition {
	return []*durable.Definition{
		durable.Define(SettlementPayout, 1, a.settlementV1),
		// Version 2 screens the restaurant first and adds a risk tier to the audit result.
		durable.Define(SettlementPayout, 2, a.settlementV2).Upcast("audit_invoice", 1, addRiskTier),
	}
}

func addRiskTier(old json.RawMessage) (json.RawMessage, error) {
	var r AuditReport
	if err := json.Unmarshal(old, &r); err != nil {
		return nil, err
	}
	r.RiskTier = "unknown"
	return json.Marshal(r)
}

func (a *Activities) settlementV1(ctx *durable.Context, in SettlementInput) (SettlementResult, error) {
	invoice, err := a.parse(ctx, in)
	if err != nil {
		return SettlementResult{}, err
	}
	_, err = durable.Step(ctx, "audit_invoice", a.Audit, auditInput{in.RestaurantID, in.AmountPaise, invoice},
		durable.WithTimeout(a.LLMTimeout), durable.WithMaxAttempts(3), durable.WithBackoff(a.Backoff))
	if err != nil {
		return SettlementResult{}, err
	}
	return a.approveAndPay(ctx, in)
}

func (a *Activities) settlementV2(ctx *durable.Context, in SettlementInput) (SettlementResult, error) {
	if _, err := durable.Step(ctx, "screen_restaurant", screen, in.RestaurantID); err != nil {
		return SettlementResult{}, err
	}
	invoice, err := a.parse(ctx, in)
	if err != nil {
		return SettlementResult{}, err
	}
	audit := func(ctx context.Context, in auditInput) (AuditReport, error) {
		r, err := a.Audit(ctx, in)
		r.RiskTier = riskTier(r.AnomalyScore)
		return r, err
	}
	report, err := durable.Step(ctx, "audit_invoice", audit, auditInput{in.RestaurantID, in.AmountPaise, invoice},
		durable.WithTimeout(a.LLMTimeout), durable.WithMaxAttempts(3), durable.WithBackoff(a.Backoff), durable.WithSchema(2))
	if err != nil {
		return SettlementResult{}, err
	}
	res, err := a.approveAndPay(ctx, in)
	res.RiskTier = report.RiskTier
	return res, err
}

func riskTier(score float64) string {
	const high, medium = 0.7, 0.3
	switch {
	case score >= high:
		return "high"
	case score >= medium:
		return "medium"
	}
	return "low"
}

// screen stands in for a check against a list of suspended restaurants.
func screen(_ context.Context, restaurantID string) (bool, error) {
	if restaurantID == "rest_suspended" {
		return false, &durable.Error{Code: "restaurant_suspended", Message: "the restaurant is suspended"}
	}
	return true, nil
}

func (a *Activities) parse(ctx *durable.Context, in SettlementInput) (external.ParsedInvoice, error) {
	invoice, err := durable.Step(ctx, "parse_invoice", a.ParseInvoice, external.DocumentRequest{InvoiceText: in.InvoiceText},
		durable.WithBackoff(a.Backoff))
	if err != nil {
		return invoice, err
	}
	if invoice.TotalPaise != in.AmountPaise {
		return invoice, &durable.Error{
			Code:    "amount_mismatch",
			Message: fmt.Sprintf("the invoice total is %d paise but the settlement is %d paise", invoice.TotalPaise, in.AmountPaise),
		}
	}
	return invoice, nil
}

func (a *Activities) approveAndPay(ctx *durable.Context, in SettlementInput) (SettlementResult, error) {
	approval, err := durable.WaitSignal[Approval](ctx, SignalApproval, a.ApprovalTimeout)
	if err != nil {
		return SettlementResult{}, err
	}
	if approval.TimedOut {
		return SettlementResult{Outcome: OutcomeTimedOut}, nil
	}
	if !approval.Payload.Approved {
		return SettlementResult{Outcome: OutcomeRejected, ApprovedBy: approval.Sender}, nil
	}

	settlementID := ctx.Info().WorkflowID
	receipt, err := durable.SideEffect(ctx, "send_payout", a.Payouts, external.PayoutRequest{
		BeneficiaryRef: in.BeneficiaryRef, AmountPaise: in.AmountPaise, Reference: settlementID,
	}, durable.WithBackoff(a.Backoff))
	if err != nil {
		return SettlementResult{}, err
	}
	durable.OnFailure(ctx, "reverse_payout", a.Reversals, external.ReversalRequest{
		TxnRef: receipt.TxnRef, AmountPaise: receipt.AmountPaise, Reason: "settlement " + settlementID + " failed after payout",
	}, durable.WithBackoff(a.Backoff))

	entry, err := durable.SideEffect(ctx, "notify_accounting", a.Accounting, external.AccountingEntry{
		SettlementID: settlementID, TxnRef: receipt.TxnRef, AmountPaise: receipt.AmountPaise,
	}, durable.WithBackoff(a.Backoff))
	if err != nil {
		return SettlementResult{}, err
	}
	return SettlementResult{
		Outcome: OutcomePaid, TxnRef: receipt.TxnRef, EntryID: entry.EntryID, ApprovedBy: approval.Sender,
	}, nil
}
