// Package external talks to the systems around the engine. Each one is an interface to the workflow and has a local fake.
package external

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/lib/failpoint"
)

const maxResponse = 1 << 20

// KeyHeader carries the idempotency key.
const KeyHeader = "Idempotency-Key"

// StatusError is an unexpected HTTP answer.
type StatusError struct {
	System string
	Status int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s answered %d: %.200s", e.System, e.Status, e.Body)
}

// Client calls the external systems over HTTP.
type Client struct {
	http *http.Client
	cfg  config.Services
}

func NewClient(cfg config.Services) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone() //nolint:forcetypeassert // fixed by the standard library
	transport.MaxIdleConnsPerHost = 64
	transport.MaxConnsPerHost = 256
	return &Client{http: &http.Client{Transport: transport, Timeout: cfg.Timeout}, cfg: cfg}
}

func (c *Client) call(ctx context.Context, system, method, url, key string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set(KeyHeader, key)
	}
	failpoint.Hit("before-call:" + system)
	defer failpoint.Hit("after-call:" + system)
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxResponse))
	if err != nil {
		return err
	}
	if res.StatusCode >= http.StatusMultipleChoices {
		return &StatusError{System: system, Status: res.StatusCode, Body: string(raw)}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s sent an unreadable answer: %w", system, err)
	}
	return nil
}

// classify decides whether an answer is definite. Everything else, including timeouts and 5xx, leaves the outcome unknown.
func classify(err error) error {
	var status *StatusError
	if !errors.As(err, &status) {
		return err
	}
	switch status.Status {
	case http.StatusConflict:
		return durable.NeedsPerson(err) // the key was used before with different data
	case http.StatusBadRequest, http.StatusForbidden, http.StatusUnprocessableEntity:
		return durable.Rejected(err)
	}
	return err
}

// DocumentRequest asks for an invoice to be parsed.
type DocumentRequest struct {
	InvoiceText string `json:"invoice_text"`
}

// InvoiceLine is one line of an invoice.
type InvoiceLine struct {
	Description string `json:"description"`
	AmountPaise int64  `json:"amount_paise"`
}

// ParsedInvoice is the structured content of an invoice.
type ParsedInvoice struct {
	TotalPaise int64         `json:"total_paise"`
	Lines      []InvoiceLine `json:"lines"`
}

// ParseInvoice extracts structured data from an invoice.
func (c *Client) ParseInvoice(ctx context.Context, in DocumentRequest) (ParsedInvoice, error) {
	var out ParsedInvoice
	err := c.call(ctx, "ocr", http.MethodPost, c.cfg.OCRURL+"/ocr/parse", "", in, &out)
	var status *StatusError
	if errors.As(err, &status) && status.Status == http.StatusUnprocessableEntity {
		return out, durable.Permanent(err)
	}
	return out, err
}

// PayoutRequest moves money to a restaurant. BeneficiaryRef points to bank details held by the payments team.
type PayoutRequest struct {
	BeneficiaryRef string `json:"beneficiary_ref"`
	AmountPaise    int64  `json:"amount_paise"`
	Reference      string `json:"reference"`
}

// Receipt confirms a payout or reversal.
type Receipt struct {
	TxnRef      string `json:"txn_ref"`
	AmountPaise int64  `json:"amount_paise"`
}

// ReversalRequest returns the money of an earlier payout.
type ReversalRequest struct {
	TxnRef      string `json:"txn_ref"`
	AmountPaise int64  `json:"amount_paise"`
	Reason      string `json:"reason"`
}

// AccountingEntry records a payout in the accounting system.
type AccountingEntry struct {
	SettlementID string `json:"settlement_id"`
	TxnRef       string `json:"txn_ref"`
	AmountPaise  int64  `json:"amount_paise"`
}

// AccountingReceipt confirms an entry.
type AccountingReceipt struct {
	EntryID string `json:"entry_id"`
}

// effect adapts one keyed HTTP resource to the side-effect protocol.
type effect[In, Out any] struct {
	client   *Client
	system   string
	url      string
	caps     durable.Capabilities
	simulate func(key string, in In) Out
}

func (e *effect[In, Out]) Capabilities() durable.Capabilities { return e.caps }

func (e *effect[In, Out]) Execute(ctx context.Context, key string, in In) (Out, error) {
	var out Out
	err := e.client.call(ctx, e.system, http.MethodPost, e.url, key, in, &out)
	return out, classify(err)
}

func (e *effect[In, Out]) Lookup(ctx context.Context, key string) (Out, durable.LookupStatus, error) {
	var out Out
	err := e.client.call(ctx, e.system+"-lookup", http.MethodGet, e.url+"/"+url.PathEscape(key), "", nil, &out)
	var status *StatusError
	if errors.As(err, &status) && status.Status == http.StatusNotFound {
		return out, durable.LookupNotFound, nil
	}
	return out, durable.LookupSucceeded, err
}

func (e *effect[In, Out]) Simulate(_ context.Context, key string, in In) (Out, error) {
	return e.simulate(key, in), nil
}

// BankCapabilities is what the fake bank documents: keys kept for 24 hours, plus lookup.
var BankCapabilities = durable.Capabilities{IdempotencyKeys: true, Lookup: true, KeyRetention: 24 * time.Hour} //nolint:gochecknoglobals // constant data

// Payouts returns the payout effect for a bank with the given guarantees.
func (c *Client) Payouts(caps durable.Capabilities) durable.Effect[PayoutRequest, Receipt] {
	return &effect[PayoutRequest, Receipt]{
		client: c, system: "bank", url: c.cfg.BankURL + "/bank/payouts", caps: caps,
		simulate: func(key string, in PayoutRequest) Receipt {
			return Receipt{TxnRef: "simulated:" + key, AmountPaise: in.AmountPaise}
		},
	}
}

// Reversals returns the effect that undoes a payout.
func (c *Client) Reversals(caps durable.Capabilities) durable.Effect[ReversalRequest, Receipt] {
	return &effect[ReversalRequest, Receipt]{
		client: c, system: "bank-reversal", url: c.cfg.BankURL + "/bank/reversals", caps: caps,
		simulate: func(key string, in ReversalRequest) Receipt {
			return Receipt{TxnRef: "simulated:" + key, AmountPaise: in.AmountPaise}
		},
	}
}

// Accounting returns the effect that records a payout.
func (c *Client) Accounting() durable.Effect[AccountingEntry, AccountingReceipt] {
	return &effect[AccountingEntry, AccountingReceipt]{
		client: c, system: "accounting", url: c.cfg.AccountingURL + "/accounting/entries",
		caps: durable.Capabilities{IdempotencyKeys: true, Lookup: true},
		simulate: func(key string, _ AccountingEntry) AccountingReceipt {
			return AccountingReceipt{EntryID: "simulated:" + key}
		},
	}
}

// Notify delivers an event to people. The receiver deduplicates on the key.
func (c *Client) Notify(ctx context.Context, eventID string, event any) error {
	return c.call(ctx, "notify", http.MethodPost, c.cfg.NotifyURL+"/notifications", eventID, event, nil)
}
