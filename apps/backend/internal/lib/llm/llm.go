// Package llm is the only way to reach a language model. Model output is untrusted and must be validated by the caller.
package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"

	"durable-agent-workflows/apps/backend/internal/config"
)

// Request asks for one JSON answer.
type Request struct {
	System    string
	Prompt    string
	Schema    map[string]any
	MaxTokens int64
}

// WorstCaseInputTokens is an upper bound for the input size. A token covers at least one byte of text; the margin covers the
// instructions that the provider adds for the output schema.
func (r Request) WorstCaseInputTokens() int64 {
	schema, _ := json.Marshal(r.Schema)
	const margin = 1000
	return int64(len(r.System)+len(r.Prompt)+len(schema)) + margin
}

// Response is a finished answer.
type Response struct {
	JSON         json.RawMessage
	InputTokens  int64
	OutputTokens int64
}

// Provider is a language model.
type Provider interface {
	Complete(ctx context.Context, req Request) (Response, error)
}

// ErrNotBilled marks failures that used no tokens.
var ErrNotBilled = errors.New("the request was refused before the model ran")

// New creates the configured provider. The real one also needs ANTHROPIC_API_KEY.
func New(cfg config.LLM) (Provider, error) {
	if cfg.Provider == "fake" {
		return &Fake{Delay: cfg.FakeDelay}, nil
	}
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		return nil, errors.New("the anthropic provider needs ANTHROPIC_API_KEY")
	}
	// The engine does retries, so that every attempt is counted against the budget.
	client := anthropic.NewClient(option.WithAPIKey(key), option.WithMaxRetries(0), option.WithRequestTimeout(cfg.Timeout))
	return &claude{client: client, model: cfg.Model}, nil
}

type claude struct {
	client anthropic.Client
	model  string
}

func (c *claude) Complete(ctx context.Context, req Request) (Response, error) {
	msg, err := c.client.Messages.New(ctx, anthropic.MessageNewParams{
		Model:     c.model,
		MaxTokens: req.MaxTokens,
		System:    []anthropic.TextBlockParam{{Text: req.System}},
		Messages:  []anthropic.MessageParam{anthropic.NewUserMessage(anthropic.NewTextBlock(req.Prompt))},
		OutputConfig: anthropic.OutputConfigParam{
			Effort: anthropic.OutputConfigEffortLow,
			Format: anthropic.JSONOutputFormatParam{Schema: req.Schema},
		},
	})
	if err != nil {
		var api *anthropic.Error
		if errors.As(err, &api) {
			// The API error can repeat parts of the request, so only the status is kept.
			return Response{}, fmt.Errorf("%w: status %d", ErrNotBilled, api.StatusCode)
		}
		return Response{}, errors.New("the model request did not finish")
	}
	res := Response{
		InputTokens:  msg.Usage.InputTokens + msg.Usage.CacheCreationInputTokens + msg.Usage.CacheReadInputTokens,
		OutputTokens: msg.Usage.OutputTokens,
	}
	if msg.StopReason != anthropic.StopReasonEndTurn {
		return res, fmt.Errorf("the model stopped early: %s", msg.StopReason)
	}
	for _, block := range msg.Content {
		if text, ok := block.AsAny().(anthropic.TextBlock); ok {
			res.JSON = json.RawMessage(text.Text)
		}
	}
	if !json.Valid(res.JSON) {
		return res, errors.New("the model did not return JSON")
	}
	return res, nil
}

// Reply is one scripted answer of the fake.
type Reply struct {
	JSON                      string
	Err                       error
	Delay                     time.Duration
	InputTokens, OutputTokens int64
}

// Fake answers without a network. Scripted replies are used first, then a fixed audit result that depends only on the
// prompt.
type Fake struct {
	Delay time.Duration

	mu     sync.Mutex
	script []Reply
	calls  int
}

// Script queues replies.
func (f *Fake) Script(replies ...Reply) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.script = append(f.script, replies...)
}

// Calls returns how often the fake was used.
func (f *Fake) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *Fake) Complete(ctx context.Context, req Request) (Response, error) {
	f.mu.Lock()
	f.calls++
	reply := Reply{Delay: f.Delay, JSON: `{"policy_ok":true,"anomaly_score":0.12,"flags":[],"summary":"Totals match the order lines."}`}
	if strings.Contains(req.Prompt, "MANUAL ADJUSTMENT") {
		reply.JSON = `{"policy_ok":false,"anomaly_score":0.81,"flags":["manual_adjustment"],"summary":"The invoice has a manual adjustment."}`
	}
	if len(f.script) > 0 {
		reply, f.script = f.script[0], f.script[1:]
	}
	f.mu.Unlock()

	if reply.Delay > 0 {
		select {
		case <-time.After(reply.Delay):
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	}
	const bytesPerToken = 4
	res := Response{JSON: json.RawMessage(reply.JSON), InputTokens: reply.InputTokens, OutputTokens: reply.OutputTokens}
	if res.InputTokens == 0 {
		res.InputTokens = int64(len(req.System)+len(req.Prompt)) / bytesPerToken
	}
	if res.OutputTokens == 0 {
		res.OutputTokens = int64(len(reply.JSON)) / bytesPerToken
	}
	return res, reply.Err
}
