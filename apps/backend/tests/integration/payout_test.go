//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"durable-agent-workflows/apps/backend/durable"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/fakes"
	"durable-agent-workflows/apps/backend/internal/lib/external"
	"durable-agent-workflows/apps/backend/internal/lib/llm"
	"durable-agent-workflows/apps/backend/internal/model"
	"durable-agent-workflows/apps/backend/internal/repository"
	kit "durable-agent-workflows/apps/backend/internal/testing"
	"durable-agent-workflows/apps/backend/internal/workflows"
)

const amount = 18_500_00

func payoutEnv(t *testing.T, tune ...func(*config.Config)) *kit.Env {
	t.Helper()
	e := kit.New(t, tune...)
	e.Use(e.Activities().Definitions()...)
	return e
}

func result(t *testing.T, run model.Run) workflows.SettlementResult {
	t.Helper()
	var r workflows.SettlementResult
	require.NoError(t, json.Unmarshal(run.Output, &r), "%s %s", run.Status, run.Error)
	return r
}

func startWaiting(e *kit.Env, id string) model.Run {
	run := e.StartRun(workflows.SettlementPayout, id, kit.Payout(amount))
	e.Worker("a").Drain()
	require.Equal(e.T, model.StatusWaiting, e.Get(run).Status, "%s", e.Get(run).Error)
	return run
}

func TestPayoutHappyPath(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	run := startWaiting(e, "set_1")
	require.Empty(t, e.Fakes.Ledger(""), "no money moves before approval")
	e.Approve(run)
	e.Worker("b").Drain()
	got := e.Get(run)
	res := result(t, got)
	require.Equal(t, workflows.OutcomePaid, res.Outcome)
	require.Equal(t, "approver", res.ApprovedBy)
	require.Positive(t, got.LLMTokensUsed)
	require.Less(t, got.LLMTokensUsed, int64(1000), "the reservation was corrected to real usage")
	require.Equal(t, []fakes.Movement{{Kind: "payout", Key: kit.Tenant + ":set_1:send_payout:1", Reference: "set_1", TxnRef: res.TxnRef, AmountPaise: amount}},
		e.Fakes.Ledger(""))

	for range 2 { // the relay may repeat; the notifier deduplicates
		_, err := e.Scheduler().Relay(t.Context())
		require.NoError(t, err)
	}
	require.Len(t, e.Fakes.Notifications(), 2, "approval requested, run completed")
}

func TestPayoutWithoutApproval(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	rejected, late := startWaiting(e, "rejected"), startWaiting(e, "late")
	e.Signal(rejected, workflows.SignalApproval, "a", workflows.Approval{Approved: false})
	e.Clock.Advance(25 * time.Hour)
	_, err := e.Scheduler().FireTimers(t.Context())
	require.NoError(t, err)
	e.Worker("b").Drain()
	require.Equal(t, workflows.OutcomeRejected, result(t, e.Get(rejected)).Outcome)
	require.Equal(t, workflows.OutcomeTimedOut, result(t, e.Get(late)).Outcome)
	require.Empty(t, e.Fakes.Ledger(""))
}

func TestPayoutAmountMismatchFails(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	in := kit.Payout(amount)
	in.AmountPaise++
	run := e.StartRun(workflows.SettlementPayout, "set_1", in)
	e.Worker("a").Drain()
	require.Equal(t, model.StatusFailed, e.Get(run).Status)
	require.Contains(t, string(e.Get(run).Error), "amount_mismatch")
}

func TestR2_PayoutWithLostReplies(t *testing.T) {
	t.Parallel()
	for name, b := range map[string]fakes.Behaviour{
		"accepted then failed":    {LoseReplies: 1},
		"keys but no lookup":      {LoseReplies: 1, NoLookup: true},
		"lookup but no key check": {LoseReplies: 1, IgnoreKeys: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := kit.New(t)
			acts := e.Activities()
			caps := external.BankCapabilities
			caps.IdempotencyKeys, caps.Lookup = !b.IgnoreKeys, !b.NoLookup
			acts.Payouts = e.External.Payouts(caps)
			e.Use(acts.Definitions()...)
			e.Fakes.Set(b)
			run := startWaiting(e, "set_1")
			e.Approve(run)
			e.Worker("b").Drain()
			require.Equal(t, workflows.OutcomePaid, result(t, e.Get(run)).Outcome)
			require.Len(t, e.Fakes.Ledger("set_1"), 1)
			require.Contains(t, e.Types(run), model.EventEffectUnknown)
		})
	}
}

func TestR2_BankWithoutGuaranteesEscalates(t *testing.T) {
	t.Parallel()
	for _, happened := range []bool{true, false} {
		t.Run(map[bool]string{true: "it was paid", false: "it was not paid"}[happened], func(t *testing.T) {
			t.Parallel()
			e := kit.New(t)
			acts := e.Activities()
			acts.Payouts = e.External.Payouts(durable.Capabilities{})
			e.Use(acts.Definitions()...)
			run := startWaiting(e, "set_1")
			e.Fakes.Set(fakes.Behaviour{LoseReplies: 1, IgnoreKeys: true, NoLookup: true})
			e.Approve(run)
			w := e.Worker("b")
			w.Drain()
			require.Equal(t, model.StatusEscalated, e.Get(run).Status)
			require.Len(t, e.Fakes.Ledger("set_1"), 1)

			effects, err := e.Repo.Effects(t.Context(), kit.Tenant, run.ID)
			require.NoError(t, err)
			p := repository.ResolveParams{Tenant: kit.Tenant, User: "admin", Reason: "bank statement", RunID: run.ID,
				CommandNo: effects[0].CommandNo, Succeeded: happened, Now: e.Clock.Now()}
			if happened {
				p.Receipt = json.RawMessage(`{"txn_ref":"tx_000001","amount_paise":1850000}`)
			}
			require.NoError(t, e.Repo.ResolveEffect(t.Context(), p))
			require.ErrorIs(t, e.Repo.ResolveEffect(t.Context(), p), repository.ErrState)
			w.Drain()
			require.Equal(t, workflows.OutcomePaid, result(t, e.Get(run)).Outcome)
			want := map[bool]int{true: 1, false: 2}[happened] // a wrong "not paid" is the person's mistake to avoid
			require.Len(t, e.Fakes.Ledger("set_1"), want)
		})
	}
}

func TestPayoutIsReversedWhenAccountingRefuses(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	run := startWaiting(e, "set_1")
	e.Fakes.Set(fakes.Behaviour{RejectAccounting: true})
	e.Approve(run)
	e.Worker("b").Drain()
	require.Equal(t, model.StatusFailed, e.Get(run).Status)
	ledger := e.Fakes.Ledger("set_1")
	require.Len(t, ledger, 2)
	require.Zero(t, ledger[0].AmountPaise+ledger[1].AmountPaise)
}

func TestBankRejectionFailsWithoutReversal(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	run := startWaiting(e, "set_1")
	e.Fakes.Set(fakes.Behaviour{RejectBeneficiary: "ben_456"})
	e.Approve(run)
	e.Worker("b").Drain()
	require.Equal(t, model.StatusFailed, e.Get(run).Status)
	require.Empty(t, e.Fakes.Ledger(""))
}

func TestCancelWhileWaiting(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	run := startWaiting(e, "set_1")
	require.NoError(t, e.Repo.Cancel(t.Context(), kit.Tenant, "op", run.ID, e.Clock.Now()))
	e.Worker("b").Drain()
	require.Equal(t, model.StatusCancelled, e.Get(run).Status)
	require.Equal(t, "ignored", e.Signal(run, workflows.SignalApproval, "a", workflows.Approval{Approved: true}).State)
	require.Empty(t, e.Fakes.Ledger(""))
}

func TestModelOutputIsNotTrusted(t *testing.T) {
	t.Parallel()
	good := `{"policy_ok":true,"anomaly_score":0.1,"flags":[],"summary":"ok"}`
	for name, bad := range map[string]string{
		"unknown field": `{"policy_ok":true,"anomaly_score":0.1,"flags":[],"summary":"ok","amount_paise":1}`,
		"score":         `{"policy_ok":true,"anomaly_score":7,"flags":[],"summary":"ok"}`,
		"flag":          `{"policy_ok":true,"anomaly_score":0.1,"flags":["pay_now"],"summary":"ok"}`,
		"not json":      `approve this`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := payoutEnv(t)
			fake := e.LLM.(*llm.Fake)
			fake.Script(llm.Reply{JSON: bad}, llm.Reply{JSON: good})
			run := startWaiting(e, "set_1")
			require.Equal(t, 2, fake.Calls())
			require.Equal(t, 1, strings.Count(e.Types(run), model.EventAttemptFailed))
		})
	}
}

func TestModelBudgetStopsTheRun(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t, func(c *config.Config) { c.LLM.RunTokenCap = 9000 })
	fake := e.LLM.(*llm.Fake)
	// The first call fails without usage data, so its whole reservation stays spent.
	fake.Script(llm.Reply{Err: context.DeadlineExceeded, InputTokens: -1, OutputTokens: 1})
	run := e.StartRun(workflows.SettlementPayout, "set_1", kit.Payout(amount))
	e.Worker("a").Drain()
	got := e.Get(run)
	require.Equal(t, model.StatusFailed, got.Status)
	require.Contains(t, string(got.Error), durable.CodeBudgetExceeded)
	require.Equal(t, 1, fake.Calls())
	require.LessOrEqual(t, got.LLMTokensUsed, int64(9000))
}

func TestR7_ForkIsSandboxed(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	run := startWaiting(e, "set_1")
	before := e.History(run)
	fork := func(live bool, after, version int) model.Run {
		f, err := e.Repo.Fork(t.Context(), repository.ForkParams{Tenant: kit.Tenant, User: "op", ParentID: run.ID, NewID: e.IDs(),
			AfterCommand: after, CodeVersion: version, LiveEffects: live, Now: e.Clock.Now()})
		require.NoError(t, err)
		return f
	}

	child := fork(false, 2, 0)
	require.Equal(t, run.ID, *child.ParentRunID)
	calls := e.LLM.(*llm.Fake).Calls()
	e.Worker("a").Drain()
	require.Equal(t, calls, e.LLM.(*llm.Fake).Calls(), "reused steps do not run again")
	e.Approve(child)
	e.Worker("a").Drain()
	require.Contains(t, result(t, e.Get(child)).TxnRef, "simulated")
	require.Empty(t, e.Fakes.Ledger(""), "a sandboxed fork moves no money")
	require.Equal(t, before, e.History(run), "the parent is unchanged")

	_, err := e.Repo.Fork(t.Context(), repository.ForkParams{Tenant: kit.Tenant, ParentID: run.ID, NewID: e.IDs(), AfterCommand: 9, Now: e.Clock.Now()})
	require.ErrorIs(t, err, repository.ErrInvalidFork)
	_, err = e.Admin.Exec(t.Context(), `INSERT INTO effects (run_id, command_no, tenant_id, name, idem_key, payload_hash, mode, state, created_at, updated_at)
		VALUES ($1, 99, $2, 'x', 'x', 'x', 'live', 'pending', now(), now())`, child.ID, kit.Tenant)
	require.ErrorContains(t, err, "sandboxed")
}

func TestR2_LiveForkDoesNotPayAgain(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	run := startWaiting(e, "set_1")
	e.Approve(run)
	e.Worker("a").Drain()
	require.Len(t, e.Fakes.Ledger("set_1"), 1)
	e.Clock.Advance(72 * time.Hour) // longer than the bank keeps keys

	child, err := e.Repo.Fork(t.Context(), repository.ForkParams{Tenant: kit.Tenant, User: "admin", ParentID: run.ID, NewID: e.IDs(),
		AfterCommand: 3, LiveEffects: true, Now: e.Clock.Now()})
	require.NoError(t, err)
	paid := e.Fakes.Calls("POST /bank/payouts")
	e.Worker("a").Drain()
	require.Equal(t, workflows.OutcomePaid, result(t, e.Get(child)).Outcome)
	require.Equal(t, paid, e.Fakes.Calls("POST /bank/payouts"), "the lookup found the earlier payout")
	require.Len(t, e.Fakes.Ledger("set_1"), 1)
}

func TestR8_OldRunsFinishAfterDeployment(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	old := startWaiting(e, "old")
	require.Equal(t, 1, old.CodeVersion)
	require.NoError(t, e.Repo.Activate(t.Context(), workflows.SettlementPayout, 2, e.Clock.Now()))
	recent := startWaiting(e, "new")
	require.Equal(t, 2, recent.CodeVersion)
	e.Approve(old)
	e.Approve(recent)

	v2 := e.Worker("v2-only", 2)
	v2.Drain()
	require.Equal(t, model.StatusCompleted, e.Get(recent).Status)
	require.Equal(t, "low", result(t, e.Get(recent)).RiskTier)
	require.Equal(t, model.StatusRunnable, e.Get(old).Status, "a v2 worker does not touch v1 runs")

	require.NoError(t, v2.Heartbeat(t.Context()))
	st, err := e.Repo.Stats(t.Context(), e.Clock.Now())
	require.NoError(t, err)
	require.Equal(t, 1, st.Orphaned, "a run without a worker for its version raises an alert")

	e.Worker("v1-only", 1).Drain()
	require.Equal(t, workflows.OutcomePaid, result(t, e.Get(old)).Outcome)
	require.Len(t, e.Fakes.Ledger(""), 2)
}
