//go:build integration

package integration

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"

	"durable-agent-workflows/apps/backend/internal/service"
	kit "durable-agent-workflows/apps/backend/internal/testing"
)

func TestOutboxReachesTheNotifierOnce(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	startWaiting(e, "set_1")
	opt := asynq.RedisClientOpt{Addr: e.Config.Redis.Address, DB: 1}
	client := asynq.NewClient(opt)
	defer func() { _ = client.Close() }()
	send := service.EventSender(client)

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- service.RunJobs(ctx, opt, e.Jobs(), 5*time.Second) }()
	n, err := e.Repo.RelayOutbox(t.Context(), e.Clock.Now(), 10, send)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	// The relay crashed after sending: the event is still marked unsent and goes out again.
	_, err = e.Admin.Exec(t.Context(), `UPDATE outbox SET sent_at = NULL`)
	require.NoError(t, err)
	_, err = e.Repo.RelayOutbox(t.Context(), e.Clock.Now(), 10, send)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(e.Fakes.Notifications()) == 1 }, 20*time.Second, 50*time.Millisecond)
	stop()
	require.NoError(t, <-done)
	require.Len(t, e.Fakes.Notifications(), 1)
}

func TestRetentionArchivesThenDrops(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	closed, open := startWaiting(e, "closed"), startWaiting(e, "open")
	e.Approve(closed)
	e.Worker("a").Drain()
	var part string
	partition := `SELECT tableoid::regclass::text FROM journal WHERE run_id = $1 LIMIT 1`
	require.NoError(t, e.Admin.QueryRow(t.Context(), partition, closed.ID).Scan(&part))
	require.Regexp(t, `^journal_\d{4}w\d\d$`, part)

	e.Clock.Advance(100 * 24 * time.Hour)
	jobs := e.Jobs()
	require.NoError(t, jobs.Retention(t.Context()))
	raw, err := e.Blobs.Get(t.Context(), "archive/"+kit.Tenant+"/"+closed.ID.String()+".json.gz")
	require.NoError(t, err)
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	require.NoError(t, err)
	var doc service.Archive
	require.NoError(t, json.NewDecoder(zr).Decode(&doc))
	require.Equal(t, closed.ID, doc.Run.ID)
	require.Len(t, doc.Events, len(e.History(closed)), "the open run in the same week keeps the partition")

	require.NoError(t, e.Repo.Cancel(t.Context(), kit.Tenant, "op", open.ID, e.Clock.Now()))
	e.Worker("a").Drain()
	e.Clock.Advance(100 * 24 * time.Hour)
	require.NoError(t, jobs.Retention(t.Context()))
	var exists bool
	require.NoError(t, e.Admin.QueryRow(t.Context(), `SELECT to_regclass($1) IS NOT NULL`, part).Scan(&exists))
	require.False(t, exists)
	require.Empty(t, e.History(closed))
	require.Equal(t, "completed", e.Get(closed).Status, "the run and its effects stay for the audit period")

	e.Clock.Advance(401 * 24 * time.Hour)
	require.NoError(t, jobs.Retention(t.Context()))
	var left int
	require.NoError(t, e.Admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM runs) + (SELECT count(*) FROM effects)
		+ (SELECT count(*) FROM workflows) + (SELECT count(*) FROM outbox WHERE sent_at IS NOT NULL)`).Scan(&left))
	require.Zero(t, left)
}

func TestLargePayloadsGoToObjectStorage(t *testing.T) {
	t.Parallel()
	e := payoutEnv(t)
	in := kit.Payout(amount)
	in.InvoiceText = strings.Repeat("note without a colon\n", 5000) + in.InvoiceText
	run := e.StartRun("settlement_payout", "big", in)
	e.Worker("a").Drain()
	require.Equal(t, "waiting", e.Get(run).Status, "%s", e.Get(run).Error)
	var inline bool
	var ref string
	require.NoError(t, e.Admin.QueryRow(t.Context(), `SELECT input IS NOT NULL, input_ref FROM runs WHERE id = $1`, run.ID).Scan(&inline, &ref))
	require.False(t, inline)
	require.NotEmpty(t, ref)
}
