package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/workflows"
)

const tenant = "loadtest"

func payout() workflows.SettlementInput {
	return workflows.SettlementInput{
		RestaurantID: "rest_load", AmountPaise: 18_500_00, BeneficiaryRef: "ben_load", PeriodStart: "2026-12-21",
		InvoiceText: "Orders: 20000.00\nCommission: -1500.00\nTOTAL: 18500.00\n",
	}
}

// starts sends requests on a fixed schedule. Latency is measured from the scheduled time, so a slow server cannot hide
// its delay by slowing the generator down.
func (t *test) starts(ctx context.Context, api string, rate int, duration time.Duration) error {
	issuer, err := auth.NewLocal(t.Config)
	if err != nil {
		return err
	}
	token, err := issuer.Issue(auth.Identity{Tenant: tenant, User: "loadtest", Roles: []string{auth.RoleOperator}}, duration+time.Hour)
	if err != nil {
		return err
	}
	const timeout, maxInFlight = 30 * time.Second, 500
	client := &http.Client{Timeout: timeout, Transport: &http.Transport{MaxIdleConnsPerHost: maxInFlight, MaxConnsPerHost: maxInFlight}}
	batch := fmt.Sprintf("load-%d", time.Now().Unix())
	before, err := t.writes(ctx)
	if err != nil {
		return err
	}

	total := int(duration.Seconds()) * rate
	latency := make([]time.Duration, total)
	failures, failed := map[string]int{}, 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	began := time.Now()
	for i := range total {
		due := began.Add(time.Duration(i) * time.Second / time.Duration(rate))
		select {
		case <-time.After(time.Until(due)):
		case <-ctx.Done():
			return ctx.Err()
		}
		wg.Go(func() {
			err := post(ctx, client, api+"/api/v1/workflows", token, map[string]any{
				"workflow": workflows.SettlementPayout, "workflow_id": fmt.Sprintf("%s-%d", batch, i), "input": payout(),
			})
			latency[i] = time.Since(due)
			if err != nil {
				mu.Lock()
				failures[err.Error()]++
				failed++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	sending := time.Since(began)

	const query = `SELECT count(*) FROM runs WHERE tenant_id = $1 AND workflow_id LIKE $2 AND status = 'waiting'`
	waiting := 0
	for deadline := time.Now().Add(5 * time.Minute); waiting < total-failed && time.Now().Before(deadline); {
		if err := t.DB.System.QueryRow(ctx, query, tenant, batch+"-%").Scan(&waiting); err != nil {
			return err
		}
		if waiting < total-failed {
			time.Sleep(time.Second)
		}
	}
	after, err := t.writes(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("started %d in %v (%.1f/s), failures %v, reached the approval wait: %d after %v\n", total, sending.Round(time.Millisecond),
		float64(total)/sending.Seconds(), failures, waiting, time.Since(began).Round(time.Second))
	summary("POST /workflows", latency)
	printWrites(before, after)

	if err := t.exact(ctx, "start to approval wait", `SELECT extract(epoch FROM j.created_at - r.created_at)::float8 FROM runs r
		JOIN journal j ON j.run_id = r.id AND j.type = 'WaitRegistered' WHERE r.tenant_id = $1 AND r.workflow_id LIKE $2`, tenant, batch+"-%"); err != nil {
		return err
	}
	return t.exact(ctx, "pickup of a new run", `SELECT extract(epoch FROM j.created_at - r.created_at)::float8 FROM runs r
		JOIN journal j ON j.run_id = r.id AND j.type = 'LeaseGranted' AND j.token = 1 WHERE r.tenant_id = $1 AND r.workflow_id LIKE $2`, tenant, batch+"-%")
}

func post(ctx context.Context, client *http.Client, url, token string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw)) //nolint:gosec // the address is a flag of this test tool
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req) //nolint:gosec // same
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, res.Body)
	if res.StatusCode != http.StatusCreated {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}

// exact summarises a query that returns seconds.
func (t *test) exact(ctx context.Context, name, query string, args ...any) error {
	rows, err := t.DB.System.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var d []time.Duration
	for rows.Next() {
		var s float64
		if err := rows.Scan(&s); err != nil {
			return err
		}
		d = append(d, time.Duration(s*float64(time.Second)))
	}
	summary(name, d)
	return rows.Err()
}
