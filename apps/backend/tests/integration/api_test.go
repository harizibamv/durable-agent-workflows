//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"durable-agent-workflows/apps/backend/internal/auth"
	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/model"
	kit "durable-agent-workflows/apps/backend/internal/testing"
	"durable-agent-workflows/apps/backend/internal/workflows"
	"durable-agent-workflows/apps/backend/static"
)

type api struct {
	*kit.Env
	handler http.Handler
	issuer  *auth.Local
	logs    *lockedBuffer
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuffer) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func newAPI(t *testing.T, tune ...func(*config.Config)) *api {
	t.Helper()
	a := &api{Env: payoutEnv(t, tune...), logs: &lockedBuffer{}}
	a.App.Log = zerolog.New(a.logs)
	var err error
	a.handler, err = a.API()
	require.NoError(t, err)
	a.issuer, err = auth.NewLocal(a.Config)
	require.NoError(t, err)
	return a
}

type user struct {
	tenant, name string
	roles        []string
}

var (
	operator = user{kit.Tenant, "olivia", []string{auth.RoleOperator}}
	approver = user{kit.Tenant, "farah", []string{auth.RoleApprover}}
	admin    = user{kit.Tenant, "adam", []string{auth.RoleAdmin}}
	stranger = user{"tenant_b", "sam", []string{auth.RoleAdmin, auth.RoleApprover}}
)

func (a *api) call(u user, method, path string, body any) (int, map[string]any) {
	a.T.Helper()
	rec := a.raw(u, method, path, body)
	var out map[string]any
	if strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		require.NoError(a.T, json.Unmarshal(rec.Body.Bytes(), &out), rec.Body.String())
	}
	return rec.Code, out
}

func (a *api) raw(u user, method, path string, body any) *httptest.ResponseRecorder {
	a.T.Helper()
	raw, ok := body.(string)
	if !ok && body != nil {
		b, err := json.Marshal(body)
		require.NoError(a.T, err)
		raw = string(b)
	}
	req := httptest.NewRequestWithContext(a.T.Context(), method, path, strings.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	if u.name != "" {
		token, err := a.issuer.Issue(auth.Identity{Tenant: u.tenant, User: u.name, Roles: u.roles}, time.Hour)
		require.NoError(a.T, err)
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	return rec
}

func startBody(id string) map[string]any {
	return map[string]any{"workflow": workflows.SettlementPayout, "workflow_id": id, "input": kit.Payout(amount)}
}

func (a *api) start(u user, id string) string {
	a.T.Helper()
	code, out := a.call(u, "POST", "/api/v1/workflows", startBody(id))
	require.Equal(a.T, 201, code, "%v", out)
	return out["run"].(map[string]any)["id"].(string)
}

func TestAPIPayoutFlow(t *testing.T) {
	t.Parallel()
	a := newAPI(t)
	id := a.start(operator, "set_1")
	code, out := a.call(operator, "POST", "/api/v1/workflows", startBody("set_1"))
	require.Equal(t, 200, code)
	require.Equal(t, id, out["run"].(map[string]any)["id"], "a repeated start returns the same run")
	changed := startBody("set_1")
	changed["input"] = kit.Payout(amount + 1)
	code, _ = a.call(operator, "POST", "/api/v1/workflows", changed)
	require.Equal(t, 409, code)

	a.Worker("a").Drain()
	run := "/api/v1/runs/" + id
	approval := map[string]any{"name": workflows.SignalApproval, "signal_id": "s1", "payload": map[string]any{"approved": true}}
	code, _ = a.call(operator, "POST", run+"/signals", approval)
	require.Equal(t, 403, code, "operators cannot approve")
	code, _ = a.call(admin, "POST", run+"/signals", approval)
	require.Equal(t, 403, code, "admins cannot approve either")
	code, _ = a.call(user{kit.Tenant, "olivia", []string{auth.RoleApprover}}, "POST", run+"/signals", approval)
	require.Equal(t, 403, code, "nobody approves their own payout")
	for _, bad := range []any{nil, map[string]any{}, map[string]any{"approved": "yes"}, map[string]any{"approved": true, "amount": 1}} {
		code, _ = a.call(approver, "POST", run+"/signals", map[string]any{"name": workflows.SignalApproval, "signal_id": "s0", "payload": bad})
		require.Equal(t, 400, code, "%v", bad)
	}
	code, out = a.call(approver, "POST", run+"/signals", approval)
	require.Equal(t, 202, code)
	require.Equal(t, "consumed", out["state"])
	_, out = a.call(approver, "POST", run+"/signals", approval)
	require.Equal(t, true, out["duplicate"])

	a.Worker("a").Drain()
	_, out = a.call(operator, "GET", run, nil)
	require.Equal(t, "completed", out["status"])
	require.Equal(t, "paid", out["output"].(map[string]any)["outcome"])
	require.Len(t, out["effects"], 2)

	seen := 0
	for cursor := "0"; cursor != ""; {
		_, out = a.call(operator, "GET", run+"/history?limit=4&cursor="+cursor, nil)
		seen += len(out["data"].([]any))
		cursor, _ = out["next_cursor"].(string)
	}
	require.Equal(t, len(strings.Fields(a.Types(a.find(id)))), seen)
	text := a.raw(operator, "GET", run+"/timeline", nil)
	require.Equal(t, 200, text.Code)
	require.Contains(t, text.Body.String(), "send_payout")
	require.NotContains(t, text.Body.String(), "ben_456")
	require.NotContains(t, a.logs.String(), "ben_456", "logs hold no payload data")
	require.NotContains(t, a.logs.String(), "eyJ", "logs hold no tokens")
	require.Contains(t, a.logs.String(), `"user_id":"olivia"`)
}

func (a *api) find(id string) (r model.Run) {
	require.NoError(a.T, r.ID.UnmarshalText([]byte(id)))
	return r
}

func TestAPITenantIsolation(t *testing.T) {
	t.Parallel()
	a := newAPI(t)
	id := a.start(operator, "set_1")
	run := "/api/v1/runs/" + id
	signal := map[string]any{"name": workflows.SignalApproval, "signal_id": "s", "payload": map[string]any{"approved": true}}
	for _, c := range []struct {
		method, path string
		body         any
	}{
		{"GET", run, nil}, {"GET", run + "/history", nil}, {"GET", run + "/timeline", nil}, {"POST", run + "/signals", signal},
		{"POST", run + "/cancel", nil}, {"POST", run + "/fork", map[string]any{}}, {"POST", run + "/unblock", nil},
		{"POST", run + "/effects/1/resolve", map[string]any{"outcome": "not_executed", "reason": "x"}},
	} {
		code, _ := a.call(stranger, c.method, c.path, c.body)
		require.Equal(t, 404, code, c.path)
	}
	_, out := a.call(stranger, "GET", "/api/v1/runs", nil)
	require.Empty(t, out["data"])
	// A tenant in the body is refused, not used.
	body := startBody("set_2")
	body["input"] = map[string]any{"tenant_id": kit.Tenant}
	code, _ := a.call(stranger, "POST", "/api/v1/workflows", body)
	require.Equal(t, 400, code)
}

func TestAPIRejectsBadRequests(t *testing.T) {
	t.Parallel()
	a := newAPI(t)
	id := a.start(operator, "set_1")
	for name, c := range map[string]struct {
		u            user
		method, path string
		body         any
		want         int
	}{
		"no token":         {user{}, "GET", "/api/v1/runs", nil, 401},
		"viewer starts":    {user{kit.Tenant, "v", []string{auth.RoleViewer}}, "POST", "/api/v1/workflows", startBody("x"), 403},
		"no roles":         {user{kit.Tenant, "v", nil}, "GET", "/api/v1/runs", nil, 403},
		"broken JSON":      {operator, "POST", "/api/v1/workflows", `{"workflow":`, 400},
		"wrong type":       {operator, "POST", "/api/v1/workflows", `{"workflow":5}`, 400},
		"missing fields":   {operator, "POST", "/api/v1/workflows", `{}`, 400},
		"unknown workflow": {operator, "POST", "/api/v1/workflows", `{"workflow":"x","workflow_id":"y","input":{}}`, 404},
		"bad input":        {operator, "POST", "/api/v1/workflows", `{"workflow":"settlement_payout","workflow_id":"y","input":{"amount_paise":-5}}`, 400},
		"bad run ID":       {operator, "GET", "/api/v1/runs/nope", nil, 400},
		"unknown run":      {operator, "GET", "/api/v1/runs/0190b8a0-0000-7000-8000-000000000000", nil, 404},
		"bad query":        {operator, "GET", "/api/v1/runs?limit=abc", nil, 400},
		"big page":         {operator, "GET", "/api/v1/runs?limit=1000", nil, 400},
		"too large":        {operator, "POST", "/api/v1/workflows", strings.Repeat(" ", 1<<20) + "{}", 413},
		"bad fork":         {operator, "POST", "/api/v1/runs/" + id + "/fork", `{"after_command":99}`, 400},
		"live fork":        {operator, "POST", "/api/v1/runs/" + id + "/fork", `{"allow_side_effects":true}`, 403},
		"unblock open run": {admin, "POST", "/api/v1/runs/" + id + "/unblock", nil, 409},
		"no such route":    {operator, "GET", "/nope", nil, 404},
		"wrong method":     {operator, "DELETE", "/api/v1/runs", nil, 404},
	} {
		code, out := a.call(c.u, c.method, c.path, c.body)
		require.Equal(t, c.want, code, "%s: %v", name, out)
		require.NotEmpty(t, out["code"], name)
	}
}

func TestAPIConcurrentRequestsDoNotShareData(t *testing.T) {
	t.Parallel()
	a := newAPI(t)
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			id := fmt.Sprintf("set_%d", i)
			_, out := a.call(operator, "POST", "/api/v1/workflows", startBody(id))
			if run, _ := out["run"].(map[string]any); run["workflow_id"] != id {
				t.Errorf("started %s, got %v", id, out)
			}
		})
	}
	wg.Wait()
}

func TestAPIRateLimit(t *testing.T) {
	t.Parallel()
	for name, redis := range map[string]string{"with Redis": "", "without Redis": "127.0.0.1:1"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a := newAPI(t, func(c *config.Config) {
				c.RateLimit = config.RateLimit{PerSecond: 0.01, Burst: 3}
				if redis != "" {
					c.Redis.Address = redis
				}
			})
			u := operator
			u.name = "user of " + a.Config.Database.Name // Redis is shared between tests
			for range 3 {
				code, _ := a.call(u, "GET", "/api/v1/runs", nil)
				require.Equal(t, 200, code)
			}
			rec := a.raw(u, "GET", "/api/v1/runs", nil)
			require.Equal(t, 429, rec.Code)
			require.NotEmpty(t, rec.Header().Get("Retry-After"))
			u.name += "2"
			code, _ := a.call(u, "GET", "/api/v1/runs", nil)
			require.Equal(t, 200, code, "other users are not affected")
		})
	}
}

func TestAPIOpenRunLimit(t *testing.T) {
	t.Parallel()
	a := newAPI(t, func(c *config.Config) { c.Server.MaxOpenRuns = 2 })
	a.start(operator, "1")
	a.start(operator, "2")
	code, _ := a.call(operator, "POST", "/api/v1/workflows", startBody("3"))
	require.Equal(t, 429, code)
}

func TestAPIHealthAndRequestID(t *testing.T) {
	t.Parallel()
	a := newAPI(t)
	require.Equal(t, 200, a.raw(user{}, "GET", "/readyz", nil).Code)
	req := httptest.NewRequestWithContext(t.Context(), "GET", "/livez", nil)
	req.Header.Set("X-Request-ID", "abc\nforged log line")
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	require.Regexp(t, `^[A-Za-z0-9-]{36}$`, rec.Header().Get("X-Request-ID"))
	a.DB.App.Close()
	require.Equal(t, 503, a.raw(user{}, "GET", "/readyz", nil).Code)
	require.Equal(t, 200, a.raw(user{}, "GET", "/livez", nil).Code)
}

func TestOpenAPIMatchesRoutes(t *testing.T) {
	t.Parallel()
	a := newAPI(t)
	var spec struct {
		Paths map[string]map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(static.OpenAPIJSON, &spec))
	var documented, served []string
	for path, methods := range spec.Paths {
		for m := range methods {
			documented = append(documented, strings.ToUpper(m)+" "+path)
		}
	}
	param := regexp.MustCompile(`:(\w+)`)
	for _, r := range a.handler.(*echo.Echo).Router().Routes() {
		if r.Method == echo.RouteNotFound {
			continue
		}
		served = append(served, r.Method+" "+param.ReplaceAllString(r.Path, "{$1}"))
	}
	slices.Sort(documented)
	slices.Sort(served)
	require.Equal(t, served, documented)
}
