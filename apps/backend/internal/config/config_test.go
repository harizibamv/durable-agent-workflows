package config

import (
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func required(t *testing.T) {
	t.Helper()
	t.Setenv("DURABLE_DATABASE__APP_PASSWORD", "a")
	t.Setenv("DURABLE_DATABASE__SYSTEM_PASSWORD", "b")
	t.Setenv("DURABLE_AUTH__LOCAL_SECRET", "0123456789abcdef0123456789abcdef")
}

func TestLoadReadsNestedValues(t *testing.T) {
	required(t)
	t.Setenv("DURABLE_WORKER__VERSIONS", "1,2")
	t.Setenv("DURABLE_WORKER__LEASE", "45s")
	t.Setenv("DURABLE_SERVER__MAX_OPEN_RUNS", "7")
	cfg, err := Load()
	require.NoError(t, err)
	require.Equal(t, []int{1, 2}, cfg.Worker.Versions)
	require.Equal(t, 45*time.Second, cfg.Worker.Lease)
	require.Equal(t, 7, cfg.Server.MaxOpenRuns)
	require.Equal(t, 5432, cfg.Database.Port, "defaults remain")
}

func TestLoadRejectsUnsafeSettings(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"local tokens in production": {"DURABLE_ENV": "production"},
		"short secret":               {"DURABLE_AUTH__LOCAL_SECRET": "short"},
		"redis with a scheme":        {"DURABLE_REDIS__ADDRESS": "redis://localhost:6379"},
		"slow heartbeat":             {"DURABLE_WORKER__HEARTBEAT": "20s"},
		"clerk without a key":        {"DURABLE_AUTH__PROVIDER": "clerk"},
		"unknown environment":        {"DURABLE_ENV": "prod"},
	} {
		t.Run(name, func(t *testing.T) {
			required(t)
			for k, v := range env {
				t.Setenv(k, v)
			}
			_, err := Load()
			require.Error(t, err)
		})
	}
}

func TestDSNEscapesPasswords(t *testing.T) {
	const password = "p@ss w+rd/?#%"
	u, err := url.Parse(Database{Host: "::1", Port: 1, Name: "d", SSLMode: "disable"}.DSN("u", password))
	require.NoError(t, err)
	got, _ := u.User.Password()
	require.Equal(t, password, got)
	require.Equal(t, "[::1]:1", u.Host)
}
