package auth

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	"durable-agent-workflows/apps/backend/internal/config"
)

func newLocal(t *testing.T, secret string) *Local {
	t.Helper()
	cfg := config.Default()
	cfg.Auth.LocalSecret = secret
	l, err := NewLocal(cfg)
	require.NoError(t, err)
	return l
}

func TestLocalTokens(t *testing.T) {
	l := newLocal(t, "one")
	id := Identity{Tenant: "t", User: "u", Roles: []string{RoleOperator}}
	good, err := l.Issue(id, time.Minute)
	require.NoError(t, err)
	got, err := l.Verify(t.Context(), good)
	require.NoError(t, err)
	require.Equal(t, id, got)

	expired, err := l.Issue(id, -time.Minute)
	require.NoError(t, err)
	foreign, err := newLocal(t, "two").Issue(id, time.Minute)
	require.NoError(t, err)
	noTenant, err := l.Issue(Identity{User: "u"}, time.Minute)
	require.NoError(t, err)
	unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"iss": localIssuer, "aud": localAudience, "sub": "u", "tenant": "t", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)
	for name, token := range map[string]string{
		"expired": expired, "other key": foreign, "no tenant": noTenant, "unsigned": unsigned, "garbage": "x.y.z", "changed": good + "x",
	} {
		_, err := l.Verify(t.Context(), token)
		require.ErrorIs(t, err, ErrInvalidToken, name)
	}
}

func TestLocalIssuerRefusesProduction(t *testing.T) {
	cfg := config.Default()
	cfg.Env = config.EnvProduction
	_, err := NewLocal(cfg)
	require.Error(t, err)
}

func TestApprovalIsNeverImplied(t *testing.T) {
	admin := Identity{Roles: []string{RoleAdmin}}
	require.True(t, admin.Has(RoleOperator))
	require.True(t, admin.Has(RoleViewer))
	require.False(t, admin.Has(RoleApprover))
	require.False(t, Identity{}.Has(RoleViewer))
}
