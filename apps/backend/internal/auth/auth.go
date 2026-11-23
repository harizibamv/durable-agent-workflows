// Package auth verifies who is calling. Tenant and user always come from here, never from a request body.
package auth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/clerk/clerk-sdk-go/v2"
	"github.com/clerk/clerk-sdk-go/v2/jwks"
	clerkjwt "github.com/clerk/clerk-sdk-go/v2/jwt"
	"github.com/golang-jwt/jwt/v5"

	"durable-agent-workflows/apps/backend/internal/config"
)

// Roles.
const (
	RoleViewer   = "viewer"
	RoleOperator = "operator"
	RoleApprover = "finance_approver"
	RoleAdmin    = "admin"
)

// Identity is a verified caller.
type Identity struct {
	Tenant string
	User   string
	Roles  []string
}

// Has reports whether the caller holds a role. Admins and operators may also view. Approval is never implied.
func (i Identity) Has(role string) bool {
	if slices.Contains(i.Roles, role) {
		return true
	}
	switch role {
	case RoleViewer:
		return len(i.Roles) > 0
	case RoleOperator:
		return slices.Contains(i.Roles, RoleAdmin)
	}
	return false
}

// ErrInvalidToken is returned for every rejected token.
var ErrInvalidToken = errors.New("invalid token")

// Verifier checks a bearer token.
type Verifier interface {
	Verify(ctx context.Context, token string) (Identity, error)
}

// New creates the configured verifier.
func New(cfg *config.Config) (Verifier, error) {
	if cfg.Auth.Provider == "clerk" {
		return &clerkVerifier{
			client: jwks.NewClient(&clerk.ClientConfig{BackendConfig: clerk.BackendConfig{Key: clerk.String(cfg.Auth.ClerkSecretKey)}}),
			keys:   map[string]cachedKey{},
		}, nil
	}
	return NewLocal(cfg)
}

const (
	localIssuer   = "durable-local"
	localAudience = "durable-api"
)

type localClaims struct {
	jwt.RegisteredClaims

	Tenant string   `json:"tenant"`
	Roles  []string `json:"roles"`
}

// Local issues and verifies tokens for development and tests.
type Local struct {
	secret []byte
}

// NewLocal refuses to work in production.
func NewLocal(cfg *config.Config) (*Local, error) {
	if cfg.Env == config.EnvProduction {
		return nil, errors.New("the local token issuer must not be used in production")
	}
	return &Local{secret: []byte(cfg.Auth.LocalSecret)}, nil
}

// Issue creates a token.
func (l *Local) Issue(id Identity, ttl time.Duration) (string, error) {
	now := time.Now()
	return jwt.NewWithClaims(jwt.SigningMethodHS256, localClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: localIssuer, Audience: jwt.ClaimStrings{localAudience}, Subject: id.User,
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
		Tenant: id.Tenant, Roles: id.Roles,
	}).SignedString(l.secret)
}

func (l *Local) Verify(_ context.Context, token string) (Identity, error) {
	var claims localClaims
	_, err := jwt.ParseWithClaims(token, &claims, func(*jwt.Token) (any, error) { return l.secret, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithIssuer(localIssuer),
		jwt.WithAudience(localAudience), jwt.WithExpirationRequired())
	if err != nil {
		return Identity{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	if claims.Tenant == "" || claims.Subject == "" {
		return Identity{}, ErrInvalidToken
	}
	return Identity{Tenant: claims.Tenant, User: claims.Subject, Roles: claims.Roles}, nil
}

const (
	keyTTL  = time.Hour
	maxKeys = 32
)

type cachedKey struct {
	key     *clerk.JSONWebKey
	fetched time.Time
}

// clerkVerifier maps a Clerk organisation to a tenant and the organisation role to a role.
type clerkVerifier struct {
	client *jwks.Client
	mu     sync.Mutex
	keys   map[string]cachedKey
}

func (v *clerkVerifier) Verify(ctx context.Context, token string) (Identity, error) {
	unsafe, err := clerkjwt.Decode(ctx, &clerkjwt.DecodeParams{Token: token})
	if err != nil {
		return Identity{}, ErrInvalidToken
	}
	key, err := v.key(ctx, unsafe.KeyID)
	if err != nil {
		return Identity{}, err
	}
	claims, err := clerkjwt.Verify(ctx, &clerkjwt.VerifyParams{Token: token, JWK: key})
	if err != nil {
		return Identity{}, ErrInvalidToken
	}
	if claims.ActiveOrganizationID == "" {
		return Identity{}, fmt.Errorf("%w: no active organisation", ErrInvalidToken)
	}
	return Identity{
		Tenant: claims.ActiveOrganizationID, User: claims.Subject,
		Roles: []string{strings.TrimPrefix(claims.ActiveOrganizationRole, "org:")},
	}, nil
}

func (v *clerkVerifier) key(ctx context.Context, id string) (*clerk.JSONWebKey, error) {
	v.mu.Lock()
	cached, ok := v.keys[id]
	v.mu.Unlock()
	if ok && time.Since(cached.fetched) < keyTTL {
		return cached.key, nil
	}
	key, err := clerkjwt.GetJSONWebKey(ctx, &clerkjwt.GetJSONWebKeyParams{KeyID: id, JWKSClient: v.client})
	if err != nil {
		return nil, ErrInvalidToken
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.keys) >= maxKeys {
		clear(v.keys)
	}
	v.keys[id] = cachedKey{key: key, fetched: time.Now()}
	return key, nil
}
