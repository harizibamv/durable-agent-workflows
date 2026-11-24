package middleware

import (
	"context"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"

	"durable-agent-workflows/apps/backend/internal/config"
	"durable-agent-workflows/apps/backend/internal/errs"
	"durable-agent-workflows/apps/backend/internal/telemetry"
)

const (
	redisTimeout  = 50 * time.Millisecond
	redisCooldown = time.Second
	maxLocalKeys  = 10_000
)

// tokenBucket refills by elapsed time and takes one token. It uses the Redis clock, so all API processes agree.
//
//nolint:gochecknoglobals // a constant script with its precomputed hash
var tokenBucket = redis.NewScript(`
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME')
local now = t[1] + t[2] / 1000000
local b = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = math.min(burst, (tonumber(b[1]) or burst) + math.max(0, now - (tonumber(b[2]) or now)) * rate)
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'at', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return allowed`)

// RateLimiter limits each user of each tenant across all API processes. When Redis is unavailable, every process applies the
// same limit on its own, so approvals keep working and abuse is still bounded.
type RateLimiter struct {
	redis   redis.Scripter
	cfg     config.RateLimit
	metrics *telemetry.Metrics

	mu        sync.Mutex
	local     map[string]*rate.Limiter
	skipUntil time.Time
}

func NewRateLimiter(r redis.Scripter, cfg config.RateLimit, m *telemetry.Metrics) *RateLimiter {
	return &RateLimiter{redis: r, cfg: cfg, metrics: m, local: map[string]*rate.Limiter{}}
}

// Allow takes one token for the key.
func (l *RateLimiter) Allow(ctx context.Context, key string) bool {
	l.mu.Lock()
	skip := time.Now().Before(l.skipUntil)
	l.mu.Unlock()
	if !skip {
		ctx, cancel := context.WithTimeout(ctx, redisTimeout)
		defer cancel()
		allowed, err := tokenBucket.Run(ctx, l.redis, []string{"ratelimit:" + key}, l.cfg.PerSecond, l.cfg.Burst).Int()
		if err == nil {
			return allowed == 1
		}
	}
	l.metrics.RedisFallback.Inc()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !skip {
		l.skipUntil = time.Now().Add(redisCooldown)
	}
	lim, ok := l.local[key]
	if !ok {
		if len(l.local) >= maxLocalKeys {
			clear(l.local)
		}
		lim = rate.NewLimiter(rate.Limit(l.cfg.PerSecond), l.cfg.Burst)
		l.local[key] = lim
	}
	return lim.Allow()
}

// Middleware must run after Auth.
func (l *RateLimiter) Middleware() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			id, _ := Identity(c)
			if l.Allow(c.Request().Context(), id.Tenant+":"+id.User) {
				return next(c)
			}
			l.metrics.RateLimited.WithLabelValues(c.Path()).Inc()
			c.Response().Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(1/l.cfg.PerSecond))))
			return errs.NewTooManyRequestsError("Too many requests")
		}
	}
}
