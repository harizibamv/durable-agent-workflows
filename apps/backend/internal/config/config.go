// Package config loads settings from DURABLE_ environment variables. Nested keys are separated by two underscores, for
// example DURABLE_DATABASE__HOST.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	_ "github.com/joho/godotenv/autoload" // loads .env for local runs
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/v2"
)

const (
	EnvProduction = "production"
	ServiceName   = "durable-agent-workflows"
	envPrefix     = "DURABLE_"
)

type Config struct {
	Env       string    `koanf:"env" validate:"oneof=local test staging production"`
	Log       Log       `koanf:"log"`
	Server    Server    `koanf:"server"`
	Database  Database  `koanf:"database"`
	Redis     Redis     `koanf:"redis"`
	Auth      Auth      `koanf:"auth"`
	RateLimit RateLimit `koanf:"rate_limit"`
	Worker    Worker    `koanf:"worker"`
	Scheduler Scheduler `koanf:"scheduler"`
	Storage   Storage   `koanf:"storage"`
	LLM       LLM       `koanf:"llm"`
	Services  Services  `koanf:"services"`
	Retention Retention `koanf:"retention"`
	Telemetry Telemetry `koanf:"telemetry"`
}

type Log struct {
	Level  string `koanf:"level" validate:"oneof=debug info warn error"`
	Format string `koanf:"format" validate:"oneof=json console"`
}

type Server struct {
	Port               int           `koanf:"port" validate:"min=1,max=65535"`
	MetricsPort        int           `koanf:"metrics_port" validate:"min=0,max=65535"`
	ReadTimeout        time.Duration `koanf:"read_timeout" validate:"min=1s"`
	WriteTimeout       time.Duration `koanf:"write_timeout" validate:"min=1s"`
	IdleTimeout        time.Duration `koanf:"idle_timeout" validate:"min=1s"`
	ShutdownTimeout    time.Duration `koanf:"shutdown_timeout" validate:"min=1s"`
	CORSAllowedOrigins []string      `koanf:"cors_allowed_origins"`
	MaxOpenRuns        int           `koanf:"max_open_runs" validate:"min=1"`
}

// Database has three logins. Admin runs migrations only. App is subject to row-level security. System crosses tenants for
// claiming, timers, the outbox and retention.
type Database struct {
	Host            string        `koanf:"host" validate:"required"`
	Port            int           `koanf:"port" validate:"min=1,max=65535"`
	Name            string        `koanf:"name" validate:"required"`
	SSLMode         string        `koanf:"ssl_mode" validate:"required"`
	AdminUser       string        `koanf:"admin_user"`
	AdminPassword   string        `koanf:"admin_password"`
	AppPassword     string        `koanf:"app_password" validate:"required"`
	SystemPassword  string        `koanf:"system_password" validate:"required"`
	MaxOpenConns    int32         `koanf:"max_open_conns" validate:"min=1,max=500"`
	SystemMaxConns  int32         `koanf:"system_max_conns" validate:"min=1,max=100"`
	MaxIdleConns    int32         `koanf:"max_idle_conns" validate:"min=0"`
	ConnMaxLifetime time.Duration `koanf:"conn_max_lifetime" validate:"min=1s"`
	ConnMaxIdleTime time.Duration `koanf:"conn_max_idle_time" validate:"min=1s"`
}

const (
	AppRole    = "durable_app"
	SystemRole = "durable_system"
)

// DSN builds a connection string. url.UserPassword escapes every character correctly, including spaces.
func (d Database) DSN(user, password string) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, password),
		Host:     net.JoinHostPort(d.Host, strconv.Itoa(d.Port)),
		Path:     d.Name,
		RawQuery: url.Values{"sslmode": {d.SSLMode}}.Encode(),
	}
	return u.String()
}

type Redis struct {
	Address string `koanf:"address" validate:"required"`
}

type Auth struct {
	Provider       string `koanf:"provider" validate:"oneof=local clerk"`
	ClerkSecretKey string `koanf:"clerk_secret_key"`
	LocalSecret    string `koanf:"local_secret"`
}

type RateLimit struct {
	PerSecond float64 `koanf:"per_second" validate:"gt=0"`
	Burst     int     `koanf:"burst" validate:"min=1"`
}

type Worker struct {
	ID            string        `koanf:"id"`
	Queue         string        `koanf:"queue" validate:"required"`
	Slots         int           `koanf:"slots" validate:"min=1,max=1000"`
	Versions      []int         `koanf:"versions"` // empty means every version in the binary
	Lease         time.Duration `koanf:"lease" validate:"min=50ms"`
	Heartbeat     time.Duration `koanf:"heartbeat" validate:"min=10ms"`
	PollMin       time.Duration `koanf:"poll_min" validate:"min=1ms"`
	PollMax       time.Duration `koanf:"poll_max" validate:"min=1ms"`
	SnapshotEvery int           `koanf:"snapshot_every" validate:"min=0"` // 0 turns snapshots off
}

type Scheduler struct {
	Interval      time.Duration `koanf:"interval" validate:"min=1ms"`
	BatchSize     int           `koanf:"batch_size" validate:"min=1,max=5000"`
	MaxRecoveries int           `koanf:"max_recoveries" validate:"min=1"`
}

type Storage struct {
	Endpoint    string `koanf:"endpoint"`
	Region      string `koanf:"region"`
	Bucket      string `koanf:"bucket"`
	AccessKey   string `koanf:"access_key"`
	SecretKey   string `koanf:"secret_key"`
	InlineLimit int    `koanf:"inline_limit" validate:"min=256"`
}

type LLM struct {
	Provider      string        `koanf:"provider" validate:"oneof=fake anthropic"`
	Model         string        `koanf:"model" validate:"required"`
	MaxTokens     int64         `koanf:"max_tokens" validate:"min=1"`
	Timeout       time.Duration `koanf:"timeout" validate:"min=1s"`
	RunTokenCap   int64         `koanf:"run_token_cap" validate:"min=1"`
	RunCostMicros int64         `koanf:"run_cost_micros" validate:"min=1"` // millionths of a US dollar
	InputPrice    float64       `koanf:"input_price" validate:"gt=0"`      // US dollars per million tokens
	OutputPrice   float64       `koanf:"output_price" validate:"gt=0"`
	FakeDelay     time.Duration `koanf:"fake_delay"`
}

// Services holds the addresses of external systems.
type Services struct {
	BankURL         string        `koanf:"bank_url"`
	OCRURL          string        `koanf:"ocr_url"`
	AccountingURL   string        `koanf:"accounting_url"`
	NotifyURL       string        `koanf:"notify_url"`
	Timeout         time.Duration `koanf:"timeout" validate:"min=10ms"`
	ApprovalTimeout time.Duration `koanf:"approval_timeout" validate:"min=1ms"`
}

type Retention struct {
	Journal      time.Duration `koanf:"journal" validate:"min=1h"`
	Operational  time.Duration `koanf:"operational" validate:"min=1h"`
	Effects      time.Duration `koanf:"effects" validate:"min=1h"`
	RedactFields []string      `koanf:"redact_fields"`
}

type Telemetry struct {
	OTLPEndpoint string  `koanf:"otlp_endpoint"` // empty turns trace export off
	SampleRatio  float64 `koanf:"sample_ratio" validate:"min=0,max=1"`
}

// Default returns settings that suit local development. Secrets have no defaults.
func Default() *Config {
	const day = 24 * time.Hour
	return &Config{
		Env: "local",
		Log: Log{Level: "info", Format: "json"},
		Server: Server{
			Port: 8080, MetricsPort: 9090, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second,
			IdleTimeout: time.Minute, ShutdownTimeout: 25 * time.Second, MaxOpenRuns: 500_000,
		},
		Database: Database{
			Host: "localhost", Port: 5432, Name: "durable", SSLMode: "disable", AdminUser: "postgres",
			MaxOpenConns: 20, SystemMaxConns: 5, MaxIdleConns: 5, ConnMaxLifetime: time.Hour, ConnMaxIdleTime: 5 * time.Minute,
		},
		Redis:     Redis{Address: "localhost:6379"},
		Auth:      Auth{Provider: "local"},
		RateLimit: RateLimit{PerSecond: 200, Burst: 400},
		Worker: Worker{
			Queue: "default", Slots: 32, Lease: 30 * time.Second, Heartbeat: 10 * time.Second,
			PollMin: 100 * time.Millisecond, PollMax: time.Second, SnapshotEvery: 50,
		},
		Scheduler: Scheduler{Interval: 200 * time.Millisecond, BatchSize: 500, MaxRecoveries: 10},
		Storage:   Storage{Region: "us-east-1", Bucket: "durable", InlineLimit: 8 << 10},
		LLM: LLM{
			Provider: "fake", Model: "claude-opus-5-6", MaxTokens: 4096, Timeout: 2 * time.Minute,
			RunTokenCap: 40_000, RunCostMicros: 500_000, InputPrice: 4, OutputPrice: 20,
		},
		Services: Services{Timeout: 10 * time.Second, ApprovalTimeout: day},
		Retention: Retention{
			Journal: 90 * day, Operational: 7 * day, Effects: 400 * day,
			RedactFields: []string{"beneficiary_ref", "account_suffix", "restaurant_name"},
		},
		Telemetry: Telemetry{SampleRatio: 0.05},
	}
}

// Load reads the environment on top of the defaults and validates the result.
func Load() (*Config, error) {
	k := koanf.New(".")
	provider := env.Provider(".", env.Opt{
		Prefix: envPrefix,
		TransformFunc: func(key, value string) (string, any) {
			key = strings.ToLower(strings.TrimPrefix(key, envPrefix))
			key = strings.ReplaceAll(key, "__", ".")
			switch key {
			case "worker.versions", "server.cors_allowed_origins", "retention.redact_fields":
				return key, strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' })
			}
			return key, value
		},
	})
	if err := k.Load(provider, nil); err != nil {
		return nil, fmt.Errorf("read environment: %w", err)
	}
	cfg := Default()
	if err := k.Unmarshal("", cfg); err != nil {
		return nil, fmt.Errorf("parse configuration: %w", err)
	}
	return cfg, cfg.Validate()
}

// Validate reports every setting problem at startup.
func (c *Config) Validate() error {
	var problems []error
	if err := validator.New().Struct(c); err != nil {
		problems = append(problems, err)
	}
	if _, _, err := net.SplitHostPort(c.Redis.Address); err != nil || strings.Contains(c.Redis.Address, "://") {
		problems = append(problems, fmt.Errorf("redis address %q must be host:port without a scheme", c.Redis.Address))
	}
	if c.Worker.Heartbeat*2 > c.Worker.Lease {
		problems = append(problems, errors.New("worker heartbeat must be at most half of the lease"))
	}
	if c.Worker.PollMin > c.Worker.PollMax {
		problems = append(problems, errors.New("worker poll_min must not exceed poll_max"))
	}
	switch c.Auth.Provider {
	case "local":
		if c.Env == EnvProduction {
			problems = append(problems, errors.New("the local token issuer must not be used in production"))
		}
		if len(c.Auth.LocalSecret) < 32 {
			problems = append(problems, errors.New("auth local_secret must have at least 32 characters"))
		}
	case "clerk":
		if c.Auth.ClerkSecretKey == "" {
			problems = append(problems, errors.New("auth clerk_secret_key is required for the clerk provider"))
		}
	}
	return errors.Join(problems...)
}
