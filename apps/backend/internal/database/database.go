// Package database opens PostgreSQL pools and applies migrations.
package database

import (
	"context"
	"fmt"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"durable-agent-workflows/apps/backend/internal/config"
)

const pingTimeout = 10 * time.Second

// Database holds one pool per role.
type Database struct {
	App    *pgxpool.Pool // subject to row-level security
	System *pgxpool.Pool // crosses tenants
}

// New connects both pools.
func New(ctx context.Context, cfg *config.Config) (*Database, error) {
	app, err := open(ctx, cfg.Database, config.AppRole, cfg.Database.AppPassword, cfg.Database.MaxOpenConns)
	if err != nil {
		return nil, err
	}
	system, err := open(ctx, cfg.Database, config.SystemRole, cfg.Database.SystemPassword, cfg.Database.SystemMaxConns)
	if err != nil {
		app.Close()
		return nil, err
	}
	return &Database{App: app, System: system}, nil
}

// PoolConfig turns settings into a pool configuration.
func PoolConfig(cfg config.Database, user, password string, maxConns int32) (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig(cfg.DSN(user, password))
	if err != nil {
		return nil, fmt.Errorf("parse pool config: %w", err)
	}
	pc.MaxConns = maxConns
	pc.MinIdleConns = min(cfg.MaxIdleConns, maxConns)
	pc.MaxConnLifetime = cfg.ConnMaxLifetime
	pc.MaxConnLifetimeJitter = cfg.ConnMaxLifetime / 10
	pc.MaxConnIdleTime = cfg.ConnMaxIdleTime
	pc.PingTimeout = 2 * time.Second
	pc.ConnConfig.ConnectTimeout = 5 * time.Second
	pc.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithTrimSQLInSpanName())
	pc.ConnConfig.RuntimeParams["application_name"] = user
	pc.ConnConfig.RuntimeParams["statement_timeout"] = "30000"
	pc.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "30000"
	return pc, nil
}

func open(ctx context.Context, cfg config.Database, user, password string, maxConns int32) (*pgxpool.Pool, error) {
	pc, err := PoolConfig(cfg, user, password, maxConns)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect as %s: %w", user, err)
	}
	return pool, nil
}

// Close closes both pools.
func (db *Database) Close() {
	db.App.Close()
	db.System.Close()
}

// InTenant runs fn in a transaction that row-level security limits to one tenant.
func (db *Database) InTenant(ctx context.Context, tenant string, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, db.App, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenant); err != nil {
			return err
		}
		return fn(tx)
	})
}
