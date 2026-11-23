package database

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	tern "github.com/jackc/tern/v2/migrate"
	"github.com/rs/zerolog"

	"durable-agent-workflows/apps/backend/internal/config"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrate applies migrations with the admin login and sets the passwords of the two service roles. It runs only from the
// migrate command, never when a service starts.
func Migrate(ctx context.Context, log *zerolog.Logger, cfg *config.Config) error {
	conn, err := pgx.Connect(ctx, cfg.Database.DSN(cfg.Database.AdminUser, cfg.Database.AdminPassword))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	m, err := tern.NewMigrator(ctx, conn, "public.schema_version")
	if err != nil {
		return fmt.Errorf("create migrator: %w", err)
	}
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	if err := m.LoadMigrations(files); err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	from, err := m.GetCurrentVersion(ctx)
	if err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	if err := m.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	for role, password := range map[string]string{
		config.AppRole: cfg.Database.AppPassword, config.SystemRole: cfg.Database.SystemPassword,
	} {
		// ALTER ROLE takes no parameters, so let the server quote the values.
		var stmt string
		err := conn.QueryRow(ctx, `SELECT format('ALTER ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)`, role, password).Scan(&stmt)
		if err != nil {
			return fmt.Errorf("prepare role %s: %w", role, err)
		}
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("set password of role %s", role) // the server error could repeat the password
		}
	}
	log.Info().Int32("from", from).Int("to", len(m.Migrations)).Msg("database schema is up to date")
	return nil
}
