package database

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"log/slog"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	pgxdecimal "github.com/jackc/pgx-shopspring-decimal"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/suslovk/async-rates-service/internal/config"
	"go.uber.org/fx"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// Module wires database pool and lifecycle.
var Module = fx.Options(
	fx.Provide(NewPool),
	fx.Invoke(registerHooks),
)

// NewPool connects to PostgreSQL. Does NOT run migrations.
func NewPool(cfg *config.Config, logger *slog.Logger) (*pgxpool.Pool, error) {
	pool, err := ConnectPool(cfg)
	if err != nil {
		return nil, err
	}

	logger.Info("database initialized",
		slog.String("postgres_host", cfg.PostgresHost),
		slog.Int("postgres_port", cfg.PostgresPort),
	)
	return pool, nil
}

// ConnectPool creates and pings a pgxpool. No migrations are applied.
func ConnectPool(cfg *config.Config) (*pgxpool.Pool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cfg.DBConnectTimeout)
	defer cancel()

	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseConnectionString)
	if err != nil {
		return nil, fmt.Errorf("parse pool config: %w", err)
	}
	poolCfg.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		pgxdecimal.Register(conn.TypeMap())
		return nil
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}

	return pool, nil
}

// Migrate runs application SQL migrations and River queue migrations.
func Migrate(ctx context.Context, pool *pgxpool.Pool, connString string, logger *slog.Logger) error {
	if err := applyMigrations(connString, logger); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}

	if err := applyRiverMigrations(ctx, pool); err != nil {
		return fmt.Errorf("river migrations: %w", err)
	}

	return nil
}

func registerHooks(lc fx.Lifecycle, pool *pgxpool.Pool, logger *slog.Logger) {
	lc.Append(fx.Hook{
		OnStop: func(_ context.Context) error {
			pool.Close()
			logger.Info("database pool closed", slog.String("component", "database"))
			return nil
		},
	})
}

func applyMigrations(connString string, logger *slog.Logger) error {
	src, err := iofs.New(migrationFS, "migrations")
	if err != nil {
		return fmt.Errorf("load migration source: %w", err)
	}

	m, err := migrate.NewWithSourceInstance("iofs", src, connString)
	if err != nil {
		return fmt.Errorf("init migrator: %w", err)
	}
	defer func() {
		srcErr, dbErr := m.Close()
		if srcErr != nil {
			logger.Warn("close migration source", slog.Any("error", srcErr))
		}
		if dbErr != nil {
			logger.Warn("close migration db", slog.Any("error", dbErr))
		}
	}()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("run migrations: %w", err)
	}
	return nil
}

func applyRiverMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		return fmt.Errorf("init river migrator: %w", err)
	}
	_, err = migrator.Migrate(ctx, rivermigrate.DirectionUp, &rivermigrate.MigrateOpts{})
	if err != nil {
		return fmt.Errorf("run river migrations: %w", err)
	}
	return nil
}
