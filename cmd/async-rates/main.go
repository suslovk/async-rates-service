package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/database"
	"github.com/suslovk/async-rates-service/internal/grpcapi"
	"github.com/suslovk/async-rates-service/internal/logging"
	"github.com/suslovk/async-rates-service/internal/provider"
	"github.com/suslovk/async-rates-service/internal/repository"
	"github.com/suslovk/async-rates-service/internal/riverjobs"
	"github.com/suslovk/async-rates-service/internal/rates"
	"go.uber.org/fx"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: async-rates <command>\ncommands: serve, migrate\n")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "serve":
		runServe()
	case "migrate":
		if err := runMigrate(); err != nil {
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %q\n", os.Args[1])
		os.Exit(1)
	}
}

// bootstrapLogger is used before config-driven logging is available.
var bootstrapLogger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
	Level: slog.LevelWarn,
}))

func runServe() {
	cfg, err := config.Load()
	if err != nil {
		bootstrapLogger.Error("load config", slog.Any("error", err))
		os.Exit(1)
	}

	app := fx.New(
		fx.StopTimeout(cfg.ShutdownTimeout),
		fx.Supply(cfg),
		fx.Provide(logging.New),
		database.Module,
		fx.Provide(provider.NewClient),
		fx.Provide(provider.NewCoalescer),
		fx.Provide(func(cp *provider.Coalescer) riverjobs.RateProvider { return cp }),
		fx.Invoke(registerCoalescerLifecycle),
		fx.Provide(repository.NewQueries),
		fx.Provide(func(q *repository.Queries) riverjobs.RateStore { return q }),
		riverjobs.Module,
		fx.Provide(fx.Annotate(riverjobs.NewFetchRateEnqueuer, fx.As(new(repository.JobEnqueuer)))),
		fx.Provide(fx.Annotate(repository.NewStore, fx.As(new(rates.Store)))),
		fx.Provide(rates.New),
		fx.Provide(func(s *rates.Service) grpcapi.RateService { return s }),
		grpcapi.Module,
	)

	app.Run()
}

func registerCoalescerLifecycle(lc fx.Lifecycle, cp *provider.Coalescer) {
	lc.Append(fx.Hook{
		OnStop: func(_ context.Context) error {
			cp.Stop()
			return nil
		},
	})
}

func runMigrate() error {
	cfg, err := config.Load()
	if err != nil {
		bootstrapLogger.Error("load config", slog.Any("error", err))
		return err
	}

	logger := logging.New(cfg)

	pool, err := database.ConnectPool(cfg)
	if err != nil {
		logger.Error("connect to database", slog.Any("error", err))
		return err
	}
	defer pool.Close()

	if err := database.Migrate(context.Background(), pool, cfg.DatabaseConnectionString, logger); err != nil {
		logger.Error("run migrations", slog.Any("error", err))
		return err
	}

	logger.Info("migrations applied successfully")
	return nil
}
