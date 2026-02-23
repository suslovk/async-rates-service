package riverjobs

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/suslovk/async-rates-service/internal/config"
	"go.uber.org/fx"
)

// Module wires the River job queue.
var Module = fx.Options(
	fx.Provide(NewRiverClient),
	fx.Invoke(registerLifecycle),
)

// NewRiverClient creates a configured River client with registered workers.
func NewRiverClient(pool *pgxpool.Pool, cfg *config.Config, prov RateProvider, store RateStore, logger *slog.Logger) (*river.Client[pgx.Tx], error) {
	workers := river.NewWorkers()
	river.AddWorker(workers, &FetchRateWorker{
		provider: prov,
		store:    store,
		logger:   logger,
	})

	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: cfg.FetchRateMaxWorkers},
		},
		Workers:              workers,
		Logger:               slog.New(logger.Handler()),
		RescueStuckJobsAfter: cfg.RescueStuckJobsAfter,
		FetchPollInterval:    cfg.FetchPollInterval,
	})
	if err != nil {
		return nil, fmt.Errorf("create river client: %w", err)
	}
	return client, nil
}

func registerLifecycle(lc fx.Lifecycle, client *river.Client[pgx.Tx], logger *slog.Logger) {
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			if err := client.Start(context.Background()); err != nil {
				return fmt.Errorf("start river client: %w", err)
			}
			logger.Info("river client started", slog.String("component", "river"))
			return nil
		},
		OnStop: func(ctx context.Context) error {
			if err := client.Stop(ctx); err != nil {
				return fmt.Errorf("stop river client: %w", err)
			}
			logger.Info("river client stopped", slog.String("component", "river"))
			return nil
		},
	})
}
