package riverjobs

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/model"
)

// RateProvider abstracts the external FX rate source.
type RateProvider interface {
	GetRate(ctx context.Context, from, to string) (model.RateResult, error)
}

// RateStore abstracts persistence needed by the fetch-rate worker.
type RateStore interface {
	MarkDone(ctx context.Context, rateID string, result model.RateResult) error
	MarkFailed(ctx context.Context, rateID string) error
}

// FetchRateArgs are the arguments for a fetch-rate job.
type FetchRateArgs struct {
	RateID string `json:"rate_id"`
	From   string `json:"from"`
	To     string `json:"to"`
}

// Kind returns the unique job kind identifier.
func (FetchRateArgs) Kind() string { return "fetch_rate" }

// FetchRateWorker processes fetch-rate jobs.
type FetchRateWorker struct {
	river.WorkerDefaults[FetchRateArgs]
	provider RateProvider
	store    RateStore
	logger   *slog.Logger
}

// Work executes a single fetch-rate job.
func (w *FetchRateWorker) Work(ctx context.Context, job *river.Job[FetchRateArgs]) error {
	result, err := w.provider.GetRate(ctx, job.Args.From, job.Args.To)
	if err != nil {
		if !result.Retryable {
			return w.markFailed(ctx, job, err)
		}
		if job.Attempt >= job.MaxAttempts {
			return w.markFailed(ctx, job, err)
		}
		return err
	}

	if err := w.store.MarkDone(ctx, job.Args.RateID, result); err != nil {
		return fmt.Errorf("mark done: %w", err)
	}

	w.logger.Info("rate fetched",
		slog.String("rate_id", job.Args.RateID),
		slog.String("from", job.Args.From),
		slog.String("to", job.Args.To),
		slog.String("rate", result.Rate.String()),
		slog.Time("updated_at", result.UpdatedAt),
	)

	return nil
}

func (w *FetchRateWorker) markFailed(ctx context.Context, job *river.Job[FetchRateArgs], err error) error {
	w.logger.Warn("rate fetch failed",
		slog.String("rate_id", job.Args.RateID),
		slog.String("from", job.Args.From),
		slog.String("to", job.Args.To),
		slog.Int("attempts", job.Attempt),
		slog.Any("error", err),
	)
	if markErr := w.store.MarkFailed(ctx, job.Args.RateID); markErr != nil {
		return fmt.Errorf("mark failed: %w", markErr)
	}
	return nil
}

// FetchRateEnqueuer inserts fetch-rate jobs into a River queue within a transaction.
type FetchRateEnqueuer struct {
	client      *river.Client[pgx.Tx]
	maxAttempts int
}

// NewFetchRateEnqueuer creates a new enqueuer.
func NewFetchRateEnqueuer(client *river.Client[pgx.Tx], cfg *config.Config) *FetchRateEnqueuer {
	return &FetchRateEnqueuer{client: client, maxAttempts: cfg.FetchRateMaxAttempts}
}

// InsertFetchRate enqueues a fetch-rate job inside the given transaction.
func (e *FetchRateEnqueuer) InsertFetchRate(ctx context.Context, tx pgx.Tx, rateID, from, to string) error {
	_, err := e.client.InsertTx(ctx, tx, FetchRateArgs{
		RateID: rateID,
		From:   from,
		To:     to,
	}, &river.InsertOpts{
		MaxAttempts: e.maxAttempts,
	})
	return err
}
