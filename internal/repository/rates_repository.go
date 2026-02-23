package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/suslovk/async-rates-service/internal/model"
)

// JobEnqueuer abstracts job insertion within a transaction.
type JobEnqueuer interface {
	InsertFetchRate(ctx context.Context, tx pgx.Tx, rateID, from, to string) error
}

// Queries provides read/update operations that only need a connection pool.
type Queries struct {
	pool *pgxpool.Pool
}

// NewQueries creates a query-only repository.
func NewQueries(pool *pgxpool.Pool) *Queries {
	return &Queries{pool: pool}
}

// Store extends Queries with job enqueueing for rate creation.
type Store struct {
	*Queries
	enqueuer JobEnqueuer
}

// NewStore creates a full repository with job enqueueing support.
func NewStore(queries *Queries, enqueuer JobEnqueuer) *Store {
	return &Store{Queries: queries, enqueuer: enqueuer}
}

const queryIdempotencyLock = `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`

const queryGetRateByID = `
	SELECT id, from_currency, to_currency, status, value, updated_at
	FROM rates
	WHERE id = $1`

const queryGetRateByIdempotencyKey = `
	SELECT id, from_currency, to_currency, status, value, updated_at
	FROM rates
	WHERE idempotency_key = $1`

const queryGetLatestDone = `
	SELECT id, from_currency, to_currency, status, value, updated_at
	FROM rates
	WHERE from_currency = $1 AND to_currency = $2 AND status = 'DONE' AND updated_at IS NOT NULL
	ORDER BY updated_at DESC
	LIMIT 1`

const queryInsertRate = `
	INSERT INTO rates (id, from_currency, to_currency, status, idempotency_key)
	VALUES ($1, $2, $3, 'PROCESSING', $4)`

const queryMarkDoneRate = `
	UPDATE rates
	SET status = 'DONE', value = $1, updated_at = $2
	WHERE id = $3 AND status = 'PROCESSING'`

const queryMarkFailedRate = `
	UPDATE rates
	SET status = 'FAILED'
	WHERE id = $1 AND status = 'PROCESSING'`

// EnqueueRate inserts a new rate and enqueues a fetch job. Operation is idempotent via idempotencyKey.
func (s *Store) EnqueueRate(ctx context.Context, from, to, idempotencyKey string) (model.Rate, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return model.Rate{}, false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, queryIdempotencyLock, idempotencyKey); err != nil {
		return model.Rate{}, false, fmt.Errorf("acquire idempotency lock: %w", err)
	}

	existing, err := scanRate(tx.QueryRow(ctx, queryGetRateByIdempotencyKey, idempotencyKey))
	if err == nil {
		if existing.From != from || existing.To != to {
			return model.Rate{}, false, model.ErrIdempotencyConflict
		}
		if err := tx.Commit(ctx); err != nil {
			return model.Rate{}, false, fmt.Errorf("commit replay tx: %w", err)
		}
		return existing, true, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return model.Rate{}, false, fmt.Errorf("look up idempotency key: %w", err)
	}

	rate, err := insertRate(ctx, tx, from, to, idempotencyKey)
	if err != nil {
		return model.Rate{}, false, err
	}

	if err := s.enqueuer.InsertFetchRate(ctx, tx, rate.ID, from, to); err != nil {
		return model.Rate{}, false, fmt.Errorf("enqueue fetch rate: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return model.Rate{}, false, fmt.Errorf("commit enqueue tx: %w", err)
	}
	return rate, false, nil
}

// GetRateByID returns a rate by ID.
func (q *Queries) GetRateByID(ctx context.Context, id string) (model.Rate, error) {
	row := q.pool.QueryRow(ctx, queryGetRateByID, id)
	rate, err := scanRate(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Rate{}, model.ErrNotFound
	}
	if err != nil {
		return model.Rate{}, fmt.Errorf("query rate by id: %w", err)
	}
	return rate, nil
}

// GetLatestRate returns the latest successfully fetched rate for a currency pair.
func (q *Queries) GetLatestRate(ctx context.Context, from, to string) (model.Rate, error) {
	row := q.pool.QueryRow(ctx, queryGetLatestDone, from, to)
	rate, err := scanRate(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Rate{}, model.ErrNotFound
	}
	if err != nil {
		return model.Rate{}, fmt.Errorf("query latest done rate: %w", err)
	}
	return rate, nil
}

// MarkDone records a successful fetch.
func (q *Queries) MarkDone(ctx context.Context, rateID string, result model.RateResult) error {
	cmd, err := q.pool.Exec(ctx, queryMarkDoneRate, result.Rate, result.UpdatedAt, rateID)
	if err != nil {
		return fmt.Errorf("update rate done: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return model.ErrNotFound
	}
	return nil
}

// MarkFailed records a terminal failure.
func (q *Queries) MarkFailed(ctx context.Context, rateID string) error {
	cmd, err := q.pool.Exec(ctx, queryMarkFailedRate, rateID)
	if err != nil {
		return fmt.Errorf("update rate failed: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return model.ErrNotFound
	}
	return nil
}

func insertRate(ctx context.Context, tx pgx.Tx, from, to, idempotencyKey string) (model.Rate, error) {
	id := uuid.NewString()
	if _, err := tx.Exec(ctx, queryInsertRate, id, from, to, idempotencyKey); err != nil {
		return model.Rate{}, fmt.Errorf("insert rate: %w", err)
	}
	return model.Rate{
		ID:     id,
		From:   from,
		To:     to,
		Status: model.StatusProcessing,
	}, nil
}

func scanRate(row pgx.Row) (model.Rate, error) {
	var rate model.Rate
	var status string

	err := row.Scan(
		&rate.ID,
		&rate.From,
		&rate.To,
		&status,
		&rate.Value,
		&rate.UpdatedAt,
	)
	if err != nil {
		return model.Rate{}, err
	}

	rate.Status = model.RateStatus(status)
	return rate, nil
}
