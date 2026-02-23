package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/suslovk/async-rates-service/internal/model"

	"github.com/google/uuid"
)

var (
	// ErrInvalidRateID is returned for malformed rate id.
	ErrInvalidRateID = errors.New("invalid rate id")
	// ErrInvalidIdempotencyKey is returned for malformed idempotency key.
	ErrInvalidIdempotencyKey = errors.New("invalid idempotency key")
)

// Store abstracts persistence for the rate service.
type Store interface {
	EnqueueRate(ctx context.Context, from, to, idempotencyKey string) (model.Rate, bool, error)
	GetRateByID(ctx context.Context, id string) (model.Rate, error)
	GetLatestRate(ctx context.Context, from, to string) (model.Rate, error)
}

// Service coordinates rate update flows.
type Service struct {
	store  Store
	logger *slog.Logger
}

// New creates rate service.
func New(store Store, logger *slog.Logger) *Service {
	return &Service{
		store:  store,
		logger: logger,
	}
}

// EnqueueRate creates a new asynchronous rate fetch job.
func (s *Service) EnqueueRate(ctx context.Context, from, to, idempotencyKey string) (model.EnqueueResult, error) {
	trimmedKey := strings.TrimSpace(idempotencyKey)
	if trimmedKey == "" {
		return model.EnqueueResult{}, fmt.Errorf("%w: key must not be empty", ErrInvalidIdempotencyKey)
	}
	if len(trimmedKey) > 255 {
		return model.EnqueueResult{}, fmt.Errorf("%w: key is too long", ErrInvalidIdempotencyKey)
	}

	rate, replayed, err := s.store.EnqueueRate(ctx, from, to, trimmedKey)
	if err != nil {
		if errors.Is(err, model.ErrIdempotencyConflict) {
			return model.EnqueueResult{}, model.ErrIdempotencyConflict
		}
		return model.EnqueueResult{}, fmt.Errorf("enqueue rate: %w", err)
	}

	if replayed {
		s.logger.Info("rate replayed",
			slog.String("rate_id", rate.ID),
			slog.String("status", string(rate.Status)),
		)
	} else {
		s.logger.Info("rate enqueued",
			slog.String("rate_id", rate.ID),
			slog.String("from", rate.From),
			slog.String("to", rate.To),
		)
	}

	return model.EnqueueResult{Rate: rate, Replayed: replayed}, nil
}

// GetRateByID returns rate state and result by ID.
func (s *Service) GetRateByID(ctx context.Context, rateID string) (model.Rate, error) {
	normalizedID := strings.TrimSpace(rateID)
	if _, err := uuid.Parse(normalizedID); err != nil {
		return model.Rate{}, ErrInvalidRateID
	}

	rate, err := s.store.GetRateByID(ctx, normalizedID)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) {
			return model.Rate{}, model.ErrNotFound
		}
		return model.Rate{}, err
	}
	return rate, nil
}

// GetLatestRate returns the latest successfully fetched rate for a currency pair.
func (s *Service) GetLatestRate(ctx context.Context, from, to string) (model.Rate, error) {
	rate, err := s.store.GetLatestRate(ctx, from, to)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) {
			return model.Rate{}, model.ErrNotFound
		}
		return model.Rate{}, err
	}
	return rate, nil
}
