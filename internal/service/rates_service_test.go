package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/suslovk/async-rates-service/internal/model"

	"github.com/google/uuid"
)

func TestEnqueueRate_Success(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeStore()
	svc := New(store, logger)

	result, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "key-1")
	if err != nil {
		t.Fatalf("EnqueueRate: %v", err)
	}
	if result.Replayed {
		t.Fatal("expected replayed=false")
	}
	if result.Rate.ID == "" {
		t.Fatal("expected non-empty rate ID")
	}
	if result.Rate.From != "EUR" || result.Rate.To != "MXN" {
		t.Fatalf("from/to = %q/%q, want EUR/MXN", result.Rate.From, result.Rate.To)
	}
}

func TestEnqueueRate_Replay(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeStore()
	svc := New(store, logger)

	// First call creates the rate.
	first, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "key-replay")
	if err != nil {
		t.Fatalf("first EnqueueRate: %v", err)
	}

	// Second call with same key is a replay.
	result, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "key-replay")
	if err != nil {
		t.Fatalf("second EnqueueRate: %v", err)
	}
	if !result.Replayed {
		t.Fatal("expected replayed=true")
	}
	if result.Rate.ID != first.Rate.ID {
		t.Fatalf("replay returned different ID: %q != %q", result.Rate.ID, first.Rate.ID)
	}
}

func TestEnqueueRate_StoreError(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	storeErr := errors.New("db down")
	store := &errorStore{err: storeErr}
	svc := New(store, logger)

	_, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "key-err")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, storeErr) {
		t.Fatalf("expected wrapped store error, got: %v", err)
	}
}

func TestEnqueueRate_IdempotencyConflict(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeStore()
	svc := New(store, logger)

	_, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "key-conflict")
	if err != nil {
		t.Fatalf("first EnqueueRate: %v", err)
	}

	_, err = svc.EnqueueRate(context.Background(), "USD", "MXN", "key-conflict")
	if !errors.Is(err, model.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got: %v", err)
	}
}

func TestEnqueueRate_InvalidKey(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeStore()
	svc := New(store, logger)

	t.Run("empty", func(t *testing.T) {
		_, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "")
		if !errors.Is(err, ErrInvalidIdempotencyKey) {
			t.Fatalf("expected ErrInvalidIdempotencyKey, got: %v", err)
		}
	})

	t.Run("whitespace_only", func(t *testing.T) {
		_, err := svc.EnqueueRate(context.Background(), "EUR", "MXN", "   ")
		if !errors.Is(err, ErrInvalidIdempotencyKey) {
			t.Fatalf("expected ErrInvalidIdempotencyKey, got: %v", err)
		}
	})
}

// --- fakes ---

type fakeStore struct {
	mu    sync.Mutex
	rates map[string]model.Rate
	keys  map[string]string // idempotency_key -> rate_id
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		rates: make(map[string]model.Rate),
		keys:  make(map[string]string),
	}
}

func (s *fakeStore) EnqueueRate(_ context.Context, from, to, idempotencyKey string) (model.Rate, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if existingID, ok := s.keys[idempotencyKey]; ok {
		existing := s.rates[existingID]
		if existing.From != from || existing.To != to {
			return model.Rate{}, false, model.ErrIdempotencyConflict
		}
		return existing, true, nil
	}

	id := uuid.NewString()
	rate := model.Rate{
		ID:     id,
		From:   from,
		To:     to,
		Status: model.StatusProcessing,
	}
	s.rates[id] = rate
	s.keys[idempotencyKey] = id
	return rate, false, nil
}

func (s *fakeStore) GetRateByID(_ context.Context, id string) (model.Rate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rates[id]
	if !ok {
		return model.Rate{}, model.ErrNotFound
	}
	return r, nil
}

func (s *fakeStore) GetLatestRate(_ context.Context, from, to string) (model.Rate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.rates {
		if r.From == from && r.To == to && r.Status == model.StatusDone && r.Value != nil && r.UpdatedAt != nil {
			return r, nil
		}
	}
	return model.Rate{}, model.ErrNotFound
}

type errorStore struct {
	err error
}

func (s *errorStore) EnqueueRate(context.Context, string, string, string) (model.Rate, bool, error) {
	return model.Rate{}, false, s.err
}

func (s *errorStore) GetRateByID(context.Context, string) (model.Rate, error) {
	return model.Rate{}, s.err
}

func (s *errorStore) GetLatestRate(context.Context, string, string) (model.Rate, error) {
	return model.Rate{}, s.err
}
