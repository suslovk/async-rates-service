package riverjobs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/shopspring/decimal"
	"github.com/suslovk/async-rates-service/internal/model"
)

// --- fakes ---

type fakeProvider struct {
	result model.RateResult
	err    error
}

func (p *fakeProvider) GetRate(_ context.Context, _, _ string) (model.RateResult, error) {
	return p.result, p.err
}

type fakeStore struct {
	doneCalled bool
	doneRateID string
	doneResult model.RateResult
	doneErr    error

	failedCalled bool
	failedRateID string
	failedErr    error
}

func (s *fakeStore) MarkDone(_ context.Context, rateID string, result model.RateResult) error {
	s.doneCalled = true
	s.doneRateID = rateID
	s.doneResult = result
	return s.doneErr
}

func (s *fakeStore) MarkFailed(_ context.Context, rateID string) error {
	s.failedCalled = true
	s.failedRateID = rateID
	return s.failedErr
}

func newTestWorker(prov RateProvider, store RateStore) *FetchRateWorker {
	return &FetchRateWorker{
		provider: prov,
		store:    store,
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func newJob(args FetchRateArgs, attempt, maxAttempts int) *river.Job[FetchRateArgs] {
	return &river.Job[FetchRateArgs]{
		JobRow: &rivertype.JobRow{
			Attempt:     attempt,
			MaxAttempts: maxAttempts,
		},
		Args: args,
	}
}

// --- tests ---

func TestFetchRateWorker_Success(t *testing.T) {
	t.Parallel()

	val := decimal.NewFromFloat(18.5)
	ts := time.Date(2025, 3, 15, 12, 0, 0, 0, time.UTC)
	prov := &fakeProvider{result: model.RateResult{Rate: val, UpdatedAt: ts}}
	store := &fakeStore{}
	w := newTestWorker(prov, store)

	job := newJob(FetchRateArgs{RateID: "rate-1", From: "EUR", To: "MXN"}, 1, 3)

	err := w.Work(context.Background(), job)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !store.doneCalled {
		t.Fatal("expected MarkDone to be called")
	}
	if store.doneRateID != "rate-1" {
		t.Fatalf("MarkDone rate_id = %q, want rate-1", store.doneRateID)
	}
	if !store.doneResult.Rate.Equal(val) {
		t.Fatalf("MarkDone rate = %s, want %s", store.doneResult.Rate, val)
	}
	if store.failedCalled {
		t.Fatal("MarkFailed should not be called on success")
	}
}

func TestFetchRateWorker_RetryableError_NotLastAttempt(t *testing.T) {
	t.Parallel()

	prov := &fakeProvider{
		result: model.RateResult{Retryable: true},
		err:    errors.New("timeout"),
	}
	store := &fakeStore{}
	w := newTestWorker(prov, store)

	job := newJob(FetchRateArgs{RateID: "rate-2", From: "EUR", To: "MXN"}, 1, 3)

	err := w.Work(context.Background(), job)
	if err == nil {
		t.Fatal("expected error to be returned for retry")
	}
	if store.doneCalled {
		t.Fatal("MarkDone should not be called")
	}
	if store.failedCalled {
		t.Fatal("MarkFailed should not be called before last attempt")
	}
}

func TestFetchRateWorker_RetryableError_LastAttempt(t *testing.T) {
	t.Parallel()

	prov := &fakeProvider{
		result: model.RateResult{Retryable: true},
		err:    errors.New("timeout"),
	}
	store := &fakeStore{}
	w := newTestWorker(prov, store)

	job := newJob(FetchRateArgs{RateID: "rate-3", From: "EUR", To: "MXN"}, 3, 3)

	err := w.Work(context.Background(), job)
	if err != nil {
		t.Fatalf("expected nil on last attempt (MarkFailed called), got: %v", err)
	}
	if store.doneCalled {
		t.Fatal("MarkDone should not be called on failure")
	}
	if !store.failedCalled {
		t.Fatal("expected MarkFailed to be called on last attempt")
	}
	if store.failedRateID != "rate-3" {
		t.Fatalf("MarkFailed rate_id = %q, want rate-3", store.failedRateID)
	}
}

func TestFetchRateWorker_NonRetryableError_MarksFailedImmediately(t *testing.T) {
	t.Parallel()

	prov := &fakeProvider{
		result: model.RateResult{Retryable: false},
		err:    errors.New("bad request"),
	}
	store := &fakeStore{}
	w := newTestWorker(prov, store)

	// attempt 1 of 3 — should still mark failed immediately, not retry
	job := newJob(FetchRateArgs{RateID: "rate-6", From: "EUR", To: "MXN"}, 1, 3)

	err := w.Work(context.Background(), job)
	if err != nil {
		t.Fatalf("expected nil (MarkFailed called), got: %v", err)
	}
	if store.doneCalled {
		t.Fatal("MarkDone should not be called on failure")
	}
	if !store.failedCalled {
		t.Fatal("expected MarkFailed to be called immediately for non-retryable error")
	}
	if store.failedRateID != "rate-6" {
		t.Fatalf("MarkFailed rate_id = %q, want rate-6", store.failedRateID)
	}
}

func TestFetchRateWorker_MarkDoneError(t *testing.T) {
	t.Parallel()

	val := decimal.NewFromFloat(18.5)
	ts := time.Now().UTC()
	prov := &fakeProvider{result: model.RateResult{Rate: val, UpdatedAt: ts}}
	store := &fakeStore{doneErr: errors.New("db error")}
	w := newTestWorker(prov, store)

	job := newJob(FetchRateArgs{RateID: "rate-4", From: "EUR", To: "MXN"}, 1, 3)

	err := w.Work(context.Background(), job)
	if err == nil {
		t.Fatal("expected error from MarkDone to propagate")
	}
	if !errors.Is(err, store.doneErr) {
		t.Fatalf("expected wrapped db error, got: %v", err)
	}
}

func TestFetchRateWorker_MarkFailedError(t *testing.T) {
	t.Parallel()

	prov := &fakeProvider{
		result: model.RateResult{Retryable: true},
		err:    errors.New("timeout"),
	}
	store := &fakeStore{failedErr: errors.New("db error")}
	w := newTestWorker(prov, store)

	job := newJob(FetchRateArgs{RateID: "rate-5", From: "EUR", To: "MXN"}, 3, 3)

	err := w.Work(context.Background(), job)
	if err == nil {
		t.Fatal("expected error from MarkFailed to propagate")
	}
	if !errors.Is(err, store.failedErr) {
		t.Fatalf("expected wrapped db error, got: %v", err)
	}
}
