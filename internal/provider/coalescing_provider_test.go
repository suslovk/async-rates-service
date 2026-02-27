package provider

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/suslovk/async-rates-service/internal/model"
)

// --- fake upstream ---

type callRecord struct {
	from, to string
}

type fakeUpstream struct {
	mu      sync.Mutex
	calls   []callRecord
	result  model.RateResult
	err     error
	delay   time.Duration
	callCnt atomic.Int64
}

func (f *fakeUpstream) GetRate(_ context.Context, from, to string) (model.RateResult, error) {
	f.callCnt.Add(1)
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	f.mu.Lock()
	f.calls = append(f.calls, callRecord{from, to})
	f.mu.Unlock()
	return f.result, f.err
}

func (f *fakeUpstream) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestCoalescer(upstream Provider, window time.Duration) *Coalescer {
	return &Coalescer{
		upstream: upstream,
		window:   window,
		logger:   discardLogger(),
		batches:  make(map[string]*batch),
	}
}

func TestCoalescing_SingleRequest(t *testing.T) {
	t.Parallel()

	val := decimal.NewFromFloat(0.92)
	ts := time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC)
	upstream := &fakeUpstream{
		result: model.RateResult{Rate: val, UpdatedAt: ts},
	}
	c := newTestCoalescer(upstream, 50*time.Millisecond)

	result, err := c.GetRate(context.Background(), "EUR", "USD")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.Rate.Equal(val) {
		t.Fatalf("rate = %s, want %s", result.Rate, val)
	}
	if !result.UpdatedAt.Equal(ts) {
		t.Fatalf("updated_at = %v, want %v", result.UpdatedAt, ts)
	}
	if upstream.callCount() != 1 {
		t.Fatalf("upstream calls = %d, want 1", upstream.callCount())
	}
}

func TestCoalescing_MultipleSamePair_OneUpstreamCall(t *testing.T) {
	t.Parallel()

	val := decimal.NewFromFloat(0.92)
	upstream := &fakeUpstream{
		result: model.RateResult{Rate: val, UpdatedAt: time.Now().UTC()},
	}
	c := newTestCoalescer(upstream, 100*time.Millisecond)

	const n = 10
	var wg sync.WaitGroup
	results := make([]model.RateResult, n)
	errs := make([]error, n)

	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = c.GetRate(context.Background(), "EUR", "USD")
		}(i)
	}

	wg.Wait()

	for i := range n {
		if errs[i] != nil {
			t.Fatalf("waiter %d: unexpected error: %v", i, errs[i])
		}
		if !results[i].Rate.Equal(val) {
			t.Fatalf("waiter %d: rate = %s, want %s", i, results[i].Rate, val)
		}
	}

	if upstream.callCount() != 1 {
		t.Fatalf("upstream calls = %d, want 1", upstream.callCount())
	}
}

func TestCoalescing_DifferentPairs_SeparateCalls(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{
		result: model.RateResult{
			Rate:      decimal.NewFromFloat(1.0),
			UpdatedAt: time.Now().UTC(),
		},
	}
	c := newTestCoalescer(upstream, 50*time.Millisecond)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		_, _ = c.GetRate(context.Background(), "EUR", "USD")
	}()
	go func() {
		defer wg.Done()
		_, _ = c.GetRate(context.Background(), "EUR", "MXN")
	}()

	wg.Wait()

	if upstream.callCount() != 2 {
		t.Fatalf("upstream calls = %d, want 2", upstream.callCount())
	}
}

func TestCoalescing_UpstreamError_AllWaitersGetError(t *testing.T) {
	t.Parallel()

	upstreamErr := errors.New("api down")
	upstream := &fakeUpstream{
		result: model.RateResult{Retryable: true},
		err:    upstreamErr,
	}
	c := newTestCoalescer(upstream, 50*time.Millisecond)

	const n = 5
	var wg sync.WaitGroup
	results := make([]model.RateResult, n)
	errs := make([]error, n)

	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = c.GetRate(context.Background(), "EUR", "USD")
		}(i)
	}

	wg.Wait()

	for i := range n {
		if !errors.Is(errs[i], upstreamErr) {
			t.Fatalf("waiter %d: err = %v, want %v", i, errs[i], upstreamErr)
		}
		if !results[i].Retryable {
			t.Fatalf("waiter %d: expected Retryable=true", i)
		}
	}

	if upstream.callCount() != 1 {
		t.Fatalf("upstream calls = %d, want 1", upstream.callCount())
	}
}

func TestCoalescing_ContextCancellation(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{
		result: model.RateResult{
			Rate:      decimal.NewFromFloat(0.92),
			UpdatedAt: time.Now().UTC(),
		},
		delay: 200 * time.Millisecond, // slow upstream so we can cancel before it resolves
	}
	// Use a long window so the batch won't flush until after the context is cancelled
	c := newTestCoalescer(upstream, 500*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	result, err := c.GetRate(ctx, "EUR", "USD")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if !result.Retryable {
		t.Fatal("expected Retryable=true on context cancellation")
	}

	// The batch should still flush and the upstream should eventually be called.
	// Wait for it to complete.
	time.Sleep(700 * time.Millisecond)
	if upstream.callCount() != 1 {
		t.Fatalf("upstream should still be called once, got %d", upstream.callCount())
	}
}

func TestCoalescing_Stop_FlushesPending(t *testing.T) {
	t.Parallel()

	val := decimal.NewFromFloat(0.92)
	upstream := &fakeUpstream{
		result: model.RateResult{Rate: val, UpdatedAt: time.Now().UTC()},
	}
	// Use a very long window that won't fire naturally
	c := newTestCoalescer(upstream, 10*time.Second)

	var wg sync.WaitGroup
	var result model.RateResult
	var err error

	wg.Add(1)
	go func() {
		defer wg.Done()
		result, err = c.GetRate(context.Background(), "EUR", "USD")
	}()

	// Give goroutine time to register as waiter
	time.Sleep(50 * time.Millisecond)

	// Stop should flush immediately
	c.Stop()
	wg.Wait()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.Rate.Equal(val) {
		t.Fatalf("rate = %s, want %s", result.Rate, val)
	}
}

func TestCoalescing_AfterStop_BypassesCoalescing(t *testing.T) {
	t.Parallel()

	val := decimal.NewFromFloat(0.92)
	upstream := &fakeUpstream{
		result: model.RateResult{Rate: val, UpdatedAt: time.Now().UTC()},
	}
	c := newTestCoalescer(upstream, 10*time.Second)
	c.Stop()

	// After stop, calls should go directly to upstream
	result, err := c.GetRate(context.Background(), "EUR", "USD")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.Rate.Equal(val) {
		t.Fatalf("rate = %s, want %s", result.Rate, val)
	}
}

func TestCoalescing_SequentialBatches(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{
		result: model.RateResult{
			Rate:      decimal.NewFromFloat(0.92),
			UpdatedAt: time.Now().UTC(),
		},
	}
	c := newTestCoalescer(upstream, 50*time.Millisecond)

	// First batch
	_, err := c.GetRate(context.Background(), "EUR", "USD")
	if err != nil {
		t.Fatalf("batch 1: unexpected error: %v", err)
	}

	// Second batch (after first has flushed)
	_, err = c.GetRate(context.Background(), "EUR", "USD")
	if err != nil {
		t.Fatalf("batch 2: unexpected error: %v", err)
	}

	if upstream.callCount() != 2 {
		t.Fatalf("upstream calls = %d, want 2 (one per batch)", upstream.callCount())
	}
}
