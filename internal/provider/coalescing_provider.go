package provider

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/model"
)

type coalescedResult struct {
	result model.RateResult
	err    error
}

type batch struct {
	waiters []chan coalescedResult
	timer   *time.Timer
	from    string
	to      string
}

// Coalescer wraps an upstream RateProvider and coalesces concurrent
// requests for the same currency pair within a configurable time window into a
// single upstream call.
type Coalescer struct {
	upstream Provider
	window   time.Duration
	logger   *slog.Logger

	mu      sync.Mutex
	batches map[string]*batch
	stopped bool
}

// Provider abstracts the external FX rate source.
type Provider interface {
	GetRate(ctx context.Context, from, to string) (model.RateResult, error)
}

// NewCoalescer creates a coalescing wrapper around the given upstream provider.
func NewCoalescer(upstream *Client, cfg *config.Config, logger *slog.Logger) *Coalescer {
	return &Coalescer{
		upstream: upstream,
		window:   cfg.CoalesceWindow,
		logger:   logger,
		batches:  make(map[string]*batch),
	}
}

// GetRate returns the exchange rate for the given currency pair. Concurrent
// calls for the same pair within the coalescing window share a single upstream
// request.
func (c *Coalescer) GetRate(ctx context.Context, from, to string) (model.RateResult, error) {
	key := from + "/" + to
	ch := make(chan coalescedResult, 1)

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return c.upstream.GetRate(ctx, from, to)
	}

	b, exists := c.batches[key]
	if exists {
		b.waiters = append(b.waiters, ch)
		c.mu.Unlock()
	} else {
		b = &batch{
			waiters: []chan coalescedResult{ch},
			from:    from,
			to:      to,
		}
		c.batches[key] = b
		b.timer = time.AfterFunc(c.window, func() {
			c.flush(key)
		})
		c.mu.Unlock()
	}

	select {
	case r := <-ch:
		return r.result, r.err
	case <-ctx.Done():
		return model.RateResult{Retryable: true}, ctx.Err()
	}
}

// flush performs the upstream call and fans the result out to all waiters.
func (c *Coalescer) flush(key string) {
	c.mu.Lock()
	b, ok := c.batches[key]
	if !ok {
		c.mu.Unlock()
		return
	}
	waiters := b.waiters
	delete(c.batches, key)
	c.mu.Unlock()

	c.logger.Info("coalescing flush",
		slog.String("pair", key),
		slog.Int("waiters", len(waiters)),
	)

	result, err := c.upstream.GetRate(context.Background(), b.from, b.to)

	r := coalescedResult{result: result, err: err}
	for _, ch := range waiters {
		ch <- r
	}
}

// Stop flushes all pending batches immediately. It should be called on
// application shutdown.
func (c *Coalescer) Stop() {
	c.mu.Lock()
	c.stopped = true
	keys := make([]string, 0, len(c.batches))
	for key, b := range c.batches {
		b.timer.Stop()
		keys = append(keys, key)
	}
	c.mu.Unlock()

	for _, key := range keys {
		c.flush(key)
	}
}
