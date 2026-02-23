//go:build integration

package repository

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/shopspring/decimal"
	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/database"
	"github.com/suslovk/async-rates-service/internal/model"
	"github.com/suslovk/async-rates-service/internal/riverjobs"
)

var (
	testPool        *pgxpool.Pool
	testRiverClient *river.Client[pgx.Tx]
)

func TestMain(m *testing.M) {
	code := runTests(m)
	os.Exit(code)
}

func runTests(m *testing.M) int {
	ctx := context.Background()

	// Build management DSN from app env vars (connects to "postgres" default DB).
	host := envOrDefault("ASYNC_RATES_POSTGRES_HOST", "localhost")
	port := envOrDefault("ASYNC_RATES_POSTGRES_PORT", "5432")
	user := os.Getenv("ASYNC_RATES_POSTGRES_USER")
	pass := os.Getenv("ASYNC_RATES_POSTGRES_PASSWORD")
	sslMode := envOrDefault("ASYNC_RATES_POSTGRES_SSL_MODE", "disable")

	if user == "" || pass == "" {
		panic("ASYNC_RATES_POSTGRES_USER and ASYNC_RATES_POSTGRES_PASSWORD must be set")
	}

	baseDSN := fmt.Sprintf("postgres://%s:%s@%s:%s/postgres?sslmode=%s",
		user, pass, host, port, sslMode)

	// Generate random test database name.
	suffix := make([]byte, 4)
	if _, err := rand.Read(suffix); err != nil {
		panic("generate random suffix: " + err.Error())
	}
	testDBName := fmt.Sprintf("test_rates_%x", suffix)

	// Create ephemeral test database.
	mgmtConn, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		panic("connect to management db: " + err.Error())
	}
	quotedName := pgx.Identifier{testDBName}.Sanitize()
	if _, err := mgmtConn.Exec(ctx, "CREATE DATABASE "+quotedName); err != nil {
		mgmtConn.Close(ctx)
		panic("create test db: " + err.Error())
	}
	mgmtConn.Close(ctx)

	// Ensure the ephemeral database is dropped no matter what.
	defer func() {
		if testPool != nil {
			testPool.Close()
		}
		if cleanupConn, err := pgx.Connect(ctx, baseDSN); err == nil {
			cleanupConn.Exec(ctx, "DROP DATABASE "+quotedName)
			cleanupConn.Close(ctx)
		}
	}()

	// Connect pool to the test database.
	testDSN := mustReplaceDBName(baseDSN, testDBName)
	testPool, err = pgxpool.New(ctx, testDSN)
	if err != nil {
		panic("connect to test db: " + err.Error())
	}

	// Single source of truth: same migrations as the app.
	if err := database.Migrate(ctx, testPool, testDSN, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		panic("run migrations: " + err.Error())
	}

	testRiverClient, err = river.NewClient(riverpgxv5.New(testPool), &river.Config{})
	if err != nil {
		panic("create river client: " + err.Error())
	}

	return m.Run()
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func mustReplaceDBName(dsn, dbName string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		panic("parse dsn: " + err.Error())
	}
	u.Path = "/" + dbName
	return u.String()
}

func truncateTables(t *testing.T) {
	t.Helper()
	_, err := testPool.Exec(context.Background(), "TRUNCATE rates CASCADE")
	if err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

func newStore(t *testing.T) *Store {
	t.Helper()
	queries := NewQueries(testPool)
	enqueuer := riverjobs.NewFetchRateEnqueuer(testRiverClient, &config.Config{FetchRateMaxAttempts: 10})
	return NewStore(queries, enqueuer)
}

// --- EnqueueRate ---

func TestEnqueueRate(t *testing.T) {
	truncateTables(t)
	store := newStore(t)
	ctx := context.Background()

	t.Run("new_rate", func(t *testing.T) {
		truncateTables(t)
		rate, replayed, err := store.EnqueueRate(ctx, "EUR", "MXN", "key-new")
		if err != nil {
			t.Fatalf("EnqueueRate: %v", err)
		}
		if replayed {
			t.Fatal("expected replayed=false")
		}
		if rate.ID == "" {
			t.Fatal("expected non-empty rate ID")
		}
		if rate.From != "EUR" || rate.To != "MXN" {
			t.Fatalf("from/to = %q/%q, want EUR/MXN", rate.From, rate.To)
		}
		if rate.Status != model.StatusProcessing {
			t.Fatalf("status = %q, want processing", rate.Status)
		}

		// Verify it's retrievable.
		got, err := store.GetRateByID(ctx, rate.ID)
		if err != nil {
			t.Fatalf("GetRateByID: %v", err)
		}
		if got.ID != rate.ID {
			t.Fatalf("ID mismatch: %q != %q", got.ID, rate.ID)
		}
	})

	t.Run("same_key_same_currencies_replay", func(t *testing.T) {
		truncateTables(t)
		first, _, err := store.EnqueueRate(ctx, "EUR", "MXN", "key-2")
		if err != nil {
			t.Fatalf("first EnqueueRate: %v", err)
		}

		second, replayed, err := store.EnqueueRate(ctx, "EUR", "MXN", "key-2")
		if err != nil {
			t.Fatalf("second EnqueueRate: %v", err)
		}
		if !replayed {
			t.Fatal("expected replayed=true")
		}
		if second.ID != first.ID {
			t.Fatalf("replay returned different ID: %q != %q", second.ID, first.ID)
		}
	})

	t.Run("same_key_different_currencies_conflict", func(t *testing.T) {
		truncateTables(t)
		_, _, err := store.EnqueueRate(ctx, "EUR", "MXN", "key-3")
		if err != nil {
			t.Fatalf("first EnqueueRate: %v", err)
		}

		_, _, err = store.EnqueueRate(ctx, "USD", "MXN", "key-3")
		if !errors.Is(err, model.ErrIdempotencyConflict) {
			t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
		}
	})
}

// --- GetRateByID ---

func TestGetRateByID(t *testing.T) {
	truncateTables(t)
	store := newStore(t)
	ctx := context.Background()

	t.Run("existing", func(t *testing.T) {
		rate, _, err := store.EnqueueRate(ctx, "EUR", "MXN", "key-get-1")
		if err != nil {
			t.Fatalf("EnqueueRate: %v", err)
		}

		got, err := store.GetRateByID(ctx, rate.ID)
		if err != nil {
			t.Fatalf("GetRateByID: %v", err)
		}
		if got.From != "EUR" || got.To != "MXN" {
			t.Fatalf("from/to = %q/%q, want EUR/MXN", got.From, got.To)
		}
	})

	t.Run("not_found", func(t *testing.T) {
		_, err := store.GetRateByID(ctx, "00000000-0000-0000-0000-000000000000")
		if !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})
}

// --- GetLatestRate ---

func TestGetLatestRate(t *testing.T) {
	truncateTables(t)
	store := newStore(t)
	ctx := context.Background()

	t.Run("returns_newest", func(t *testing.T) {
		truncateTables(t)
		older := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		newer := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)

		r1, _, _ := store.EnqueueRate(ctx, "EUR", "MXN", "key-latest-1")
		r2, _, _ := store.EnqueueRate(ctx, "EUR", "MXN", "key-latest-2")

		if err := store.MarkDone(ctx, r1.ID, model.RateResult{Rate: decimal.NewFromFloat(18.5), UpdatedAt: older}); err != nil {
			t.Fatalf("MarkDone r1: %v", err)
		}
		if err := store.MarkDone(ctx, r2.ID, model.RateResult{Rate: decimal.NewFromFloat(19.0), UpdatedAt: newer}); err != nil {
			t.Fatalf("MarkDone r2: %v", err)
		}

		got, err := store.GetLatestRate(ctx, "EUR", "MXN")
		if err != nil {
			t.Fatalf("GetLatestRate: %v", err)
		}
		if got.ID != r2.ID {
			t.Fatalf("expected newest rate %q, got %q", r2.ID, got.ID)
		}
		if got.Value == nil || !got.Value.Equal(decimal.NewFromFloat(19.0)) {
			t.Fatalf("value = %v, want 19.0", got.Value)
		}
	})

	t.Run("no_done_rates", func(t *testing.T) {
		truncateTables(t)
		store.EnqueueRate(ctx, "EUR", "MXN", "key-latest-3") // processing, not done

		_, err := store.GetLatestRate(ctx, "EUR", "MXN")
		if !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("different_currencies_not_returned", func(t *testing.T) {
		truncateTables(t)
		r, _, _ := store.EnqueueRate(ctx, "USD", "MXN", "key-latest-4")
		store.MarkDone(ctx, r.ID, model.RateResult{Rate: decimal.NewFromFloat(17.0), UpdatedAt: time.Now()})

		_, err := store.GetLatestRate(ctx, "EUR", "MXN")
		if !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})
}

// --- MarkDone ---

func TestMarkDone(t *testing.T) {
	truncateTables(t)
	store := newStore(t)
	ctx := context.Background()

	t.Run("success", func(t *testing.T) {
		truncateTables(t)
		rate, _, _ := store.EnqueueRate(ctx, "EUR", "MXN", "key-done-1")
		val := decimal.NewFromFloat(18.7234)
		ts := time.Date(2025, 3, 15, 12, 0, 0, 0, time.UTC)

		if err := store.MarkDone(ctx, rate.ID, model.RateResult{Rate: val, UpdatedAt: ts}); err != nil {
			t.Fatalf("MarkDone: %v", err)
		}

		got, err := store.GetRateByID(ctx, rate.ID)
		if err != nil {
			t.Fatalf("GetRateByID: %v", err)
		}
		if got.Status != model.StatusDone {
			t.Fatalf("status = %q, want done", got.Status)
		}
		if got.Value == nil || !got.Value.Equal(val) {
			t.Fatalf("value = %v, want %s", got.Value, val)
		}
		if got.UpdatedAt == nil || !got.UpdatedAt.Equal(ts) {
			t.Fatalf("updated_at = %v, want %v", got.UpdatedAt, ts)
		}
	})

	t.Run("not_found", func(t *testing.T) {
		err := store.MarkDone(ctx, "00000000-0000-0000-0000-000000000000", model.RateResult{Rate: decimal.NewFromInt(1), UpdatedAt: time.Now()})
		if !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})
}

// --- MarkFailed ---

func TestMarkFailed(t *testing.T) {
	truncateTables(t)
	store := newStore(t)
	ctx := context.Background()

	t.Run("success", func(t *testing.T) {
		truncateTables(t)
		rate, _, _ := store.EnqueueRate(ctx, "EUR", "MXN", "key-fail-1")

		if err := store.MarkFailed(ctx, rate.ID); err != nil {
			t.Fatalf("MarkFailed: %v", err)
		}

		got, err := store.GetRateByID(ctx, rate.ID)
		if err != nil {
			t.Fatalf("GetRateByID: %v", err)
		}
		if got.Status != model.StatusFailed {
			t.Fatalf("status = %q, want failed", got.Status)
		}
	})

	t.Run("not_found", func(t *testing.T) {
		err := store.MarkFailed(ctx, "00000000-0000-0000-0000-000000000000")
		if !errors.Is(err, model.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})
}
