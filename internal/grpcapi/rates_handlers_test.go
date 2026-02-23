package grpcapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	pb "github.com/suslovk/async-rates-service/gen/go/async_rates/v1"
	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type fakeService struct {
	enqueueRate   func(ctx context.Context, from, to, idempotencyKey string) (model.EnqueueResult, error)
	getRateByID   func(ctx context.Context, rateID string) (model.Rate, error)
	getLatestRate func(ctx context.Context, from, to string) (model.Rate, error)
}

func (f *fakeService) EnqueueRate(ctx context.Context, from, to, idempotencyKey string) (model.EnqueueResult, error) {
	return f.enqueueRate(ctx, from, to, idempotencyKey)
}

func (f *fakeService) GetRateByID(ctx context.Context, rateID string) (model.Rate, error) {
	return f.getRateByID(ctx, rateID)
}

func (f *fakeService) GetLatestRate(ctx context.Context, from, to string) (model.Rate, error) {
	return f.getLatestRate(ctx, from, to)
}

func setup(t *testing.T, svc RateService) pb.RatesServiceClient {
	t.Helper()

	srv, err := NewServer(&config.Config{Env: "dev"}, svc, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	lis := bufconn.Listen(1024 * 1024)
	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("server exited: %v", err)
		}
	}()
	t.Cleanup(func() { srv.Stop() })

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	return pb.NewRatesServiceClient(conn)
}

// --- EnqueueRate ---

func TestEnqueueRate_OK(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		enqueueRate: func(_ context.Context, from, to string, key string) (model.EnqueueResult, error) {
			return model.EnqueueResult{
				Rate:     model.Rate{ID: "abc-123", Status: model.StatusProcessing},
				Replayed: false,
			}, nil
		},
	})

	resp, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "EUR",
		To:             "USD",
		IdempotencyKey: "key-1",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetRateId() != "abc-123" {
		t.Errorf("rate_id = %q, want %q", resp.GetRateId(), "abc-123")
	}
	if resp.GetStatus() != "PROCESSING" {
		t.Errorf("status = %q, want %q", resp.GetStatus(), "PROCESSING")
	}
	if resp.GetReplayed() {
		t.Error("replayed = true, want false")
	}
}

func TestEnqueueRate_Replayed(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		enqueueRate: func(_ context.Context, _, _ string, _ string) (model.EnqueueResult, error) {
			return model.EnqueueResult{
				Rate:     model.Rate{ID: "abc-123", Status: model.StatusProcessing},
				Replayed: true,
			}, nil
		},
	})

	resp, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "EUR",
		To:             "USD",
		IdempotencyKey: "key-1",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resp.GetReplayed() {
		t.Error("replayed = false, want true")
	}
}

func TestEnqueueRate_ValidationError_UnsupportedCurrency(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "XX",
		To:             "USD",
		IdempotencyKey: "key-1",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestEnqueueRate_ValidationError_SameCurrency(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "EUR",
		To:             "EUR",
		IdempotencyKey: "key-1",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestEnqueueRate_ValidationError_EmptyCurrency(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "",
		To:             "USD",
		IdempotencyKey: "key-1",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestEnqueueRate_ValidationError_EmptyIdempotencyKey(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "EUR",
		To:             "USD",
		IdempotencyKey: "",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestEnqueueRate_IdempotencyConflict(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		enqueueRate: func(_ context.Context, _, _ string, _ string) (model.EnqueueResult, error) {
			return model.EnqueueResult{}, model.ErrIdempotencyConflict
		},
	})

	_, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "EUR",
		To:             "USD",
		IdempotencyKey: "dup",
	})
	assertGRPCCode(t, err, codes.AlreadyExists)
}

func TestEnqueueRate_InternalError(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		enqueueRate: func(_ context.Context, _, _ string, _ string) (model.EnqueueResult, error) {
			return model.EnqueueResult{}, errors.New("boom")
		},
	})

	_, err := client.EnqueueRate(context.Background(), &pb.EnqueueRateRequest{
		From:           "EUR",
		To:             "USD",
		IdempotencyKey: "key-1",
	})
	assertGRPCCode(t, err, codes.Internal)
}

// --- GetRate ---

func TestGetRate_OK(t *testing.T) {
	t.Parallel()
	val := decimal.NewFromFloat(1.1234)
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	client := setup(t, &fakeService{
		getRateByID: func(_ context.Context, id string) (model.Rate, error) {
			return model.Rate{
				ID:        id,
				From:      "EUR",
				To:        "USD",
				Status:    model.StatusDone,
				Value:     &val,
				UpdatedAt: &now,
			}, nil
		},
	})

	resp, err := client.GetRate(context.Background(), &pb.GetRateRequest{RateId: "550e8400-e29b-41d4-a716-446655440000"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetRateId() != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("rate_id = %q, want UUID", resp.GetRateId())
	}
	if resp.GetFrom() != "EUR" {
		t.Errorf("from = %q, want %q", resp.GetFrom(), "EUR")
	}
	if resp.GetTo() != "USD" {
		t.Errorf("to = %q, want %q", resp.GetTo(), "USD")
	}
	if resp.Rate == nil || *resp.Rate != "1.1234" {
		t.Errorf("rate = %v, want %q", resp.Rate, "1.1234")
	}
	if resp.UpdatedAt == nil {
		t.Error("updated_at is nil, want non-nil")
	}
}

func TestGetRate_Processing(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		getRateByID: func(_ context.Context, id string) (model.Rate, error) {
			return model.Rate{ID: id, From: "EUR", To: "USD", Status: model.StatusProcessing}, nil
		},
	})

	resp, err := client.GetRate(context.Background(), &pb.GetRateRequest{RateId: "550e8400-e29b-41d4-a716-446655440000"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetStatus() != "PROCESSING" {
		t.Errorf("status = %q, want %q", resp.GetStatus(), "PROCESSING")
	}
	if resp.Rate != nil {
		t.Error("rate should be nil for processing")
	}
}

func TestGetRate_ValidationError_InvalidUUID(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.GetRate(context.Background(), &pb.GetRateRequest{RateId: "not-a-uuid"})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestGetRate_NotFound(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		getRateByID: func(_ context.Context, _ string) (model.Rate, error) {
			return model.Rate{}, model.ErrNotFound
		},
	})

	_, err := client.GetRate(context.Background(), &pb.GetRateRequest{RateId: "550e8400-e29b-41d4-a716-446655440000"})
	assertGRPCCode(t, err, codes.NotFound)
}

func TestGetRate_InternalError(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		getRateByID: func(_ context.Context, _ string) (model.Rate, error) {
			return model.Rate{}, errors.New("db down")
		},
	})

	_, err := client.GetRate(context.Background(), &pb.GetRateRequest{RateId: "550e8400-e29b-41d4-a716-446655440000"})
	assertGRPCCode(t, err, codes.Internal)
}

// --- GetLatestRate ---

func TestGetLatestRate_OK(t *testing.T) {
	t.Parallel()
	val := decimal.NewFromFloat(1.0850)
	now := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
	client := setup(t, &fakeService{
		getLatestRate: func(_ context.Context, from, to string) (model.Rate, error) {
			return model.Rate{
				ID:        "rate-1",
				From:      from,
				To:        to,
				Status:    model.StatusDone,
				Value:     &val,
				UpdatedAt: &now,
			}, nil
		},
	})

	resp, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "EUR",
		To:   "USD",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetFrom() != "EUR" {
		t.Errorf("from = %q, want %q", resp.GetFrom(), "EUR")
	}
	if resp.GetTo() != "USD" {
		t.Errorf("to = %q, want %q", resp.GetTo(), "USD")
	}
	if resp.GetRate() != "1.085" {
		t.Errorf("rate = %q, want %q", resp.GetRate(), "1.085")
	}
	if resp.GetUpdatedAt() == nil {
		t.Error("updated_at is nil, want non-nil")
	}
}

func TestGetLatestRate_ValidationError_UnsupportedCurrency(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "XX",
		To:   "USD",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestGetLatestRate_ValidationError_SameCurrency(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "EUR",
		To:   "EUR",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestGetLatestRate_ValidationError_EmptyCurrency(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{})

	_, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "",
		To:   "USD",
	})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func TestGetLatestRate_NotFound(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		getLatestRate: func(_ context.Context, _, _ string) (model.Rate, error) {
			return model.Rate{}, model.ErrNotFound
		},
	})

	_, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "EUR",
		To:   "USD",
	})
	assertGRPCCode(t, err, codes.NotFound)
}

func TestGetLatestRate_MissingValueReturnsInternal(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		getLatestRate: func(_ context.Context, _, _ string) (model.Rate, error) {
			return model.Rate{ID: "rate-1", From: "EUR", To: "USD", Status: model.StatusDone}, nil
		},
	})

	_, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "EUR",
		To:   "USD",
	})
	assertGRPCCode(t, err, codes.Internal)
}

func TestGetLatestRate_InternalError(t *testing.T) {
	t.Parallel()
	client := setup(t, &fakeService{
		getLatestRate: func(_ context.Context, _, _ string) (model.Rate, error) {
			return model.Rate{}, errors.New("db down")
		},
	})

	_, err := client.GetLatestRate(context.Background(), &pb.GetLatestRateRequest{
		From: "EUR",
		To:   "USD",
	})
	assertGRPCCode(t, err, codes.Internal)
}

// --- helpers ---

func assertGRPCCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with code %s, got nil", want)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != want {
		t.Errorf("code = %s, want %s (message: %s)", st.Code(), want, st.Message())
	}
}
