package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func TestAsDecimal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   json.Number
		want    decimal.Decimal
		wantErr bool
	}{
		{
			name:  "integer",
			input: json.Number("42"),
			want:  decimal.RequireFromString("42"),
		},
		{
			name:  "decimal value",
			input: json.Number("1.1234"),
			want:  decimal.RequireFromString("1.1234"),
		},
		{
			name:  "scientific notation",
			input: json.Number("1.87e1"),
			want:  decimal.RequireFromString("18.7"),
		},
		{
			name:    "empty value",
			input:   json.Number(""),
			wantErr: true,
		},
		{
			name:    "invalid value",
			input:   json.Number("abc"),
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := asDecimal(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("got %s, want %s", got.String(), tc.want.String())
			}
		})
	}
}

func TestAsTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		date    string
		want    time.Time
		wantErr bool
	}{
		{
			name: "valid date",
			date: "2024-06-15",
			want: time.Date(2024, 6, 15, 0, 0, 0, 0, time.UTC),
		},
		{
			name:    "empty date",
			date:    "",
			wantErr: true,
		},
		{
			name:    "invalid date",
			date:    "not-a-date",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := asTime(tc.date)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func newTestClient(baseURL string) *Client {
	return &Client{baseURL: baseURL, http: http.DefaultClient}
}

func TestGetRate(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/latest" {
				t.Errorf("path = %q, want /v1/latest", r.URL.Path)
			}
			if r.URL.Query().Get("from") != "USD" || r.URL.Query().Get("to") != "EUR" {
				t.Errorf("params = %v", r.URL.Query())
			}
			fmt.Fprint(w, `{"date":"2025-03-15","rates":{"EUR":0.92}}`)
		}))
		defer srv.Close()

		result, err := newTestClient(srv.URL).GetRate(context.Background(), "USD", "EUR")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !result.Rate.Equal(decimal.RequireFromString("0.92")) {
			t.Fatalf("rate = %s, want 0.92", result.Rate)
		}
		if !result.UpdatedAt.Equal(time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("updated_at = %v", result.UpdatedAt)
		}
	})

	t.Run("400_not_retryable", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"message":"bad request"}`)
		}))
		defer srv.Close()

		result, err := newTestClient(srv.URL).GetRate(context.Background(), "USD", "EUR")
		if err == nil {
			t.Fatal("expected error")
		}
		if result.Retryable {
			t.Fatal("400 should not be retryable")
		}
	})

	t.Run("429_retryable", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		result, err := newTestClient(srv.URL).GetRate(context.Background(), "USD", "EUR")
		if err == nil {
			t.Fatal("expected error")
		}
		if !result.Retryable {
			t.Fatal("429 should be retryable")
		}
	})

	t.Run("500_retryable", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		result, err := newTestClient(srv.URL).GetRate(context.Background(), "USD", "EUR")
		if err == nil {
			t.Fatal("expected error")
		}
		if !result.Retryable {
			t.Fatal("500 should be retryable")
		}
	})

	t.Run("missing_rate_in_response", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprint(w, `{"date":"2025-03-15","rates":{"GBP":0.79}}`)
		}))
		defer srv.Close()

		_, err := newTestClient(srv.URL).GetRate(context.Background(), "USD", "EUR")
		if err == nil {
			t.Fatal("expected error for missing rate")
		}
	})

	t.Run("invalid_json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprint(w, `not json`)
		}))
		defer srv.Close()

		_, err := newTestClient(srv.URL).GetRate(context.Background(), "USD", "EUR")
		if err == nil {
			t.Fatal("expected error for invalid JSON")
		}
	})

	t.Run("same_currency_rejected", func(t *testing.T) {
		_, err := newTestClient("http://unused").GetRate(context.Background(), "USD", "USD")
		if err == nil {
			t.Fatal("expected error for same currency")
		}
	})

	t.Run("empty_currency_rejected", func(t *testing.T) {
		_, err := newTestClient("http://unused").GetRate(context.Background(), "", "EUR")
		if err == nil {
			t.Fatal("expected error for empty currency")
		}
	})
}
