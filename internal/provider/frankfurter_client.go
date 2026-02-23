package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/model"
)

var (
	// ErrEmptyCurrency is returned when from or to currency is empty.
	ErrEmptyCurrency = errors.New("from and to are required")
	// ErrSameCurrency is returned when from and to currencies are equal.
	ErrSameCurrency = errors.New("from and to must be different currencies")
)

// Client calls the Frankfurter currency exchange API (frankfurter.dev).
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient creates API client.
func NewClient(cfg *config.Config) *Client {
	return &Client{
		baseURL: strings.TrimRight(cfg.FXBaseURL, "/"),
		http: &http.Client{
			Timeout: cfg.ProviderRequestTimeout,
		},
	}
}

// GetRate returns the exchange rate for the given currency pair and its source timestamp.
func (c *Client) GetRate(ctx context.Context, from, to string) (model.RateResult, error) {
	from = strings.ToUpper(strings.TrimSpace(from))
	to = strings.ToUpper(strings.TrimSpace(to))
	if from == "" || to == "" {
		return model.RateResult{}, ErrEmptyCurrency
	}
	if from == to {
		return model.RateResult{}, ErrSameCurrency
	}

	params := url.Values{"from": {from}, "to": {to}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/latest?"+params.Encode(), http.NoBody)
	if err != nil {
		return model.RateResult{}, fmt.Errorf("build request: %w", err)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return model.RateResult{Retryable: true}, fmt.Errorf("request latest rates: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return model.RateResult{Retryable: retryable},
			fmt.Errorf("provider status=%d body=%q", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var payload latestResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return model.RateResult{}, fmt.Errorf("decode provider response: %w", err)
	}

	rawRate, ok := payload.Rates[to]
	if !ok {
		return model.RateResult{}, fmt.Errorf("rate for %s not found in provider response", to)
	}

	rate, err := asDecimal(rawRate)
	if err != nil {
		return model.RateResult{}, fmt.Errorf("parse rate for %s: %w", to, err)
	}

	updatedAt, err := asTime(payload.Date)
	if err != nil {
		return model.RateResult{}, fmt.Errorf("parse provider date: %w", err)
	}

	return model.RateResult{
		Rate:      rate,
		UpdatedAt: updatedAt,
	}, nil
}

func asDecimal(value json.Number) (decimal.Decimal, error) {
	rate, err := decimal.NewFromString(value.String())
	if err != nil {
		return decimal.Zero, fmt.Errorf("invalid numeric value %q: %w", value, err)
	}
	return rate, nil
}

func asTime(date string) (time.Time, error) {
	if date == "" {
		return time.Time{}, fmt.Errorf("empty date")
	}
	parsed, err := time.Parse("2006-01-02", date)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid date %q: %w", date, err)
	}
	return parsed.UTC(), nil
}

type latestResponse struct {
	Date  string                 `json:"date"`
	Rates map[string]json.Number `json:"rates"`
}
