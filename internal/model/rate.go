package model

import (
	"errors"
	"time"

	"github.com/shopspring/decimal"
)

var (
	// ErrNotFound is returned when an entity does not exist.
	ErrNotFound = errors.New("not found")
	// ErrIdempotencyConflict is returned when an idempotency key is reused for a different payload.
	ErrIdempotencyConflict = errors.New("idempotency conflict")
)

// RateStatus is the status of a rate request.
type RateStatus string

const (
	StatusProcessing RateStatus = "PROCESSING"
	StatusDone       RateStatus = "DONE"
	StatusFailed     RateStatus = "FAILED"
)

// RateResult is the outcome of a provider rate lookup.
type RateResult struct {
	Rate      decimal.Decimal
	UpdatedAt time.Time
	Retryable bool
}

// Rate is a persistent record of a rate request and its final result.
type Rate struct {
	ID        string
	From      string
	To        string
	Status    RateStatus
	Value     *decimal.Decimal // the fetched exchange rate, nil until done
	UpdatedAt *time.Time       // provider timestamp, nil until done
}

// EnqueueResult is the response of an enqueue request.
type EnqueueResult struct {
	Rate     Rate
	Replayed bool
}
