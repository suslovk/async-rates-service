package grpcapi

import (
	"errors"

	"github.com/suslovk/async-rates-service/internal/model"
	"github.com/suslovk/async-rates-service/internal/rates"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func toStatusError(err error) error {
	switch {
	case errors.Is(err, rates.ErrInvalidRateID):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, rates.ErrInvalidIdempotencyKey):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, model.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
