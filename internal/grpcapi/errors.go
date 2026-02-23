package grpcapi

import (
	"errors"

	"github.com/suslovk/async-rates-service/internal/model"
	"github.com/suslovk/async-rates-service/internal/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func toStatusError(err error) error {
	switch {
	case errors.Is(err, service.ErrInvalidRateID):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, service.ErrInvalidIdempotencyKey):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, model.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
