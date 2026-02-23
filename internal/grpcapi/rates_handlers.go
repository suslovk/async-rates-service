package grpcapi

import (
	"context"
	"log/slog"

	pb "github.com/suslovk/async-rates-service/gen/go/async_rates/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *rateServer) EnqueueRate(ctx context.Context, req *pb.EnqueueRateRequest) (*pb.EnqueueRateResponse, error) {
	if err := s.validator.Validate(req); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "validation: %s", err)
	}

	result, err := s.service.EnqueueRate(ctx, req.GetFrom(), req.GetTo(), req.GetIdempotencyKey())
	if err != nil {
		return nil, toStatusError(err)
	}

	return &pb.EnqueueRateResponse{
		RateId:   result.Rate.ID,
		Status:   string(result.Rate.Status),
		Replayed: result.Replayed,
	}, nil
}

func (s *rateServer) GetRate(ctx context.Context, req *pb.GetRateRequest) (*pb.GetRateResponse, error) {
	if err := s.validator.Validate(req); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "validation: %s", err)
	}

	rate, err := s.service.GetRateByID(ctx, req.GetRateId())
	if err != nil {
		return nil, toStatusError(err)
	}

	resp := &pb.GetRateResponse{
		RateId: rate.ID,
		From:   rate.From,
		To:     rate.To,
		Status: string(rate.Status),
	}
	if rate.Value != nil {
		v := rate.Value.String()
		resp.Rate = &v
	}
	if rate.UpdatedAt != nil {
		resp.UpdatedAt = timestamppb.New(*rate.UpdatedAt)
	}
	return resp, nil
}

func (s *rateServer) GetLatestRate(ctx context.Context, req *pb.GetLatestRateRequest) (*pb.GetLatestRateResponse, error) {
	if err := s.validator.Validate(req); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "validation: %s", err)
	}

	rate, err := s.service.GetLatestRate(ctx, req.GetFrom(), req.GetTo())
	if err != nil {
		return nil, toStatusError(err)
	}

	if rate.Value == nil || rate.UpdatedAt == nil {
		s.logger.Error("latest rate missing value or updated_at", slog.String("rate_id", rate.ID))
		return nil, status.Error(codes.Internal, "internal server error")
	}

	return &pb.GetLatestRateResponse{
		From:      rate.From,
		To:        rate.To,
		Rate:      rate.Value.String(),
		UpdatedAt: timestamppb.New(*rate.UpdatedAt),
	}, nil
}
