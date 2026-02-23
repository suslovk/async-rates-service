package grpcapi

import (
	"log/slog"

	"buf.build/go/protovalidate"
	pb "github.com/suslovk/async-rates-service/gen/go/async_rates/v1"
	"github.com/suslovk/async-rates-service/internal/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type rateServer struct {
	pb.UnimplementedRatesServiceServer
	service   RateService
	logger    *slog.Logger
	validator protovalidate.Validator
}

// NewServer creates a gRPC server with the RatesService registered.
func NewServer(cfg *config.Config, svc RateService, logger *slog.Logger) (*grpc.Server, error) {
	v, err := protovalidate.New()
	if err != nil {
		return nil, err
	}

	s := grpc.NewServer()
	if cfg.IsDev() {
		reflection.Register(s)
		logger.Info("grpc reflection enabled")
	}
	pb.RegisterRatesServiceServer(s, &rateServer{
		service:   svc,
		logger:    logger,
		validator: v,
	})
	return s, nil
}
