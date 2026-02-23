package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/suslovk/async-rates-service/internal/config"
	"github.com/suslovk/async-rates-service/internal/model"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

// Module wires gRPC API and server lifecycle.
var Module = fx.Options(
	fx.Provide(NewServer),
	fx.Invoke(registerGRPCServer),
)

// RateService abstracts the service layer for the gRPC API.
type RateService interface {
	EnqueueRate(ctx context.Context, from, to, idempotencyKey string) (model.EnqueueResult, error)
	GetRateByID(ctx context.Context, rateID string) (model.Rate, error)
	GetLatestRate(ctx context.Context, from, to string) (model.Rate, error)
}

func registerGRPCServer(lc fx.Lifecycle, cfg *config.Config, server *grpc.Server, logger *slog.Logger, shutdowner fx.Shutdowner) {
	listenAddr := fmt.Sprintf(":%d", cfg.GRPCPort)
	serveErrCh := make(chan error, 1)

	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			lis, err := net.Listen("tcp", listenAddr)
			if err != nil {
				return fmt.Errorf("listen %s: %w", listenAddr, err)
			}

			go func() {
				err := server.Serve(lis)
				serveErrCh <- err
				if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					logger.Error("grpc server crashed", slog.Any("error", err))
					if shutdownErr := shutdowner.Shutdown(fx.ExitCode(1)); shutdownErr != nil {
						logger.Error("failed to trigger app shutdown", slog.Any("error", shutdownErr))
					}
				}
			}()
			logger.Info("grpc server started", slog.String("addr", listenAddr))
			return nil
		},
		OnStop: func(context.Context) error {
			done := make(chan struct{})
			go func() {
				server.GracefulStop()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(cfg.ShutdownTimeout):
				logger.Warn("grpc graceful stop timed out, forcing stop", slog.Duration("timeout", cfg.ShutdownTimeout))
				server.Stop()
			}
			select {
			case err := <-serveErrCh:
				if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					return fmt.Errorf("grpc serve failed: %w", err)
				}
			case <-time.After(cfg.ShutdownTimeout):
				return fmt.Errorf("timeout waiting for grpc server goroutine to stop")
			}
			logger.Info("grpc server stopped", slog.String("addr", listenAddr))
			return nil
		},
	})
}
