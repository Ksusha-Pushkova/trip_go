package grpctransport

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	tripv1 "github.com/Ksusha-Pushkova/trip_go/gen/trip/v1"
	"github.com/Ksusha-Pushkova/trip_go/internal/config"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

type Server struct {
	server       *grpc.Server
	addr         string
	logger       *slog.Logger
	healthServer *health.Server
}

func NewServer(
	cfg config.GRPCConfig,
	handlers *Handlers,
	logger *slog.Logger,
	metrics *telemetry.Metrics,
) *Server {
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			loggingInterceptor(logger),
			tracingInterceptor(),
			metricsInterceptor(metrics),
			recoveryInterceptor(logger),
		),
	)

	tripv1.RegisterTripServiceServer(server, handlers)

	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(server, healthServer)
	reflection.Register(server)

	healthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_SERVING,
	)
	healthServer.SetServingStatus(
		"tripgo.trip.v1.TripService",
		healthpb.HealthCheckResponse_SERVING,
	)

	return &Server{
		server:       server,
		healthServer: healthServer,
		addr:         cfg.Addr,
		logger:       logger,
	}
}

func (s *Server) Run() error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}

	s.logger.Info("gRPC server starting", "addr", s.addr)

	if err := s.server.Serve(listener); err != nil {
		return fmt.Errorf("serve gRPC: %w", err)
	}

	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.logger.Info("gRPC server shutting down")
	s.healthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)
	s.healthServer.SetServingStatus(
		"tripgo.trip.v1.TripService",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	done := make(chan struct{})

	go func() {
		s.server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("gRPC server stopped gracefully")
		return nil
	case <-ctx.Done():
		s.logger.Warn("gRPC graceful shutdown timed out, forcing stop")
		s.server.Stop()
		return ctx.Err()
	}
}
