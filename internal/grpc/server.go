package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
)

type Server struct {
	*grpc.Server
	health *health.Server
}

func NewServer(service tripv1.TripServiceServer, logger *slog.Logger, tracerProvider trace.TracerProvider, meterProvider metric.MeterProvider, queryTimeout time.Duration) (*Server, error) {
	const scope = "github.com/ogrock3t/go-lw-avito/internal/grpc"

	measure, err := metricsRPC(meterProvider.Meter(scope))
	if err != nil {
		return nil, fmt.Errorf("initialize gRPC metrics: %w", err)
	}

	server := grpc.NewServer(grpc.ChainUnaryInterceptor(
		traceRPC(tracerProvider.Tracer(scope)),
		measure,
		logRPC(logger),
		recoverRPC(logger),
		mapRPCError(logger, queryTimeout),
	))

	tripv1.RegisterTripServiceServer(server, service)

	healthServer := health.NewServer()
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthServer)
	reflection.Register(server)

	return &Server{
		Server: server,
		health: healthServer,
	}, nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.GracefulStop()
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.Stop()
		<-done
		return fmt.Errorf("gRPC shutdown deadline: %w", ctx.Err())
	}
}
