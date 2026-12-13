package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	transportgrpc "github.com/ogrock3t/go-lw-avito/internal/grpc"
	tripgrpc "github.com/ogrock3t/go-lw-avito/internal/grpc/trip"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

func TestTripRPCs(t *testing.T) {
	id := uuid.New()
	startedAt := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	finishedAt := startedAt.Add(time.Minute)
	active := trip.Trip{ID: id, UserID: id, DriverID: id, Status: trip.StatusActive, StartedAt: startedAt}
	completed := active
	completed.Status = trip.StatusCompleted
	completed.FinishedAt = &finishedAt
	point := trip.Position{ID: 1, TripId: id, RecordedAt: startedAt}
	coordinates := &tripv1.Coordinates{Latitude: new(float64), Longitude: new(float64)}
	wantActive := &tripv1.Trip{
		Id: id.String(), UserId: id.String(), DriverId: id.String(),
		StartPoint: coordinates, EndPoint: coordinates,
		Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(startedAt),
	}
	wantCompleted := proto.CloneOf(wantActive)
	wantCompleted.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	wantCompleted.FinishedAt = timestamppb.New(finishedAt)
	wantPoint := &tripv1.Position{Id: 1, TripId: id.String(), Coordinates: coordinates, RecordedAt: timestamppb.New(startedAt)}

	rpcs := []struct {
		name string
		call func(context.Context, tripv1.TripServiceClient, string) (proto.Message, error)
		want proto.Message
	}{
		{"CreateTrip", func(ctx context.Context, client tripv1.TripServiceClient, rawID string) (proto.Message, error) {
			return client.CreateTrip(ctx, &tripv1.CreateTripRequest{
				UserId: rawID, DriverId: id.String(), StartPoint: coordinates, EndPoint: coordinates, Price: new(int64),
			})
		}, wantActive},
		{"GetTrip", func(ctx context.Context, client tripv1.TripServiceClient, rawID string) (proto.Message, error) {
			return client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: rawID})
		}, wantActive},
		{"FinishTrip", func(ctx context.Context, client tripv1.TripServiceClient, rawID string) (proto.Message, error) {
			return client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: rawID})
		}, wantCompleted},
		{"AddPosition", func(ctx context.Context, client tripv1.TripServiceClient, rawID string) (proto.Message, error) {
			return client.AddPosition(ctx, &tripv1.AddPositionRequest{
				TripId: rawID, Coordinates: coordinates, RecordedAt: timestamppb.New(startedAt),
			})
		}, wantPoint},
		{"ListPositions", func(ctx context.Context, client tripv1.TripServiceClient, rawID string) (proto.Message, error) {
			return client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: rawID})
		}, &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{wantPoint}}},
	}

	cases := []struct {
		name string
		id   string
		err  error
		code codes.Code
	}{
		{"success", id.String(), nil, codes.OK},
		{"validation", "invalid", nil, codes.InvalidArgument},
		{"not_found", id.String(), fmt.Errorf("load trip: %w", trip.ErrTripNotFound), codes.NotFound},
		{"completed", id.String(), trip.ErrTripCompleted, codes.FailedPrecondition},
		{"driver_busy", id.String(), trip.ErrDriverBusy, codes.AlreadyExists},
		{"internal", id.String(), errors.New("database failure"), codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useCases := tripgrpc.UseCases{
				Create: func(_ context.Context, input model.CreateTripInput) (trip.Trip, error) {
					if want := (model.CreateTripInput{UserID: id, DriverID: id}); input != want {
						t.Errorf("create input = %+v, want %+v", input, want)
					}
					return active, tc.err
				},
				Get: func(_ context.Context, gotID uuid.UUID) (trip.Trip, error) {
					checkTripID(t, gotID, id)
					return active, tc.err
				},
				Finish: func(_ context.Context, gotID uuid.UUID) (trip.Trip, error) {
					checkTripID(t, gotID, id)
					return completed, tc.err
				},
				Save: func(_ context.Context, gotID uuid.UUID, input model.SavePositionsInput) (trip.Position, error) {
					checkTripID(t, gotID, id)
					if !input.RecordedAt.Equal(startedAt) || input.Latitude != 0 || input.Longitude != 0 {
						t.Errorf("save input = %+v, want coordinates (0, 0) at %v", input, startedAt)
					}
					return point, tc.err
				},
				List: func(_ context.Context, gotID uuid.UUID) ([]trip.Position, error) {
					checkTripID(t, gotID, id)
					return []trip.Position{point}, tc.err
				},
			}
			_, conn := startTestServer(t, useCases)
			client := tripv1.NewTripServiceClient(conn)
			for _, rpc := range rpcs {
				t.Run(rpc.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()

					response, err := rpc.call(ctx, client, tc.id)
					if code := status.Code(err); code != tc.code {
						t.Fatalf("code = %s, want %s (error: %v)", code, tc.code, err)
					}
					if tc.code == codes.OK && !proto.Equal(response, rpc.want) {
						t.Errorf("response = %v, want %v", response, rpc.want)
					}
				})
			}
		})
	}
}

func TestHealthAndReflection(t *testing.T) {
	_, conn := startTestServer(t, tripgrpc.UseCases{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serviceName := tripv1.TripService_ServiceDesc.ServiceName

	health, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: serviceName})
	if err != nil || health.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v, error = %v, want SERVING", health, err)
	}

	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatalf("open reflection: %v", err)
	}
	if err := stream.Send(&reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{},
	}); err != nil {
		t.Fatalf("request service list: %v", err)
	}
	response, err := stream.Recv()
	if err != nil {
		t.Fatalf("read service list: %v", err)
	}
	if !slices.ContainsFunc(response.GetListServicesResponse().GetService(), func(service *reflectionv1.ServiceResponse) bool {
		return service.GetName() == serviceName
	}) {
		t.Errorf("reflection did not list %s: %v", serviceName, response)
	}
}

func TestShutdownDrainsActiveRPC(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	server, conn := startTestServer(t, tripgrpc.UseCases{
		Get: func(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
			close(started)
			select {
			case <-release:
				return trip.Trip{ID: id}, nil
			case <-ctx.Done():
				return trip.Trip{}, ctx.Err()
			}
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	watch, err := healthv1.NewHealthClient(conn).Watch(watchCtx, &healthv1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("watch health: %v", err)
	}
	if response, err := watch.Recv(); err != nil || response.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("initial health = %v, error = %v, want SERVING", response, err)
	}

	client := tripv1.NewTripServiceClient(conn)
	rpcDone := make(chan error, 1)
	go func() {
		_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: uuid.NewString()})
		rpcDone <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("RPC did not start")
	}

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- server.Shutdown(ctx) }()
	if response, err := watch.Recv(); err != nil || response.GetStatus() != healthv1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("shutdown health = %v, error = %v, want NOT_SERVING", response, err)
	}
	stopWatch()
	close(release)
	if err := <-rpcDone; err != nil {
		t.Errorf("active RPC failed during shutdown: %v", err)
	}
	if err := <-shutdownDone; err != nil {
		t.Errorf("shutdown failed: %v", err)
	}
}

func startTestServer(t *testing.T, useCases tripgrpc.UseCases) (*transportgrpc.Server, *grpc.ClientConn) {
	t.Helper()
	server, err := transportgrpc.NewServer(
		tripgrpc.NewService(useCases), slog.New(slog.NewTextHandler(io.Discard, nil)),
		tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider(), 5*time.Second,
	)
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	listener := bufconn.Listen(1 << 20)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve gRPC: %v", err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return server, conn
}

func checkTripID(t *testing.T, got, want uuid.UUID) {
	t.Helper()
	if got != want {
		t.Errorf("trip ID = %v, want %v", got, want)
	}
}
