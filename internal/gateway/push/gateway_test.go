package push_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ogrock3t/go-lw-avito/internal/gateway/push"
	pushv1 "github.com/ogrock3t/go-lw-avito/internal/generated/push/v1"
)

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func TestGateway_RequestPosition(t *testing.T) {
	driverID, tripID := uuid.New(), uuid.New()
	requests := make(chan *pushv1.SendPushRequest, 1)
	addr := startPushServer(t, pushServer{send: func(_ context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		requests <- req
		return &pushv1.SendPushResponse{}, nil
	}})
	gateway, _ := newGateway(t, addr, time.Second)
	if err := gateway.RequestPosition(t.Context(), driverID, tripID); err != nil {
		t.Fatalf("request position: %v", err)
	}

	req := <-requests
	if _, err := uuid.Parse(req.GetRequestId()); err != nil {
		t.Errorf("request ID is not a UUID: %v", err)
	}
	if req.GetRecipientId() != driverID.String() || req.GetData()["trip_id"] != tripID.String() ||
		req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
		t.Errorf("unexpected push request: %v", req)
	}
}

func TestGateway_ReportsRPCStatuses(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			addr := startPushServer(t, pushServer{send: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(code, "test push failure")
			}})
			gateway, reader := newGateway(t, addr, time.Second)
			err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New())
			if status.Code(err) != code {
				t.Fatalf("status = %v, want %v", err, code)
			}
			if code == codes.DeadlineExceeded && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("worker deadline classification lost: %v", err)
			}

			var data metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &data); err != nil {
				t.Fatal(err)
			}
			for _, scope := range data.ScopeMetrics {
				for _, item := range scope.Metrics {
					if item.Name != "rpc.client.duration" {
						continue
					}
					points := item.Data.(metricdata.Histogram[float64]).DataPoints
					if len(points) != 1 || points[0].Count != 1 {
						t.Fatalf("unexpected duration points: %v", points)
					}
					want := code.String()
					got, _ := points[0].Attributes.Value(attribute.Key("rpc.grpc.status_code"))
					if got.AsString() != want {
						t.Errorf("metric status = %q, want %q", got.AsString(), want)
					}
					return
				}
			}
			t.Fatal("RPC duration metric is missing")
		})
	}
}

func TestGateway_RequestPositionHonorsTimeoutAndCancellation(t *testing.T) {
	addr := startPushServer(t, pushServer{send: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}})
	gateway, _ := newGateway(t, addr, 100*time.Millisecond)
	if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("request error = %v, want deadline exceeded", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := gateway.RequestPosition(ctx, uuid.New(), uuid.New()); !errors.Is(err, context.Canceled) {
		t.Errorf("request error = %v, want cancellation", err)
	}
}

func startPushServer(t *testing.T, service pushServer) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, service)
	t.Cleanup(server.Stop)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve push gRPC: %v", err)
		}
	}()
	return listener.Addr().String()
}

func newGateway(t *testing.T, addr string, timeout time.Duration) (*push.Gateway, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	gateway, err := push.NewGateway(addr, timeout, tracenoop.NewTracerProvider(), provider)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := gateway.Close(); err != nil {
			t.Error(err)
		}
	})
	return gateway, reader
}
