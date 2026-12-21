package push

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	pushv1 "github.com/ogrock3t/go-lw-avito/internal/generated/push/v1"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

func expectPush(t *testing.T, code codes.Code, calls int) *MockPushServiceClient {
	t.Helper()
	client := NewMockPushServiceClient(gomock.NewController(t))
	var id string
	client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Times(calls).DoAndReturn(func(_ context.Context, req *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
		if id != "" {
			if req.GetRequestId() != id {
				t.Error("request id changed")
			}
			return &pushv1.SendPushResponse{}, nil
		}
		id = req.GetRequestId()
		for _, opt := range opts {
			if trailer, ok := opt.(grpc.TrailerCallOption); ok && calls == 1 {
				*trailer.TrailerAddr = metadata.Pairs("retry-after", "2")
			}
			if h, ok := opt.(grpc.HeaderCallOption); ok && calls > 1 {
				*h.HeaderAddr = metadata.Pairs("retry-after", "2")
			}
		}
		return nil, status.Error(code, "push failed")
	})
	return client
}

func TestPushRetries(t *testing.T) {
	for _, tc := range []struct {
		code            codes.Code
		budget, elapsed time.Duration
		calls           int
	}{
		{codes.InvalidArgument, time.Second, 0, 1},
		{codes.Unavailable, time.Second, 100 * time.Millisecond, 2},
		{codes.DeadlineExceeded, time.Second, 100 * time.Millisecond, 2},
		{codes.ResourceExhausted, 3 * time.Second, 2 * time.Second, 2},
		{codes.ResourceExhausted, time.Second, time.Second, 1},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := expectPush(t, tc.code, tc.calls)
				meter := metricnoop.NewMeterProvider().Meter("test")
				decisions, err := meter.Int64Counter("decisions")
				if err != nil {
					t.Fatal(err)
				}
				histogram, err := meter.Float64Histogram("duration")
				if err != nil {
					t.Fatal(err)
				}
				g := Gateway{
					limiter: newTokenBucket(20, 40), decisions: decisions,
					client: client, timeout: tc.budget, tracer: tracenoop.NewTracerProvider().Tracer("test"), duration: histogram,
					policy: retry.Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
				}
				start := time.Now()
				err = g.RequestPosition(t.Context(), uuid.New(), uuid.New())
				if time.Since(start) != tc.elapsed {
					t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
				}
				switch {
				case tc.calls == 2:
					if err != nil {
						t.Fatal(err)
					}
				case tc.code == codes.InvalidArgument:
					if status.Code(err) != tc.code {
						t.Fatalf("unexpected status: %v", err)
					}
				default:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("expected deadline, got %v", err)
					}
				}
			})
		})
	}
}

func TestGatewayRequestTimeoutAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config.PushConfig{GRPCAddr: "localhost:9095", RequestTimeout: 100 * time.Millisecond, RateLimitRPS: 10, RateLimitBurst: 1}
		g, err := NewGateway(cfg, retry.Policy{MaxAttempts: 3}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := g.Close(); err != nil {
				t.Error(err)
			}
		}()
		client := NewMockPushServiceClient(gomock.NewController(t))
		g.client = client
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		})
		start := time.Now()
		err = g.RequestPosition(t.Context(), uuid.New(), uuid.New())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != cfg.RequestTimeout {
			t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := g.RequestPosition(ctx, uuid.New(), uuid.New()); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
