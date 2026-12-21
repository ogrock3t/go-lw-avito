//go:generate go tool mockgen -destination=client_mocks_test.go -package=push github.com/ogrock3t/go-lw-avito/internal/generated/push/v1 PushServiceClient

package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	pushv1 "github.com/ogrock3t/go-lw-avito/internal/generated/push/v1"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

type Gateway struct {
	conn      *grpc.ClientConn
	client    pushv1.PushServiceClient
	policy    retry.Policy
	limiter   *tokenBucket
	decisions metric.Int64Counter
	timeout   time.Duration
	tracer    trace.Tracer
	duration  metric.Float64Histogram
}

func NewGateway(
	cfg config.PushConfig,
	policy retry.Policy,
	tracerProvider trace.TracerProvider,
	meterProvider metric.MeterProvider,
) (*Gateway, error) {
	if cfg.GRPCAddr == "" {
		return nil, fmt.Errorf("push gRPC address is required")
	}
	if cfg.RequestTimeout <= 0 {
		return nil, fmt.Errorf("push timeout must be positive, got %s", cfg.RequestTimeout)
	}

	if cfg.RateLimitRPS <= 0 || cfg.RateLimitBurst <= 0 {
		return nil, fmt.Errorf("push rate and burst must be positive")
	}

	const scope = "github.com/ogrock3t/go-lw-avito/internal/gateway/push"
	meter := meterProvider.Meter(scope)
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, fmt.Errorf("create push rate limit counter: %w", err)
	}
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create push RPC duration histogram: %w", err)
	}

	conn, err := grpc.NewClient(cfg.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}

	return &Gateway{
		conn:      conn,
		client:    pushv1.NewPushServiceClient(conn),
		policy:    policy,
		timeout:   cfg.RequestTimeout,
		limiter:   newTokenBucket(cfg.RateLimitRPS, cfg.RateLimitBurst),
		decisions: decisions,
		tracer:    tracerProvider.Tracer(scope),
		duration:  duration,
	}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	var header, trailer metadata.MD
	return g.policy.Do(ctx, func() error {
		if err := g.waitForToken(ctx); err != nil {
			return err
		}
		header, trailer = nil, nil
		return g.send(ctx, req, grpc.Header(&header), grpc.Trailer(&trailer))
	}, func(err error) retry.Decision {
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			return retry.Decision{Retry: true}
		case codes.ResourceExhausted:
			values := metadata.Join(header, trailer).Get("retry-after")
			if len(values) > 0 {
				return retry.Decision{Retry: true, RetryAfter: values[0]}
			}
			return retry.Decision{Retry: true}
		default:
			return retry.Decision{}
		}
	})
}

func (g *Gateway) waitForToken(ctx context.Context) error {
	err := g.limiter.wait(ctx)
	result := "allowed"
	switch err {
	case context.Canceled:
		result = "canceled"
	case context.DeadlineExceeded:
		result = "deadline_exceeded"
	}
	g.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return err
}

func (g *Gateway) send(ctx context.Context, req *pushv1.SendPushRequest, opts ...grpc.CallOption) error {
	const method = pushv1.PushService_SendPush_FullMethodName
	ctx, span := g.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	md, _ := metadata.FromOutgoingContext(ctx)
	ctx = metadata.NewOutgoingContext(ctx, metadata.Join(md, metadata.New(carrier)))

	started := time.Now()
	_, err := g.client.SendPush(ctx, req, opts...)
	code := status.Code(err)
	codeAttr := attribute.String("rpc.grpc.status_code", code.String())
	span.SetAttributes(codeAttr)
	g.duration.Record(ctx, time.Since(started).Seconds(),
		metric.WithAttributes(attribute.String("rpc.method", method), codeAttr),
	)
	if err == nil {
		return nil
	}

	span.RecordError(err)
	span.SetStatus(otelcodes.Error, code.String())

	switch code {
	case codes.DeadlineExceeded:
		return fmt.Errorf("send position push request: %w: %w", err, context.DeadlineExceeded)
	case codes.Canceled:
		return fmt.Errorf("send position push request: %w: %w", err, context.Canceled)
	default:
		return fmt.Errorf("send position push request: %w", err)
	}
}

func (g *Gateway) Close() error {
	return g.conn.Close()
}
