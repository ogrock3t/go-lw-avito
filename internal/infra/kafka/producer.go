//go:generate go tool mockgen -source=$GOFILE -destination=producer_mocks_test.go -package=kafka

package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/model"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

const instrumentationScope = "github.com/ogrock3t/go-lw-avito/internal/infra/kafka"

type recordProducer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
	Close()
}

type Producer struct {
	client    recordProducer
	policy    retry.Policy
	topic     string
	timeout   time.Duration
	logger    *slog.Logger
	tracer    trace.Tracer
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func NewProducer(
	cfg config.BrokerConfig,
	policy retry.Policy,
	logger *slog.Logger,
	tracerProvider trace.TracerProvider,
	meterProvider metric.MeterProvider,
) (*Producer, error) {
	meter := meterProvider.Meter(instrumentationScope)
	published, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("create event counter: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create publish duration histogram: %w", err)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RecordRetries(0),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.RecordDeliveryTimeout(max(cfg.PublishTimeout, time.Second)),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", err)
	}

	return &Producer{
		client:    client,
		policy:    policy,
		topic:     cfg.EventsTopic,
		timeout:   cfg.PublishTimeout,
		logger:    logger,
		tracer:    tracerProvider.Tracer(instrumentationScope),
		published: published,
		duration:  duration,
	}, nil
}

func (p *Producer) PublishEvent(ctx context.Context, event model.OutboxEvent) error {
	err := p.Publish(ctx, eventRecord(p.topic, event))
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "publish trip completed", slog.String("trip_id", event.AggregateID.String()), slog.String("event_id", event.ID.String()), slog.String("topic", p.topic), slog.Any("error", err))
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.Type), attribute.String("result", result)))
	return err
}

func (p *Producer) Publish(ctx context.Context, record *kgo.Record) (err error) {
	destination := attribute.String("messaging.destination.name", record.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(destination))
	defer span.End()

	traceHeaders := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, traceHeaders)
	for _, header := range record.Headers {
		delete(traceHeaders, header.Key)
	}
	for key, value := range traceHeaders {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}

	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	started := time.Now()
	defer func() {
		p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(destination))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "publish Kafka record")
		}
	}()

	return p.policy.Do(ctx, func() error {
		attempt := *record
		return p.produce(ctx, &attempt)
	}, classifyPublishError)
}

func classifyPublishError(err error) retry.Decision {
	var networkErr net.Error
	return retry.Decision{Retry: kerr.IsRetriable(err) || errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.Is(err, kgo.ErrRecordRetries) || (errors.As(err, &networkErr) && networkErr.Timeout())}
}

func (p *Producer) produce(ctx context.Context, record *kgo.Record) error {
	result := make(chan error, 1)
	p.client.Produce(ctx, record, func(_ *kgo.Record, err error) { result <- err })
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func eventRecord(topic string, event model.OutboxEvent) *kgo.Record {
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(event.AggregateID.String()),
		Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.Type)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}
}

func (p *Producer) Close() {
	p.client.Close()
}
