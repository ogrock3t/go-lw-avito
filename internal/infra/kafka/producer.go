package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
)

const (
	instrumentationScope = "github.com/ogrock3t/go-lw-avito/internal/infra/kafka"
	tripCompletedType    = "trip.completed"
)

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

type Producer struct {
	client    *kgo.Client
	topic     string
	timeout   time.Duration
	logger    *slog.Logger
	tracer    trace.Tracer
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func NewProducer(
	cfg config.BrokerConfig,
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
		kgo.RecordDeliveryTimeout(max(cfg.PublishTimeout, time.Second)),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", err)
	}

	return &Producer{
		client:    client,
		topic:     cfg.EventsTopic,
		timeout:   cfg.PublishTimeout,
		logger:    logger,
		tracer:    tracerProvider.Tracer(instrumentationScope),
		published: published,
		duration:  duration,
	}, nil
}

func (p *Producer) PublishTripCompleted(ctx context.Context, finished trip.Trip) {
	eventID := uuid.New()
	err := p.publishTripCompleted(ctx, finished, eventID)
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "publish trip completed",
			slog.String("trip_id", finished.ID.String()),
			slog.String("event_id", eventID.String()),
			slog.String("topic", p.topic),
			slog.Any("error", err),
		)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", tripCompletedType), attribute.String("result", result)))
}

func (p *Producer) publishTripCompleted(ctx context.Context, finished trip.Trip, eventID uuid.UUID) error {
	record, err := tripCompletedRecord(p.topic, finished, eventID, time.Now())
	if err != nil {
		return err
	}

	return p.Publish(ctx, record)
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

	result := make(chan error, 1)
	p.client.Produce(ctx, record, func(_ *kgo.Record, err error) { result <- err })
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func tripCompletedRecord(topic string, finished trip.Trip, eventID uuid.UUID, occurredAt time.Time) (*kgo.Record, error) {
	if finished.FinishedAt == nil {
		return nil, fmt.Errorf("completed trip is missing its finish time")
	}

	payload, err := json.Marshal(tripCompletedEvent{
		EventID:    eventID,
		EventType:  tripCompletedType,
		TripID:     finished.ID,
		UserID:     finished.UserID,
		DriverID:   finished.DriverID,
		Price:      finished.Price,
		StartedAt:  finished.StartedAt.UTC(),
		FinishedAt: finished.FinishedAt.UTC(),
		OccurredAt: occurredAt.UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("encode trip completed event: %w", err)
	}
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(finished.ID.String()),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(tripCompletedType)},
			{Key: "event_id", Value: []byte(eventID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}, nil
}

func (p *Producer) Close() {
	p.client.Close()
}
