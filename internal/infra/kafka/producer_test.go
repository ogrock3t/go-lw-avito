package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	"github.com/ogrock3t/go-lw-avito/internal/model"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

const expectedTripCompletedType = "trip.completed"

func TestTripCompletedRecord(t *testing.T) {
	zone := time.FixedZone("MSK", 3*60*60)
	startedAt := time.Date(2026, 8, 24, 15, 0, 0, 0, zone)
	finishedAt := startedAt.Add(18 * time.Minute)
	occurredAt := finishedAt.Add(time.Second)
	finished := trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450,
		StartedAt: startedAt, FinishedAt: &finishedAt, Status: trip.StatusCompleted,
	}
	event, err := model.NewTripCompletedEvent(finished, occurredAt)
	if err != nil {
		t.Fatal(err)
	}
	eventID := event.ID
	record := eventRecord("trip.events.v1", event)
	if record.Topic != "trip.events.v1" || string(record.Key) != finished.ID.String() {
		t.Errorf("unexpected topic or key: %s %s", record.Topic, record.Key)
	}

	wantHeaders := map[string]string{
		"event_type":   expectedTripCompletedType,
		"event_id":     eventID.String(),
		"content-type": "application/json",
	}
	if len(record.Headers) != len(wantHeaders) {
		t.Fatalf("headers = %v, want %v", record.Headers, wantHeaders)
	}
	for _, h := range record.Headers {
		if want, ok := wantHeaders[h.Key]; !ok || string(h.Value) != want {
			t.Errorf("unexpected header %s=%q", h.Key, h.Value)
		}
		delete(wantHeaders, h.Key)
	}

	var body struct {
		EventID    string `json:"event_id"`
		EventType  string `json:"event_type"`
		TripID     string `json:"trip_id"`
		UserID     string `json:"user_id"`
		DriverID   string `json:"driver_id"`
		Price      int64  `json:"price"`
		StartedAt  string `json:"started_at"`
		FinishedAt string `json:"finished_at"`
		OccurredAt string `json:"occurred_at"`
	}
	if err := json.Unmarshal(record.Value, &body); err != nil {
		t.Fatal(err)
	}
	if body.EventID != eventID.String() || body.EventType != expectedTripCompletedType || body.TripID != finished.ID.String() ||
		body.UserID != finished.UserID.String() || body.DriverID != finished.DriverID.String() || body.Price != finished.Price ||
		body.StartedAt != "2026-08-24T12:00:00Z" || body.FinishedAt != "2026-08-24T12:18:00Z" ||
		body.OccurredAt != "2026-08-24T12:18:01Z" {
		t.Errorf("unexpected event body: %s", record.Value)
	}
}

func TestProducerReportsBrokerTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		reader := sdkmetric.NewManualReader()
		meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := meterProvider.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		meter := meterProvider.Meter(instrumentationScope)
		published, err := meter.Int64Counter("tripgo.events.published")
		if err != nil {
			t.Fatal(err)
		}
		duration, err := meter.Float64Histogram("messaging.publish.duration")
		if err != nil {
			t.Fatal(err)
		}
		client := NewMockrecordProducer(gomock.NewController(t))
		client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(ctx context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
			go func() { <-ctx.Done(); done(r, ctx.Err()) }()
		})
		producer := Producer{
			client:    client,
			topic:     "trip.events.v1",
			timeout:   100 * time.Millisecond,
			policy:    retry.Policy{MaxAttempts: 3},
			logger:    slog.New(slog.NewJSONHandler(&logs, nil)),
			tracer:    tracenoop.NewTracerProvider().Tracer("test"),
			published: published,
			duration:  duration,
		}
		finishedAt := time.Now().UTC()
		event, err := model.NewTripCompletedEvent(trip.Trip{
			ID: uuid.New(), StartedAt: finishedAt.Add(-time.Hour), FinishedAt: &finishedAt, Status: trip.StatusCompleted,
		}, finishedAt)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := producer.PublishEvent(t.Context(), event); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != producer.timeout {
			t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
		}
		if !bytes.Contains(logs.Bytes(), []byte(`"level":"ERROR"`)) ||
			!bytes.Contains(logs.Bytes(), []byte(`"msg":"publish trip completed"`)) {
			t.Errorf("missing publish error log: %s", &logs)
		}

		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		for _, scope := range data.ScopeMetrics {
			for _, item := range scope.Metrics {
				if item.Name != "tripgo.events.published" {
					continue
				}
				points := item.Data.(metricdata.Sum[int64]).DataPoints
				if len(points) != 1 || points[0].Value != 1 {
					t.Fatalf("unexpected publish counter points: %v", points)
				}
				result, _ := points[0].Attributes.Value(attribute.Key("result"))
				eventType, _ := points[0].Attributes.Value(attribute.Key("event_type"))
				if result.AsString() != "error" || eventType.AsString() != expectedTripCompletedType {
					t.Errorf("unexpected publish counter attributes: %v", points[0].Attributes)
				}
				return
			}
		}
		t.Error("publish counter is missing")
	})
}
