package kafka

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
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
	eventID := uuid.New()
	record, err := tripCompletedRecord("trip.events.v1", finished, eventID, occurredAt)
	if err != nil {
		t.Fatal(err)
	}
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
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	var logs bytes.Buffer
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	producer, err := NewProducer(config.BrokerConfig{
		Brokers: []string{listener.Addr().String()}, EventsTopic: "trip.events.v1", PublishTimeout: 100 * time.Millisecond,
	}, slog.New(slog.NewJSONHandler(&logs, nil)), tracenoop.NewTracerProvider(), meterProvider)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	finishedAt := time.Now().UTC()
	producer.PublishTripCompleted(t.Context(), trip.Trip{
		ID: uuid.New(), StartedAt: finishedAt.Add(-time.Hour), FinishedAt: &finishedAt, Status: trip.StatusCompleted,
	})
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
}
