//go:build integration

package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/infra/kafka"
	"github.com/ogrock3t/go-lw-avito/internal/infra/postgres"
	"github.com/ogrock3t/go-lw-avito/internal/infra/postgres/transaction"
	"github.com/ogrock3t/go-lw-avito/internal/infra/telemetry"
	"github.com/ogrock3t/go-lw-avito/internal/model"
	triprepo "github.com/ogrock3t/go-lw-avito/internal/repository/trip"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
	"github.com/ogrock3t/go-lw-avito/internal/usecase/trip/create"
)

func TestCreateTripCommandThroughKafka(t *testing.T) {
	databaseURL, brokers := os.Getenv("DATABASE_URL"), os.Getenv("BROKER_BROKERS")
	if databaseURL == "" || brokers == "" {
		t.Fatal("DATABASE_URL and BROKER_BROKERS must be set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := tracer.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("close trace provider: %v", err)
		}
	})
	pool, err := postgres.NewPool(ctx, config.DatabaseConfig{
		URL: databaseURL, MaxConns: 2, MaxConnLifetime: time.Minute, ConnectTimeout: 5 * time.Second,
	}, tracer, metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatalf("open PostgreSQL pool: %v", err)
	}
	t.Cleanup(pool.Close)
	first, firstID, firstInput := validCommand()
	next, nextID, nextInput := validCommand()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DELETE FROM trips WHERE driver_id = ANY($1)",
			[]uuid.UUID{firstInput.DriverID, nextInput.DriverID}); err != nil {
			t.Errorf("clean up test trips: %v", err)
		}
	})

	cfg, client, admin := newCommandTestBroker(t, ctx, strings.Split(brokers, ","), 1)
	producer := startCommandTestConsumer(t, ctx, pool, cfg, tracer)
	first.Topic, next.Topic = cfg.CommandsTopic, cfg.CommandsTopic
	if err := producer.Publish(ctx, first); err != nil {
		t.Fatalf("publish first command: %v", err)
	}
	waitForCommandCommit(t, ctx, admin, cfg, first.Partition, first.Offset+1)
	assertCommandTrip(t, ctx, pool, firstID, firstInput)
	assertCommandTrace(t, recorder.Ended())

	duplicate := &kgo.Record{Topic: cfg.CommandsTopic, Key: first.Key, Value: first.Value}
	invalid := &kgo.Record{Topic: cfg.CommandsTopic, Key: next.Key, Value: []byte("{"), Headers: first.Headers}
	if err := client.ProduceSync(ctx, duplicate, invalid, next).FirstErr(); err != nil {
		t.Fatalf("publish duplicate, invalid and next commands: %v", err)
	}
	waitForCommandCommit(t, ctx, admin, cfg, next.Partition, next.Offset+1)
	assertCommandTrip(t, ctx, pool, firstID, firstInput)
	assertCommandTrip(t, ctx, pool, nextID, nextInput)
	assertCommandDLQ(t, ctx, admin, cfg, invalid)
}

func TestKafkaConsumerKeepsFastPartitionMoving(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS must be set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg, client, admin := newCommandTestBroker(t, ctx, strings.Split(brokers, ","), 2)

	slowStarted, releaseSlow := make(chan struct{}), make(chan struct{})
	slowProcessed := make(chan int64, 2)
	var slowAttempts atomic.Int32
	startKafkaCommandConsumer(t, ctx, cfg, tracenoop.NewTracerProvider(), func(workCtx context.Context, record *kgo.Record) (string, error) {
		if record.Partition == 1 {
			return "ok", nil
		}
		if record.Offset == 0 && slowAttempts.Add(1) == 1 {
			close(slowStarted)
			select {
			case <-releaseSlow:
				return "", errors.New("DLQ write not confirmed")
			case <-workCtx.Done():
				return "", workCtx.Err()
			}
		}
		select {
		case slowProcessed <- record.Offset:
			return "ok", nil
		case <-workCtx.Done():
			return "", workCtx.Err()
		}
	})

	if err := client.ProduceSync(ctx, &kgo.Record{Topic: cfg.CommandsTopic, Partition: 0}).FirstErr(); err != nil {
		t.Fatalf("publish first command to slow partition: %v", err)
	}
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatalf("wait for slow partition handler: %v", ctx.Err())
	}

	for i := int64(1); i <= 2; i++ {
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: cfg.CommandsTopic, Partition: 1}).FirstErr(); err != nil {
			t.Fatalf("publish command to fast partition: %v", err)
		}
		waitForCommandCommit(t, ctx, admin, cfg, 1, i)
	}
	if err := client.ProduceSync(ctx, &kgo.Record{Topic: cfg.CommandsTopic, Partition: 0}).FirstErr(); err != nil {
		t.Fatalf("publish next command to slow partition: %v", err)
	}
	close(releaseSlow)
	waitForCommandCommit(t, ctx, admin, cfg, 0, 2)
	if len(slowProcessed) != 2 || slowAttempts.Load() != 2 {
		t.Fatalf("slow partition processed %d records with %d attempts for the first, want 2 records and 2 attempts",
			len(slowProcessed), slowAttempts.Load())
	}
	if first, next := <-slowProcessed, <-slowProcessed; first != 0 || next != 1 {
		t.Errorf("slow partition processed offsets %d, %d, want 0, 1", first, next)
	}
}

func newCommandTestBroker(t *testing.T, ctx context.Context, brokers []string, partitions int32) (config.BrokerConfig, *kgo.Client, *kadm.Client) {
	t.Helper()

	suffix := ".integration." + uuid.NewString()
	cfg := config.BrokerConfig{
		Brokers: brokers, EventsTopic: "trip.events.v1" + suffix,
		CommandsTopic: testCommandsTopic + suffix, CommandsDLQTopic: testDLQTopic + suffix,
		ConsumerGroup: "trip-service" + suffix, ConsumerWorkers: 2,
		ConsumerTimeout: 3 * time.Second, PublishTimeout: 5 * time.Second,
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatalf("create Kafka test client: %v", err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	topics := []string{cfg.CommandsTopic, cfg.CommandsDLQTopic}
	created, err := admin.CreateTopics(ctx, partitions, 1, nil, topics...)
	if err != nil || created.Error() != nil {
		t.Fatalf("create Kafka test topics: %v", errors.Join(err, created.Error()))
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.DeleteGroup(ctx, cfg.ConsumerGroup); err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			t.Errorf("delete Kafka test group: %v", err)
		}
		deleted, err := admin.DeleteTopics(ctx, topics...)
		if err := errors.Join(err, deleted.Error()); err != nil {
			t.Errorf("delete Kafka test topics: %v", err)
		}
	})
	return cfg, client, admin
}

func startCommandTestConsumer(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, cfg config.BrokerConfig, tracer trace.TracerProvider,
) *kafka.Producer {
	t.Helper()

	logger := slog.Default()
	meter := metricnoop.NewMeterProvider()
	metrics, err := telemetry.NewTripMetrics(meter)
	if err != nil {
		t.Fatalf("create trip metrics: %v", err)
	}
	creator := create.NewUseCase(triprepo.NewRepository(pool), transaction.NewTxManager(pool), logger, metrics)
	producer, err := kafka.NewProducer(cfg, retry.Policy{MaxAttempts: 1}, logger, tracer, meter)
	if err != nil {
		t.Fatalf("create DLQ producer: %v", err)
	}
	t.Cleanup(producer.Close)
	handler := NewHandler(creator, producer, cfg.CommandsDLQTopic, 5*time.Second, logger)
	startKafkaCommandConsumer(t, ctx, cfg, tracer, handler.Handle)
	return producer
}

func startKafkaCommandConsumer(
	t *testing.T,
	ctx context.Context,
	cfg config.BrokerConfig,
	tracer trace.TracerProvider,
	handle func(context.Context, *kgo.Record) (string, error),
) {
	t.Helper()

	consumer, err := kafka.NewConsumer(ctx, cfg, handle, slog.Default(), tracer, metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatalf("create Kafka consumer: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := consumer.Close(ctx); err != nil {
			t.Errorf("close Kafka consumer: %v", err)
		}
	})
	consumer.Start(ctx)
}

func waitForCommandCommit(t *testing.T, ctx context.Context, admin *kadm.Client, cfg config.BrokerConfig, partition int32, want int64) {
	t.Helper()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		groups, err := admin.Lag(ctx, cfg.ConsumerGroup)
		group := groups[cfg.ConsumerGroup]
		if lag, ok := group.Lag.Lookup(cfg.CommandsTopic, partition); err == nil && group.Error() == nil && ok &&
			lag.Err == nil && lag.Commit.At == want && lag.Lag == 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("partition %d: waiting for committed offset %d and lag 0: %v", partition, want, ctx.Err())
		case <-ticker.C:
		}
	}
}

func assertCommandTrip(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, want model.CreateTripInput) {
	t.Helper()

	var got model.CreateTripInput
	var status string
	var count int
	err := pool.QueryRow(ctx, `SELECT t.user_id, t.driver_id, t.start_latitude, t.start_longitude,
		t.end_latitude, t.end_longitude, t.price, t.status, (SELECT count(*) FROM trips WHERE driver_id = t.driver_id)
		FROM processed_commands c JOIN trips t ON t.id = c.trip_id WHERE c.command_id = $1`, id).
		Scan(&got.UserID, &got.DriverID, &got.StartLatitude, &got.StartLongitude,
			&got.EndLatitude, &got.EndLongitude, &got.Price, &status, &count)
	if err != nil {
		t.Fatalf("read trip created by command %s: %v", id, err)
	}
	if got != want || status != "active" || count != 1 {
		t.Fatalf("command %s: got trip %+v, status %q and count %d; want %+v, active and one trip", id, got, status, count, want)
	}
}

func assertCommandTrace(t *testing.T, spans []sdktrace.ReadOnlySpan) {
	t.Helper()

	var publish, consume sdktrace.ReadOnlySpan
	for _, span := range spans {
		switch span.Name() {
		case "publish":
			publish = span
		case "consume":
			consume = span
		}
	}
	if publish == nil || consume == nil {
		t.Fatal("expected publish and consume spans")
	}
	if !consume.Parent().IsRemote() || consume.Parent().SpanID() != publish.SpanContext().SpanID() ||
		consume.SpanContext().TraceID() != publish.SpanContext().TraceID() {
		t.Fatal("consume span must continue the publish trace from a Kafka header")
	}
	for _, span := range spans {
		if span.Parent().SpanID() != consume.SpanContext().SpanID() || span.SpanContext().TraceID() != consume.SpanContext().TraceID() {
			continue
		}
		for _, attr := range span.Attributes() {
			if attr.Key == "db.collection.name" && attr.Value.AsString() == "trips" {
				return
			}
		}
	}
	t.Error("no PostgreSQL trip span descended from the consume span")
}

func assertCommandDLQ(t *testing.T, ctx context.Context, admin *kadm.Client, cfg config.BrokerConfig, invalid *kgo.Record) {
	t.Helper()

	offsets, err := admin.ListEndOffsets(ctx, cfg.CommandsDLQTopic)
	end, ok := offsets.Lookup(cfg.CommandsDLQTopic, 0)
	if err != nil || !ok || end.Err != nil || end.Offset != 1 {
		t.Fatalf("DLQ must contain only the invalid command, got end offset %+v, error %v", end, err)
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{cfg.CommandsDLQTopic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatalf("create DLQ reader: %v", err)
	}
	defer reader.Close()
	fetches := reader.PollRecords(ctx, 1)
	if errs := fetches.Errors(); len(errs) != 0 {
		t.Fatalf("read DLQ: %v", errs)
	}
	records := fetches.Records()
	if len(records) != 1 || string(records[0].Key) != string(invalid.Key) || string(records[0].Value) != string(invalid.Value) {
		t.Fatalf("DLQ does not contain the original invalid command: %+v", records)
	}
	headers := make(map[string]string, len(records[0].Headers))
	for _, header := range records[0].Headers {
		headers[header.Key] = string(header.Value)
	}
	for _, header := range invalid.Headers {
		if headers[header.Key] != string(header.Value) {
			t.Errorf("DLQ changed original header %s", header.Key)
		}
	}
	if headers["dlq.reason"] != "invalid_json" || headers["dlq.error"] == "" ||
		headers["dlq.original_topic"] != cfg.CommandsTopic ||
		headers["dlq.original_partition"] != strconv.FormatInt(int64(invalid.Partition), 10) ||
		headers["dlq.original_offset"] != strconv.FormatInt(invalid.Offset, 10) {
		t.Errorf("unexpected DLQ headers: %v", headers)
	}
	if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
		t.Errorf("invalid DLQ timestamp: %v", err)
	}
}
