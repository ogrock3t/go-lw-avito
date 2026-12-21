//go:build integration

package outbox

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	"github.com/ogrock3t/go-lw-avito/internal/infra/kafka"
	"github.com/ogrock3t/go-lw-avito/internal/infra/postgres/transaction"
	"github.com/ogrock3t/go-lw-avito/internal/infra/telemetry"
	"github.com/ogrock3t/go-lw-avito/internal/model"
	outboxrepo "github.com/ogrock3t/go-lw-avito/internal/repository/outbox"
	triprepo "github.com/ogrock3t/go-lw-avito/internal/repository/trip"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
	"github.com/ogrock3t/go-lw-avito/internal/usecase/trip/finish"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testDB(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	check(t, err)
	schema := pgx.Identifier{"test_outbox_" + uuid.NewString()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	check(t, err)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := pool.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	_, err = pool.Exec(ctx, `
  CREATE TABLE trips (LIKE public.trips INCLUDING ALL);
  CREATE TABLE trip_status_history (LIKE public.trip_status_history INCLUDING ALL);
  ALTER TABLE trip_status_history ALTER COLUMN id DROP DEFAULT;
  ALTER TABLE trip_status_history ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY;
  CREATE TABLE outbox_events (LIKE public.outbox_events INCLUDING ALL);`)
	check(t, err)
	return ctx, pool
}

func prepareTrip(t *testing.T, ctx context.Context, pool *pgxpool.Pool) (*finish.UseCase, uuid.UUID) {
	t.Helper()
	repo := triprepo.NewRepository(pool)
	active := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), StartedAt: time.Now().Add(-time.Minute), Status: trip.StatusActive}
	check(t, repo.Create(ctx, active))
	metrics, err := telemetry.NewTripMetrics(metricnoop.NewMeterProvider())
	check(t, err)
	return finish.NewUseCase(repo, transaction.NewTxManager(pool), slog.Default(), metrics, outboxrepo.New(pool)), active.ID
}

func TestFinishAndOutboxAreAtomic(t *testing.T) {
	ctx, pool := testDB(t)
	uc, id := prepareTrip(t, ctx, pool)
	_, err := pool.Exec(ctx, "ALTER TABLE outbox_events ADD CONSTRAINT reject_event CHECK (false)")
	check(t, err)
	if _, err := uc.FinishTrip(ctx, id); err == nil {
		t.Fatal("finish succeeded with rejected outbox insert")
	}
	var status string
	var history, events int
	check(t, pool.QueryRow(ctx, `SELECT status,(SELECT count(*) FROM trip_status_history),(SELECT count(*) FROM outbox_events) FROM trips WHERE id=$1`, id).Scan(&status, &history, &events))
	if status != "active" || history != 0 || events != 0 {
		t.Fatalf("partial commit: %s history=%d events=%d", status, history, events)
	}
	_, err = pool.Exec(ctx, "ALTER TABLE outbox_events DROP CONSTRAINT reject_event")
	check(t, err)
	_, err = uc.FinishTrip(ctx, id)
	check(t, err)
	if _, err = uc.FinishTrip(ctx, id); !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("second finish: %v", err)
	}
	check(t, pool.QueryRow(ctx, `
 SELECT status,(SELECT count(*) FROM trip_status_history),
 (SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND aggregate_type='trip'
 AND event_type='trip.completed' AND payload->>'event_id'=id::text
 AND payload->>'trip_id'=aggregate_id::text AND published_at IS NULL)
 FROM trips WHERE id=$1`, id).Scan(&status, &history, &events))
	if status != "completed" || history != 1 || events != 1 {
		t.Fatalf("commit: %s history=%d events=%d", status, history, events)
	}
}

func testWorker(t *testing.T, pool *pgxpool.Pool, p publisher) *Worker {
	t.Helper()
	w, err := New(config.Config{Outbox: config.OutboxConfig{PollInterval: time.Second, BatchSize: 10}, Retry: retry.Policy{Initial: time.Minute, Multiplier: 2, Max: time.Hour}, Database: config.DatabaseConfig{QueryTimeout: 3 * time.Second}, Broker: config.BrokerConfig{PublishTimeout: 5 * time.Second}}, outboxrepo.New(pool), transaction.NewTxManager(pool), p, slog.Default(), metricnoop.NewMeterProvider())
	check(t, err)
	return w
}

func TestReplicasSkipLockedAndRespectTripOrder(t *testing.T) {
	ctx, pool := testDB(t)
	uc, id := prepareTrip(t, ctx, pool)
	_, err := uc.FinishTrip(ctx, id)
	check(t, err)
	// A deferred predecessor must block its successor even without a row lock.
	_, err = pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now()+interval '1 hour'")
	check(t, err)
	second := uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO outbox_events(id,aggregate_type,aggregate_id,event_type,payload,created_at)
 SELECT $1,'trip',aggregate_id,'trip.next','{}',created_at+interval '1 second' FROM outbox_events`, second)
	check(t, err)
	ids, err := outboxrepo.New(pool).Candidates(ctx, 10)
	check(t, err)
	if len(ids) != 0 {
		t.Fatalf("eligible while predecessor deferred: %v", ids)
	}
	_, err = pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now()")
	check(t, err)
	locked := make(chan struct{})
	release := make(chan struct{})
	ctrl := gomock.NewController(t)
	broker := NewMockpublisher(ctrl)
	first := testWorker(t, pool, broker)
	broker.EXPECT().PublishEvent(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, e model.OutboxEvent) error {
		if e.ID == second {
			t.Error("second event in first batch")
			return nil
		}
		close(locked)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	done := make(chan error, 1)
	go func() { done <- first.poll(ctx) }()
	select {
	case <-locked:
	case err := <-done:
		t.Fatalf("worker returned before locking: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	other, otherID := prepareTrip(t, ctx, pool)
	_, err = other.FinishTrip(ctx, otherID)
	check(t, err)
	var sent []model.OutboxEvent
	otherBroker := NewMockpublisher(ctrl)
	otherBroker.EXPECT().PublishEvent(gomock.Any(), gomock.Any()).Times(2).DoAndReturn(func(_ context.Context, e model.OutboxEvent) error { sent = append(sent, e); return nil })
	replica := testWorker(t, pool, otherBroker)
	err = replica.poll(ctx)
	close(release)
	check(t, <-done)
	check(t, err)
	if len(sent) != 1 || sent[0].AggregateID != otherID {
		t.Fatalf("replica sent %v while first trip locked", sent)
	}
	check(t, replica.poll(ctx))
	check(t, replica.poll(ctx))
	if len(sent) != 2 || sent[1].ID != second {
		t.Fatalf("unexpected delivery order: %v", sent)
	}
}

func TestBrokerRecovery(t *testing.T) {
	t.Run("unreachable broker", func(t *testing.T) { testBrokerRecovery(t, true) })
	t.Run("same producer after topic becomes available", func(t *testing.T) { testBrokerRecovery(t, false) })
}

func testBrokerRecovery(t *testing.T, unreachable bool) {
	ctx, pool := testDB(t)
	uc, id := prepareTrip(t, ctx, pool)
	_, err := uc.FinishTrip(ctx, id)
	check(t, err)
	topic := "trip.events.outbox.test." + uuid.NewString()
	newProducer := func(brokers []string, timeout time.Duration) *kafka.Producer {
		cfg := config.BrokerConfig{Brokers: brokers, EventsTopic: topic, PublishTimeout: timeout}
		p, err := kafka.NewProducer(cfg, retry.Policy{MaxAttempts: 1}, slog.Default(), tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
		check(t, err)
		t.Cleanup(p.Close)
		return p
	}
	brokers := strings.Split(os.Getenv("BROKER_BROKERS"), ",")
	recovered := testWorker(t, pool, newProducer(brokers, 5*time.Second))
	failed := recovered
	if unreachable {
		failed = testWorker(t, pool, newProducer([]string{"127.0.0.1:0"}, 200*time.Millisecond))
	}
	check(t, failed.poll(ctx))
	check(t, failed.poll(ctx))
	var payload []byte
	var pending bool
	check(t, pool.QueryRow(ctx, `SELECT payload, attempts=1 AND last_error<>'' AND published_at IS NULL
 AND next_attempt_at>now()+interval '50 seconds' FROM outbox_events`).Scan(&payload, &pending))
	if !pending {
		t.Fatal("failed delivery not deferred")
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	check(t, err)
	defer client.Close()
	admin := kadm.NewClient(client)
	_, err = admin.CreateTopic(ctx, 1, 1, nil, topic)
	check(t, err)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := admin.DeleteTopic(cleanup, topic); err != nil {
			t.Error(err)
		}
	}()
	_, err = pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now()")
	check(t, err)
	check(t, recovered.poll(ctx))
	var published bool
	check(t, pool.QueryRow(ctx, "SELECT published_at IS NOT NULL AND last_error IS NULL AND attempts=1 FROM outbox_events").Scan(&published))
	if !published {
		t.Fatal("delivery was not confirmed")
	}
	fetches := client.PollRecords(ctx, 1)
	check(t, fetches.Err())
	records := fetches.Records()
	if len(records) != 1 || string(records[0].Key) != id.String() || !bytes.Equal(records[0].Value, payload) {
		t.Fatalf("unexpected Kafka delivery: %v", records)
	}
}
