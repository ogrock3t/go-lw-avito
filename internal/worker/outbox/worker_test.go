package outbox

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/model"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

func workerConfig() config.Config {
	return config.Config{
		Outbox:   config.OutboxConfig{PollInterval: time.Second, BatchSize: 5},
		Database: config.DatabaseConfig{QueryTimeout: 3 * time.Second},
		Broker:   config.BrokerConfig{PublishTimeout: time.Second},
		Retry:    retry.Policy{Initial: 100 * time.Millisecond, Multiplier: 2, Max: time.Second},
	}
}

func TestWorkerPollsAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := provider.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctrl := gomock.NewController(t)
		repo, tx, broker := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl)
		event := model.OutboxEvent{ID: uuid.New(), Attempts: 2}
		cfg := workerConfig()
		anyCtx := gomock.Any()
		tx.EXPECT().Do(anyCtx, gomock.Any()).Times(2).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("transaction without deadline")
			}
			return fn(ctx)
		})
		repo.EXPECT().Candidates(anyCtx, 5).Times(2).Return([]uuid.UUID{event.ID}, nil)
		repo.EXPECT().Lock(anyCtx, event.ID).Times(2).Return(&event, nil)
		gomock.InOrder(
			broker.EXPECT().PublishEvent(anyCtx, event).Return(errors.New("offline")),
			repo.EXPECT().Reschedule(anyCtx, event.ID, "offline", 400*time.Millisecond).Return(nil),
			repo.EXPECT().Stats(anyCtx).Return(int64(1), 3.5, nil),
			broker.EXPECT().PublishEvent(anyCtx, event).Return(nil),
			repo.EXPECT().MarkPublished(anyCtx, event.ID).Return(nil),
			repo.EXPECT().Stats(anyCtx).Return(int64(0), float64(0), nil),
		)
		worker, err := New(cfg, repo, tx, broker, slog.Default(), provider)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { defer close(done); worker.Run(ctx) }()
		synctest.Wait()
		<-time.After(cfg.Outbox.PollInterval)
		synctest.Wait()
		assertMetrics(t, reader, 1, 3.5, map[string]int64{"error": 1})
		<-time.After(cfg.Outbox.PollInterval)
		synctest.Wait()
		cancel()
		<-done
		assertMetrics(t, reader, 0, 0, map[string]int64{"error": 1, "ok": 1})
	})
}

func assertMetrics(t *testing.T, reader *sdkmetric.ManualReader, pending int64, age float64, results map[string]int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	gotPending, gotAge := int64(-1), -1.0
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, item := range scope.Metrics {
			switch item.Name {
			case "tripgo.outbox.pending":
				gotPending = item.Data.(metricdata.Gauge[int64]).DataPoints[0].Value
			case "tripgo.outbox.age":
				gotAge = item.Data.(metricdata.Gauge[float64]).DataPoints[0].Value
			case "tripgo.outbox.published":
				for _, point := range item.Data.(metricdata.Sum[int64]).DataPoints {
					result, _ := point.Attributes.Value(attribute.Key("result"))
					got[result.AsString()] = point.Value
				}
			}
		}
	}
	if gotPending != pending || gotAge != age || !maps.Equal(got, results) {
		t.Fatalf("pending=%d age=%v published=%v", gotPending, gotAge, got)
	}
}

func TestDatabaseTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		repo := NewMockrepository(ctrl)
		repo.EXPECT().Candidates(gomock.Any(), 5).DoAndReturn(func(ctx context.Context, _ int) ([]uuid.UUID, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		repo.EXPECT().Stats(gomock.Any()).Return(int64(0), float64(0), nil)
		cfg := workerConfig()
		worker, err := New(cfg, repo, NewMocktxManager(ctrl), NewMockpublisher(ctrl), slog.Default(), metricnoop.NewMeterProvider())
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		err = worker.poll(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != cfg.Database.QueryTimeout {
			t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func newTestWorker(t *testing.T, transactions int) (*Worker, *Mockrepository, *Mockpublisher) {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo, tx, broker := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).Times(transactions).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	w, err := New(workerConfig(), repo, tx, broker, slog.Default(), metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	return w, repo, broker
}

func TestPollContinuesAfterMarkPublishedFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, repo, broker := newTestWorker(t, 2)
		first, second := model.OutboxEvent{ID: uuid.New()}, model.OutboxEvent{ID: uuid.New()}
		failure := errors.New("write failed")
		ctx := gomock.Any()
		gomock.InOrder(
			repo.EXPECT().Candidates(ctx, 5).Return([]uuid.UUID{first.ID, second.ID}, nil),
			repo.EXPECT().Lock(ctx, first.ID).Return(&first, nil),
			broker.EXPECT().PublishEvent(ctx, first).Return(nil),
			repo.EXPECT().MarkPublished(ctx, first.ID).DoAndReturn(func(context.Context, uuid.UUID) error {
				<-time.After(w.cfg.PollInterval)
				return failure
			}),
			repo.EXPECT().Stats(ctx).Return(int64(2), 1.0, nil),
			repo.EXPECT().Lock(ctx, second.ID).Return(&second, nil),
			broker.EXPECT().PublishEvent(ctx, second).Return(nil),
			repo.EXPECT().MarkPublished(ctx, second.ID).Return(nil),
			repo.EXPECT().Stats(ctx).Return(int64(1), 1.0, nil),
		)
		if err := w.poll(t.Context()); !errors.Is(err, failure) {
			t.Fatalf("lost update failure: %v", err)
		}
	})
}

func TestCancelDuringPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, repo, broker := newTestWorker(t, 1)
		event := model.OutboxEvent{ID: uuid.New()}
		repo.EXPECT().Candidates(gomock.Any(), 5).Return([]uuid.UUID{event.ID}, nil)
		repo.EXPECT().Lock(gomock.Any(), event.ID).Return(&event, nil)
		started := make(chan struct{})
		broker.EXPECT().PublishEvent(gomock.Any(), event).DoAndReturn(func(ctx context.Context, _ model.OutboxEvent) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- w.poll(ctx) }()
		<-started
		start := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || time.Since(start) != 0 {
			t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestRescheduleBackoff(t *testing.T) {
	delays := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second, time.Second}
	w, repo, broker := newTestWorker(t, len(delays))
	id := uuid.New()
	for attempt, delay := range delays {
		event := model.OutboxEvent{ID: id, Attempts: attempt}
		repo.EXPECT().Lock(gomock.Any(), id).Return(&event, nil)
		broker.EXPECT().PublishEvent(gomock.Any(), event).Return(errors.New("offline"))
		repo.EXPECT().Reschedule(gomock.Any(), id, "offline", delay).Return(nil)
		if err := w.process(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
}
