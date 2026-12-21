//go:generate go tool mockgen -source=$GOFILE -destination=mocks_test.go -package=outbox

package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/model"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

type repository interface {
	Candidates(context.Context, int) ([]uuid.UUID, error)
	Lock(context.Context, uuid.UUID) (*model.OutboxEvent, error)
	MarkPublished(context.Context, uuid.UUID) error
	Reschedule(context.Context, uuid.UUID, string, time.Duration) error
	Stats(context.Context) (int64, float64, error)
}

type txManager interface {
	Do(context.Context, func(context.Context) error) error
}

type publisher interface {
	PublishEvent(context.Context, model.OutboxEvent) error
}

type Worker struct {
	cfg                       config.OutboxConfig
	dbTimeout, publishTimeout time.Duration
	policy                    retry.Policy
	repo                      repository
	tx                        txManager
	producer                  publisher
	logger                    *slog.Logger
	pending                   metric.Int64Gauge
	age                       metric.Float64Gauge
	published                 metric.Int64Counter
}

func New(settings config.Config, repo repository, tx txManager, producer publisher, logger *slog.Logger, provider metric.MeterProvider) (*Worker, error) {
	cfg := settings.Outbox
	if settings.Database.QueryTimeout <= 0 || settings.Broker.PublishTimeout <= 0 {
		return nil, fmt.Errorf("outbox timeouts must be positive")
	}
	if cfg.BatchSize <= 0 || cfg.PollInterval <= 0 {
		return nil, fmt.Errorf("outbox batch size and poll interval must be positive")
	}
	meter := provider.Meter("github.com/ogrock3t/go-lw-avito/internal/worker/outbox")
	pending, err := meter.Int64Gauge("tripgo.outbox.pending")
	if err != nil {
		return nil, err
	}
	age, err := meter.Float64Gauge("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	published, err := meter.Int64Counter("tripgo.outbox.published")
	if err != nil {
		return nil, err
	}
	return &Worker{
		cfg: cfg, policy: settings.Retry,
		dbTimeout:      settings.Database.QueryTimeout,
		publishTimeout: settings.Broker.PublishTimeout,
		repo:           repo, tx: tx, producer: producer, logger: logger,
		pending: pending, age: age, published: published,
	}, nil
}

func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.poll(ctx); err != nil && ctx.Err() == nil {
				w.logger.ErrorContext(ctx, "poll outbox", slog.Any("error", err))
			}
		}
	}
}

func (w *Worker) poll(ctx context.Context) error {
	batchErr := w.publishBatch(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.Join(batchErr, w.recordStats(ctx))
}

func (w *Worker) publishBatch(ctx context.Context) error {
	lastStats := time.Now()
	query, cancel := context.WithTimeout(ctx, w.dbTimeout)
	ids, err := w.repo.Candidates(query, w.cfg.BatchSize)
	cancel()
	if err != nil {
		return fmt.Errorf("read outbox candidates: %w", err)
	}
	var batchErr error
	for i, id := range ids {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if i > 0 && time.Since(lastStats) >= w.cfg.PollInterval {
			batchErr = errors.Join(batchErr, w.recordStats(ctx))
			lastStats = time.Now()
		}
		if err := w.process(ctx, id); err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("process outbox event %s: %w", id, err))
		}
	}
	return batchErr
}

func (w *Worker) recordStats(ctx context.Context) error {
	stats, stop := context.WithTimeout(ctx, w.dbTimeout)
	defer stop()
	count, age, err := w.repo.Stats(stats)
	if err != nil {
		return fmt.Errorf("read outbox stats: %w", err)
	}
	w.pending.Record(ctx, count)
	w.age.Record(ctx, age)
	return nil
}

func (w *Worker) process(ctx context.Context, id uuid.UUID) error {
	txCtx, cancel := context.WithTimeout(ctx, 2*w.dbTimeout+w.publishTimeout)
	defer cancel()
	return w.tx.Do(txCtx, func(ctx context.Context) error {
		query, stop := context.WithTimeout(ctx, w.dbTimeout)
		event, err := w.repo.Lock(query, id)
		stop()
		if err != nil || event == nil {
			return err
		}
		send, finish := context.WithTimeout(ctx, w.publishTimeout)
		err = w.producer.PublishEvent(send, *event)
		finish()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		update, done := context.WithTimeout(ctx, w.dbTimeout)
		defer done()
		if err != nil {
			w.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "error")))
			return w.repo.Reschedule(update, id, err.Error(), w.policy.Delay(event.Attempts))
		}
		w.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "ok")))
		return w.repo.MarkPublished(update, id)
	})
}
