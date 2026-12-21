package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	"github.com/ogrock3t/go-lw-avito/internal/infra/postgres/transaction"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

type Repository struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Repository { return &Repository{pool: pool} }

func (r *Repository) EnqueueTripCompleted(ctx context.Context, finished trip.Trip) error {
	event, err := model.NewTripCompletedEvent(finished, time.Now().UTC())
	if err != nil {
		return err
	}

	_, err = transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx, `
 INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
 SELECT $1, 'trip', $2, $3, $4,
        greatest(clock_timestamp(), max(created_at) + interval '1 microsecond')
 FROM outbox_events
 WHERE aggregate_type='trip' AND aggregate_id=$2 AND published_at IS NULL`, event.ID, event.AggregateID, event.Type, event.Payload)
	if err != nil {
		return fmt.Errorf("enqueue trip completed: %w", err)
	}
	return nil
}

const ready = `
 WHERE e.published_at IS NULL AND e.next_attempt_at <= now()
 AND NOT EXISTS (
   SELECT 1 FROM outbox_events prev
   WHERE prev.published_at IS NULL
     AND prev.aggregate_type=e.aggregate_type AND prev.aggregate_id=e.aggregate_id
     AND (prev.created_at,prev.id) < (e.created_at,e.id)
 )`

func (r *Repository) Candidates(ctx context.Context, limit int) ([]uuid.UUID, error) {
	rows, err := r.pool.Query(ctx, `SELECT e.id FROM outbox_events e`+ready+`
 ORDER BY e.next_attempt_at,e.created_at,e.id LIMIT $1 FOR UPDATE OF e SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("select outbox candidates: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

func (r *Repository) Lock(ctx context.Context, id uuid.UUID) (*model.OutboxEvent, error) {
	var event model.OutboxEvent
	err := transaction.ExecutorFromContext(ctx, r.pool).QueryRow(ctx, `
 SELECT e.id,e.aggregate_id,e.event_type,e.payload,e.attempts FROM outbox_events e`+ready+`
 AND e.id=$1 FOR UPDATE OF e SKIP LOCKED`, id).Scan(&event.ID, &event.AggregateID, &event.Type, &event.Payload, &event.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock outbox event: %w", err)
	}
	return &event, nil
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	_, err := transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx, `
 UPDATE outbox_events SET published_at=clock_timestamp(),last_error=NULL WHERE id=$1`, id)
	if err != nil {
		return fmt.Errorf("mark event published: %w", err)
	}
	return nil
}

func (r *Repository) Reschedule(ctx context.Context, id uuid.UUID, reason string, delay time.Duration) error {
	_, err := transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx, `
 UPDATE outbox_events SET attempts=attempts+1,last_error=$2,
 next_attempt_at=clock_timestamp()+$3::interval WHERE id=$1`, id, reason, delay)
	if err != nil {
		return fmt.Errorf("reschedule event: %w", err)
	}
	return nil
}

func (r *Repository) Stats(ctx context.Context) (int64, float64, error) {
	var count int64
	var age float64
	err := r.pool.QueryRow(ctx, `
 SELECT count(*),coalesce(extract(epoch FROM now()-min(created_at)),0)::float8
 FROM outbox_events WHERE published_at IS NULL`).Scan(&count, &age)
	return count, age, err
}
