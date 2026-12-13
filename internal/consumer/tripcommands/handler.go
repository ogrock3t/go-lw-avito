package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

type tripCreator interface {
	CreateTripFromCommand(context.Context, uuid.UUID, model.CreateTripInput) (bool, error)
}

type recordPublisher interface {
	Publish(context.Context, *kgo.Record) error
}

type Handler struct {
	creator   tripCreator
	publisher recordPublisher
	dlqTopic  string
	dbTimeout time.Duration
	logger    *slog.Logger
}

func NewHandler(creator tripCreator, publisher recordPublisher, dlqTopic string, dbTimeout time.Duration, logger *slog.Logger) *Handler {
	return &Handler{
		creator:   creator,
		publisher: publisher,
		dlqTopic:  dlqTopic,
		dbTimeout: dbTimeout,
		logger:    logger,
	}
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) (string, error) {
	command, reason, err := decodeCommand(record.Key, record.Value)
	if err != nil {
		return h.sendToDLQ(ctx, record, reason, err)
	}

	dbCtx, cancel := context.WithTimeout(ctx, h.dbTimeout)
	duplicate, err := h.creator.CreateTripFromCommand(dbCtx, command.CommandID, command.tripInput())
	cancel()
	if err != nil {
		reason := "create_trip_failed"
		if errors.Is(err, trip.ErrDriverBusy) {
			reason = "driver_busy"
		}
		return h.sendToDLQ(ctx, record, reason, err)
	}
	if duplicate {
		return "duplicate", nil
	}
	return "ok", nil
}

func (h *Handler) sendToDLQ(ctx context.Context, record *kgo.Record, reason string, cause error) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	const maxDLQErrorBytes = 512
	errorMessage := cause.Error()
	if len(errorMessage) > maxDLQErrorBytes {
		errorMessage = strings.ToValidUTF8(errorMessage[:maxDLQErrorBytes], "")
	}

	dlq := &kgo.Record{
		Topic: h.dlqTopic,
		Key:   record.Key,
		Value: record.Value,
		Headers: slices.Concat(record.Headers, []kgo.RecordHeader{
			{Key: "dlq.reason", Value: []byte(reason)},
			{Key: "dlq.error", Value: []byte(errorMessage)},
			{Key: "dlq.original_topic", Value: []byte(record.Topic)},
			{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
			{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
			{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		}),
	}
	if err := h.publisher.Publish(ctx, dlq); err != nil {
		return "", fmt.Errorf("publish command to DLQ (%s): %w", reason, err)
	}

	h.logger.ErrorContext(ctx, "command sent to DLQ",
		slog.String("topic", record.Topic),
		slog.Int("partition", int(record.Partition)),
		slog.Int64("offset", record.Offset),
		slog.String("dlq_topic", h.dlqTopic),
		slog.String("reason", reason),
	)

	return "dlq", nil
}
