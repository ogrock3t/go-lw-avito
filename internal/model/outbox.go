package model

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
)

const tripCompletedType = "trip.completed"

type OutboxEvent struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	Type        string
	Payload     []byte
	Attempts    int
}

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

func NewTripCompletedEvent(finished trip.Trip, occurredAt time.Time) (OutboxEvent, error) {
	eventID := uuid.New()
	if finished.FinishedAt == nil {
		return OutboxEvent{}, fmt.Errorf("completed trip is missing its finish time")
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
		return OutboxEvent{}, fmt.Errorf("encode trip completed event: %w", err)
	}
	return OutboxEvent{ID: eventID, AggregateID: finished.ID, Type: tripCompletedType, Payload: payload}, nil
}
