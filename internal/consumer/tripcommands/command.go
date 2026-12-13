package tripcommands

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/ogrock3t/go-lw-avito/internal/model"
)

type createTripCommand struct {
	CommandID uuid.UUID    `json:"command_id"`
	UserID    uuid.UUID    `json:"user_id"`
	DriverID  uuid.UUID    `json:"driver_id"`
	Start     *coordinates `json:"start_point"`
	End       *coordinates `json:"end_point"`
	Price     *int64       `json:"price"`
	IssuedAt  time.Time    `json:"issued_at"`
}

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func decodeCommand(key, value []byte) (createTripCommand, string, error) {
	var command createTripCommand

	if err := json.Unmarshal(value, &command); err != nil {
		return createTripCommand{}, "invalid_json", fmt.Errorf("decode create trip command: %w", err)
	}

	if err := command.validate(key); err != nil {
		return createTripCommand{}, "invalid_command", err
	}

	return command, "", nil
}

func (c createTripCommand) validate(key []byte) error {
	switch {
	case c.CommandID == uuid.Nil:
		return fmt.Errorf("command_id must be a non-empty UUID")
	case c.UserID == uuid.Nil:
		return fmt.Errorf("user_id must be a non-empty UUID")
	case c.DriverID == uuid.Nil:
		return fmt.Errorf("driver_id must be a non-empty UUID")
	case string(key) != c.DriverID.String():
		return fmt.Errorf("message key must match driver_id")
	case c.Price == nil || !model.ValidPrice(*c.Price):
		return fmt.Errorf("price is required and must be non-negative")
	}

	if err := c.Start.validate("start_point"); err != nil {
		return err
	}
	if err := c.End.validate("end_point"); err != nil {
		return err
	}

	_, offset := c.IssuedAt.Zone()
	if c.IssuedAt.IsZero() || offset != 0 {
		return fmt.Errorf("issued_at is required and must be in UTC")
	}
	return nil
}

func (c *coordinates) validate(field string) error {
	switch {
	case c == nil:
		return fmt.Errorf("%s is required", field)
	case c.Latitude == nil || !model.ValidLatitude(*c.Latitude):
		return fmt.Errorf("%s.latitude is required and must be between -90 and 90", field)
	case c.Longitude == nil || !model.ValidLongitude(*c.Longitude):
		return fmt.Errorf("%s.longitude is required and must be between -180 and 180", field)
	default:
		return nil
	}
}

func (c createTripCommand) tripInput() model.CreateTripInput {
	return model.CreateTripInput{
		UserID:         c.UserID,
		DriverID:       c.DriverID,
		StartLatitude:  *c.Start.Latitude,
		StartLongitude: *c.Start.Longitude,
		EndLatitude:    *c.End.Latitude,
		EndLongitude:   *c.End.Longitude,
		Price:          *c.Price,
	}
}
