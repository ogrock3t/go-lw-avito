package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

func ID(field, raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, status.Errorf(codes.InvalidArgument, "%s must be a non-empty UUID", field)
	}

	return id, nil
}

func Coordinates(field string, value *tripv1.Coordinates) (float64, float64, error) {
	if value == nil || value.Latitude == nil || value.Longitude == nil {
		return 0, 0, status.Errorf(codes.InvalidArgument, "%s requires latitude and longitude", field)
	}

	latitude, longitude := value.GetLatitude(), value.GetLongitude()
	if !model.ValidLatitude(latitude) || !model.ValidLongitude(longitude) {
		return 0, 0, status.Errorf(codes.InvalidArgument, "%s is outside the coordinate range", field)
	}
	return latitude, longitude, nil
}

func RecordedAt(value *timestamppb.Timestamp) (time.Time, error) {
	if err := value.CheckValid(); err != nil {
		return time.Time{}, status.Error(codes.InvalidArgument, "recorded_at must be a valid timestamp")
	}
	return value.AsTime(), nil
}

func Trip(value trip.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     coordinates(value.StartLatitude, value.StartLongitude),
		EndPoint:       coordinates(value.EndLatitude, value.EndLongitude),
		Price:          value.Price,
		Status:         tripStatus(value.Status),
		StartedAt:      timestamppb.New(value.StartedAt),
		FinishedAt:     optionalTime(value.FinishedAt),
		LastPositionAt: optionalTime(value.LastPositionAt),
	}
}

func Position(value trip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          value.ID,
		TripId:      value.TripId.String(),
		Coordinates: coordinates(value.Latitude, value.Longitude),
		RecordedAt:  timestamppb.New(value.RecordedAt),
	}
}

func coordinates(latitude, longitude float64) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: &latitude, Longitude: &longitude}
}

func optionalTime(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamppb.New(*value)
}

func tripStatus(value trip.Status) tripv1.TripStatus {
	switch value {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}
