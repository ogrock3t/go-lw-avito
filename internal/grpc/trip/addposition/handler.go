package addposition

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/convert"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

func Handle(
	ctx context.Context,
	req *tripv1.AddPositionRequest,
	save func(context.Context, uuid.UUID, model.SavePositionsInput) (trip.Position, error),
) (*tripv1.Position, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	latitude, longitude, err := convert.Coordinates("coordinates", req.GetCoordinates())
	if err != nil {
		return nil, err
	}
	recordedAt, err := convert.RecordedAt(req.GetRecordedAt())
	if err != nil {
		return nil, err
	}
	if !model.ValidRecordedAt(recordedAt, time.Now()) {
		return nil, status.Error(codes.InvalidArgument, "recorded_at must be at most one minute in the future")
	}

	position, err := save(ctx, id, model.SavePositionsInput{
		Latitude:   latitude,
		Longitude:  longitude,
		RecordedAt: recordedAt,
	})
	if err != nil {
		return nil, err
	}
	return convert.Position(position), nil
}
