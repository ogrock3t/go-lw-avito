package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/convert"
)

func Handle(
	ctx context.Context,
	req *tripv1.FinishTripRequest,
	finish func(context.Context, uuid.UUID) (trip.Trip, error),
) (*tripv1.Trip, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	result, err := finish(ctx, id)
	if err != nil {
		return nil, err
	}
	return convert.Trip(result), nil
}
