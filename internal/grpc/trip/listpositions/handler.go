package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/convert"
)

func Handle(
	ctx context.Context,
	req *tripv1.ListPositionsRequest,
	list func(context.Context, uuid.UUID) ([]trip.Position, error),
) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	positions, err := list(ctx, id)
	if err != nil {
		return nil, err
	}

	result := &tripv1.ListPositionsResponse{
		Positions: make([]*tripv1.Position, 0, len(positions)),
	}
	for _, position := range positions {
		result.Positions = append(result.Positions, convert.Position(position))
	}
	return result, nil
}
