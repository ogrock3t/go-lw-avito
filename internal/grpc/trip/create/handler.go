package create

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/convert"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

func Handle(
	ctx context.Context,
	req *tripv1.CreateTripRequest,
	create func(context.Context, model.CreateTripInput) (trip.Trip, error),
) (*tripv1.Trip, error) {
	userID, err := convert.ID("user_id", req.GetUserId())
	if err != nil {
		return nil, err
	}

	driverID, err := convert.ID("driver_id", req.GetDriverId())
	if err != nil {
		return nil, err
	}

	startLat, startLon, err := convert.Coordinates("start_point", req.GetStartPoint())
	if err != nil {
		return nil, err
	}

	endLat, endLon, err := convert.Coordinates("end_point", req.GetEndPoint())
	if err != nil {
		return nil, err
	}
	if req.Price == nil || !model.ValidPrice(req.GetPrice()) {
		return nil, status.Error(codes.InvalidArgument, "price is required and must be non-negative")
	}

	created, err := create(ctx, model.CreateTripInput{
		UserID:         userID,
		DriverID:       driverID,
		StartLatitude:  startLat,
		StartLongitude: startLon,
		EndLatitude:    endLat,
		EndLongitude:   endLon,
		Price:          req.GetPrice(),
	})
	if err != nil {
		return nil, err
	}
	return convert.Trip(created), nil
}
