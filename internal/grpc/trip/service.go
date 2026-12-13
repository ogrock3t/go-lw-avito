package trip

import (
	"context"

	"github.com/google/uuid"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/addposition"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/create"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/finish"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/get"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/listpositions"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

type UseCases struct {
	Create func(context.Context, model.CreateTripInput) (trip.Trip, error)
	Get    func(context.Context, uuid.UUID) (trip.Trip, error)
	Finish func(context.Context, uuid.UUID) (trip.Trip, error)
	Save   func(context.Context, uuid.UUID, model.SavePositionsInput) (trip.Position, error)
	List   func(context.Context, uuid.UUID) ([]trip.Position, error)
}

type Service struct {
	tripv1.UnimplementedTripServiceServer
	useCases UseCases
}

func NewService(useCases UseCases) *Service {
	return &Service{useCases: useCases}
}

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return create.Handle(ctx, req, s.useCases.Create)
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return get.Handle(ctx, req, s.useCases.Get)
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return finish.Handle(ctx, req, s.useCases.Finish)
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return addposition.Handle(ctx, req, s.useCases.Save)
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return listpositions.Handle(ctx, req, s.useCases.List)
}
