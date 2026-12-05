package convert_test

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	tripv1 "github.com/ogrock3t/go-lw-avito/internal/generated/trip/v1"
	"github.com/ogrock3t/go-lw-avito/internal/grpc/trip/convert"
)

func TestCoordinatesPresence(t *testing.T) {
	for _, absent := range []*tripv1.Coordinates{nil, {}, {Latitude: new(float64)}} {
		if _, _, err := convert.Coordinates("coordinates", absent); status.Code(err) != codes.InvalidArgument {
			t.Errorf("absent coordinates %v returned %v, want InvalidArgument", absent, err)
		}
	}
	latitude, longitude, err := convert.Coordinates("coordinates", &tripv1.Coordinates{
		Latitude: new(float64), Longitude: new(float64),
	})
	if err != nil || latitude != 0 || longitude != 0 {
		t.Errorf("explicit zero coordinates = (%v, %v), error = %v", latitude, longitude, err)
	}
}

func TestConvertTimes(t *testing.T) {
	result := convert.Trip(trip.Trip{})
	if result.GetFinishedAt() != nil || result.GetLastPositionAt() != nil {
		t.Errorf("absent optional times became %v and %v", result.GetFinishedAt(), result.GetLastPositionAt())
	}
	if startedAt := result.GetStartedAt(); startedAt == nil || !startedAt.AsTime().IsZero() {
		t.Errorf("started_at = %v, want protobuf representation of Go zero time", startedAt)
	}

	var zero time.Time
	result = convert.Trip(trip.Trip{FinishedAt: &zero, LastPositionAt: &zero})
	if finishedAt := result.GetFinishedAt(); finishedAt == nil || !finishedAt.AsTime().IsZero() {
		t.Errorf("explicit zero finished_at = %v", finishedAt)
	}
	if lastPositionAt := result.GetLastPositionAt(); lastPositionAt == nil || !lastPositionAt.AsTime().IsZero() {
		t.Errorf("explicit zero last_position_at = %v", lastPositionAt)
	}

	if _, err := convert.RecordedAt(nil); status.Code(err) != codes.InvalidArgument {
		t.Errorf("missing recorded_at returned %v, want InvalidArgument", err)
	}
	if _, err := convert.RecordedAt(&timestamppb.Timestamp{Nanos: -1}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("invalid recorded_at returned %v, want InvalidArgument", err)
	}
	position := convert.Position(trip.Position{RecordedAt: zero})
	if value, err := convert.RecordedAt(position.GetRecordedAt()); err != nil || !value.IsZero() {
		t.Errorf("zero recorded_at round trip = %v, error = %v", value, err)
	}
}
