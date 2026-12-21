package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ogrock3t/go-lw-avito/internal/domain/trip"
	"github.com/ogrock3t/go-lw-avito/internal/model"
)

const (
	expectedDLQResult = "dlq"
	testCommandsTopic = "trip.commands.v1"
	testDLQTopic      = "trip.commands.v1.dlq"
)

func TestHandleValidAndDuplicateCommand(t *testing.T) {
	record, commandID, want := validCommand()
	for _, tc := range []struct {
		duplicate bool
		result    string
	}{{result: "ok"}, {duplicate: true, result: "duplicate"}} {
		t.Run(tc.result, func(t *testing.T) {
			handler := newHandlerForTest(creatorFunc(func(_ context.Context, id uuid.UUID, input model.CreateTripInput) (bool, error) {
				if id != commandID || input != want {
					t.Errorf("command = %s %+v, want %s %+v", id, input, commandID, want)
				}
				return tc.duplicate, nil
			}), nil)
			result, err := handler.Handle(t.Context(), record)
			if err != nil || result != tc.result {
				t.Errorf("result = %q, err = %v", result, err)
			}
		})
	}
}

func TestHandleSendsOriginalMessageToDLQ(t *testing.T) {
	record, _, _ := validCommand()
	record.Value = []byte("{")
	record.Partition = 3
	record.Offset = 95
	record.Headers = []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}}
	handler := newHandlerForTest(nil, publisherFunc(func(_ context.Context, got *kgo.Record) error {
		if got.Topic != testDLQTopic || string(got.Key) != string(record.Key) || string(got.Value) != string(record.Value) {
			t.Errorf("bad DLQ message = %+v", got)
		}
		if len(got.Headers) != 7 || !reflect.DeepEqual(got.Headers[0], record.Headers[0]) {
			t.Errorf("bad DLQ headers = %v", got.Headers)
		}
		headers := make(map[string]string, len(got.Headers))
		for _, header := range got.Headers {
			headers[header.Key] = string(header.Value)
		}
		if headers["dlq.reason"] != "invalid_json" || headers["dlq.error"] == "" ||
			headers["dlq.original_topic"] != testCommandsTopic || headers["dlq.original_partition"] != "3" ||
			headers["dlq.original_offset"] != "95" {
			t.Errorf("bad DLQ metadata = %v", headers)
		}
		if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
			t.Errorf("invalid DLQ timestamp: %v", err)
		}
		return nil
	}))
	if result, err := handler.Handle(t.Context(), record); result != expectedDLQResult || err != nil {
		t.Errorf("result = %q, err = %v", result, err)
	}
}

func TestHandleBoundsDLQErrorHeader(t *testing.T) {
	record, _, _ := validCommand()
	wantValue := string(record.Value)
	wantError := strings.Repeat("x", 511)
	cause := errors.New(wantError + "é")
	handler := newHandlerForTest(creatorFunc(func(context.Context, uuid.UUID, model.CreateTripInput) (bool, error) {
		return false, cause
	}), publisherFunc(func(_ context.Context, got *kgo.Record) error {
		if string(got.Value) != wantValue {
			t.Error("DLQ message does not contain the original value")
		}
		for _, header := range got.Headers {
			if header.Key == "dlq.error" {
				if string(header.Value) != wantError {
					t.Errorf("dlq.error has %d bytes, want the first %d bytes ending at a UTF-8 boundary", len(header.Value), len(wantError))
				}
				return nil
			}
		}
		t.Error("missing dlq.error header")
		return nil
	}))
	if result, err := handler.Handle(t.Context(), record); result != expectedDLQResult || err != nil {
		t.Errorf("result = %q, err = %v", result, err)
	}
}

func TestHandleReportsDLQFailureForBusyDriver(t *testing.T) {
	record, _, _ := validCommand()
	brokerErr := errors.New("broker unavailable")
	handler := newHandlerForTest(creatorFunc(func(context.Context, uuid.UUID, model.CreateTripInput) (bool, error) {
		return false, trip.ErrDriverBusy
	}), publisherFunc(func(_ context.Context, record *kgo.Record) error {
		if string(record.Headers[0].Value) != "driver_busy" {
			t.Errorf("unexpected DLQ reason: %s", record.Headers[0].Value)
		}
		return brokerErr
	}))
	result, err := handler.Handle(t.Context(), record)
	if result != "" || !errors.Is(err, brokerErr) {
		t.Errorf("result = %q, err = %v, want unconfirmed DLQ", result, err)
	}
}

func TestHandleRejectsWrongPartitionKey(t *testing.T) {
	record, _, _ := validCommand()
	record.Key = []byte(uuid.NewString())
	handler := newHandlerForTest(nil, publisherFunc(func(_ context.Context, record *kgo.Record) error {
		if string(record.Headers[0].Value) != "invalid_command" {
			t.Errorf("unexpected DLQ reason: %s", record.Headers[0].Value)
		}
		return nil
	}))
	if result, err := handler.Handle(t.Context(), record); result != expectedDLQResult || err != nil {
		t.Errorf("result = %q, err = %v", result, err)
	}
}

func validCommand() (*kgo.Record, uuid.UUID, model.CreateTripInput) {
	commandID := uuid.New()
	input := model.CreateTripInput{
		UserID: uuid.New(), DriverID: uuid.New(),
		StartLatitude: 0, StartLongitude: 1, EndLatitude: 2, EndLongitude: 3, Price: 0,
	}
	return &kgo.Record{Topic: testCommandsTopic, Key: []byte(input.DriverID.String()), Value: []byte(fmt.Sprintf(`{
		"command_id": "%s", "user_id": "%s", "driver_id": "%s",
		"start_point": {"latitude": 0, "longitude": 1}, "end_point": {"latitude": 2, "longitude": 3},
		"price": 0, "issued_at": "2026-08-24T12:00:00Z", "future_field": true
	}`, commandID, input.UserID, input.DriverID))}, commandID, input
}

type creatorFunc func(context.Context, uuid.UUID, model.CreateTripInput) (bool, error)

func (f creatorFunc) CreateTripFromCommand(ctx context.Context, id uuid.UUID, input model.CreateTripInput) (bool, error) {
	return f(ctx, id, input)
}

type publisherFunc func(context.Context, *kgo.Record) error

func (f publisherFunc) Publish(ctx context.Context, record *kgo.Record) error {
	return f(ctx, record)
}

func newHandlerForTest(creator tripCreator, publisher recordPublisher) *Handler {
	return NewHandler(creator, publisher, testDLQTopic, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
}
