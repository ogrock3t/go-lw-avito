package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ogrock3t/go-lw-avito/internal/config"
)

func TestConsumerCommitsAfterProcessing(t *testing.T) {
	handleErr := errors.New("DLQ write not confirmed")
	commitErr := errors.New("offset commit not confirmed")
	cases := []struct {
		name      string
		result    string
		handleErr error
		commitErr error
	}{
		{name: "ok", result: "ok"},
		{name: "duplicate", result: "duplicate"},
		{name: "dlq", result: "dlq"},
		{name: "unconfirmed DLQ", handleErr: handleErr},
		{name: "unconfirmed commit", result: "ok", commitErr: commitErr},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := &kgo.Record{Topic: "trip.commands.v1", Offset: 5}
			handled, committed := false, false
			consumer := testConsumer(t, func(_ context.Context, got *kgo.Record) (string, error) {
				if got != record {
					t.Error("consumer handled the wrong record")
				}
				handled = true
				return tc.result, tc.handleErr
			})
			err := consumer.processCommand(t.Context(), record, func(ctx context.Context, got ...*kgo.Record) error {
				if !handled || len(got) != 1 || got[0] != record {
					t.Error("consumer must handle the record before committing it")
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Error("commit must have a deadline")
				}
				committed = true
				return tc.commitErr
			})
			want := tc.handleErr
			if want == nil {
				want = tc.commitErr
			}
			if !errors.Is(err, want) {
				t.Errorf("process command error = %v, want %v", err, want)
			}
			if committed != (tc.handleErr == nil) {
				t.Errorf("commit attempted = %t after handling error %v", committed, tc.handleErr)
			}
		})
	}
}

func testConsumer(t *testing.T, handler func(context.Context, *kgo.Record) (string, error)) *Consumer {
	t.Helper()
	counter, err := metricnoop.NewMeterProvider().Meter("test").Int64Counter("test.commands")
	if err != nil {
		t.Fatal(err)
	}
	return &Consumer{
		config:   config.BrokerConfig{ConsumerTimeout: time.Second},
		handle:   handler,
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		tracer:   tracenoop.NewTracerProvider().Tracer("test"),
		consumed: counter,
	}
}
