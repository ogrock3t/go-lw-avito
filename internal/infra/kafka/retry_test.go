package kafka

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

func TestPublishRetries(t *testing.T) {
	for _, tc := range []struct {
		failure error
		calls   int
	}{
		{kerr.NotLeaderForPartition, 2},
		{kgo.ErrRecordTimeout, 2},
		{context.DeadlineExceeded, 2},
		{kerr.MessageTooLarge, 1},
		{context.Canceled, 1},
	} {
		t.Run(tc.failure.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockrecordProducer(gomock.NewController(t))
				failure := tc.failure
				client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Times(tc.calls).Do(func(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
					if string(r.Headers[0].Value) != "id" {
						t.Error("event ID changed")
					}
					done(r, failure)
					failure = nil
				})
				histogram, err := metricnoop.NewMeterProvider().Meter("test").Float64Histogram("duration")
				if err != nil {
					t.Fatal(err)
				}
				p := Producer{
					client: client, timeout: time.Second, duration: histogram, tracer: tracenoop.NewTracerProvider().Tracer("test"),
					policy: retry.Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
				}
				record := &kgo.Record{Topic: "events", Headers: []kgo.RecordHeader{{Key: "event_id", Value: []byte("id")}}}
				start := time.Now()
				err = p.Publish(t.Context(), record)
				if time.Since(start) != time.Duration(tc.calls-1)*100*time.Millisecond {
					t.Fatalf("elapsed=%v err=%v", time.Since(start), err)
				}
				if tc.calls == 1 && !errors.Is(err, tc.failure) {
					t.Fatal(err)
				}
				if tc.calls == 2 && err != nil {
					t.Fatalf("unexpected retry: %v", err)
				}
			})
		})
	}
}
