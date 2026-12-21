package push

import (
	"context"
	"errors"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

func TestTokenBucketBurstAndRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTokenBucket(10, 3)
		for range 2 {
			for range 3 {
				if delay := b.take(); delay != 0 {
					t.Fatalf("burst delayed by %v", delay)
				}
			}
			if delay := b.take(); delay != 100*time.Millisecond {
				t.Fatalf("next token in %v", delay)
			}
			<-time.After(time.Minute)
		}
	})
}

func TestTokenBucketConcurrentWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const burst = 4
		b := newTokenBucket(10, burst)
		start := time.Now()
		done := make(chan error, burst+10)
		for range cap(done) {
			go func() { done <- b.wait(t.Context()) }()
		}
		for i := range cap(done) {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			want := time.Duration(max(0, i+1-burst)) * 100 * time.Millisecond
			if got := time.Since(start); got != want {
				t.Fatalf("call %d at %v, want %v", i+1, got, want)
			}
		}
	})
}

func TestTokenBucketRateUnderContention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rps, burst, workers = 10, 4, 64
		b := newTokenBucket(rps, burst)
		for range burst {
			if err := b.wait(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan error, workers)
		for range workers {
			go func() { results <- b.wait(ctx) }()
		}
		<-time.After(time.Second)
		synctest.Wait()
		cancel()
		allowed := 0
		for range workers {
			err := <-results
			switch {
			case err == nil:
				allowed++
			case !errors.Is(err, context.Canceled):
				t.Fatalf("unexpected wait error: %v", err)
			}
		}
		if allowed != rps {
			t.Fatalf("allowed %d calls in one second, want %d", allowed, rps)
		}
		if delay := b.take(); delay != 100*time.Millisecond {
			t.Fatalf("next token in %v after cancellation", delay)
		}
	})
}

func TestGatewayLimitsRetriesAndRecordsDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := provider.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		cfg := config.PushConfig{GRPCAddr: "localhost:9095", RequestTimeout: 150 * time.Millisecond, RateLimitRPS: 10, RateLimitBurst: 1}
		policy := retry.Policy{MaxAttempts: 2, Initial: 25 * time.Millisecond, Max: time.Second, Multiplier: 2}
		g, err := NewGateway(cfg, policy, tracenoop.NewTracerProvider(), provider)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := g.Close(); err != nil {
				t.Error(err)
			}
		}()
		client := expectPush(t, codes.Unavailable, 2)
		g.client = client
		start := time.Now()
		if err := g.RequestPosition(t.Context(), uuid.New(), uuid.New()); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
			t.Fatalf("retry at %v, want 100ms", elapsed)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- g.RequestPosition(ctx, uuid.New(), uuid.New()) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled wait: %v", err)
		}

		short, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer stop()
		err = g.RequestPosition(short, uuid.New(), uuid.New())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wait error: %v", err)
		}
		checkDecisions(t, reader)
	})
}

func checkDecisions(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, item := range scope.Metrics {
			if item.Name != "tripgo.ratelimit.decisions" {
				continue
			}
			for _, point := range item.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value(attribute.Key("result"))
				got[result.AsString()] += point.Value
			}
		}
	}
	want := map[string]int64{"allowed": 2, "canceled": 1, "deadline_exceeded": 1}
	if !maps.Equal(got, want) {
		t.Fatalf("decisions=%v, want %v", got, want)
	}
}
