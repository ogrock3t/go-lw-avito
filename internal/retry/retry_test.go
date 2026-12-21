package retry

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestBackoffJitterBounds(t *testing.T) {
	p := Policy{Initial: 100 * time.Millisecond, Multiplier: 2, Max: 350 * time.Millisecond, Jitter: 0.2}
	for i, bounds := range [][3]time.Duration{{80, 100, 120}, {160, 200, 240}, {280, 350, 350}, {280, 350, 350}} {
		for j, sample := range []float64{0, 0.5, 1} {
			if got, want := p.delay(i, sample), bounds[j]*time.Millisecond; got != want {
				t.Errorf("delay(%d, %v) = %v, want %v", i, sample, got, want)
			}
		}
	}
}

func TestBackoffSequence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{MaxAttempts: 6, Initial: 100 * time.Millisecond, Multiplier: 1.5, Max: 300 * time.Millisecond}
		want := []time.Duration{0, 100 * time.Millisecond, 150 * time.Millisecond, 225 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond}
		intervals := make([]time.Duration, 0, len(want))
		last := time.Now()
		err := p.Do(t.Context(), func() error {
			now := time.Now()
			intervals = append(intervals, now.Sub(last))
			last = now
			if len(intervals) == len(want) {
				return nil
			}
			return context.DeadlineExceeded
		}, func(error) Decision { return Decision{Retry: true} })
		if err != nil || !slices.Equal(intervals, want) {
			t.Fatalf("intervals=%v, want %v, err=%v", intervals, want, err)
		}
	})
}

func TestBackoffDeadlineIncludesCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Multiplier: 2, Max: time.Second}
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		defer cancel()
		start := time.Now()
		calls := 0
		err := p.Do(ctx, func() error {
			calls++
			<-time.After(50 * time.Millisecond)
			return errors.New("temporary failure")
		}, func(error) Decision { return Decision{Retry: true} })
		if !errors.Is(err, context.DeadlineExceeded) || calls != 2 || time.Since(start) != 250*time.Millisecond {
			t.Fatalf("calls=%d elapsed=%v err=%v", calls, time.Since(start), err)
		}
	})
}

func TestAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{MaxAttempts: 4, Initial: time.Second, Multiplier: 2, Max: 3 * time.Second}
		failure := errors.New("failure")
		header := http.Header{"Retry-After": {"5"}}
		for _, tc := range []struct {
			name     string
			decision Decision
			calls    int
			elapsed  time.Duration
		}{
			{"bad request", HTTPDecision(http.StatusBadRequest, header), 1, 0},
			{"attempt limit", HTTPDecision(http.StatusServiceUnavailable, header), 4, 6 * time.Second},
			{"retry after", HTTPDecision(http.StatusTooManyRequests, header), 4, 15 * time.Second},
			{"zero delay", Decision{Retry: true, RetryAfter: "0"}, 4, 0},
			{"invalid header", Decision{Retry: true, RetryAfter: "-1"}, 4, 6 * time.Second},
		} {
			start := time.Now()
			calls := 0
			err := p.Do(t.Context(), func() error { calls++; return failure }, func(error) Decision { return tc.decision })
			if !errors.Is(err, failure) || calls != tc.calls || time.Since(start) != tc.elapsed {
				t.Errorf("%s: calls=%d elapsed=%v err=%v", tc.name, calls, time.Since(start), err)
			}
		}
		date := time.Now().UTC().Add(time.Minute).Format(http.TimeFormat)
		if d, ok := retryAfter(date); !ok || d != time.Minute {
			t.Fatalf("HTTP date: %v, %v", d, ok)
		}
	})
}

func TestCancelDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := Policy{MaxAttempts: 3, Initial: time.Hour, Max: time.Hour, Multiplier: 2}
		result := make(chan error, 1)
		calls := 0
		start := time.Now()
		go func() {
			result <- p.Do(ctx, func() error { calls++; return errors.New("failed") }, func(error) Decision { return Decision{Retry: true} })
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) || calls != 1 || time.Since(start) != 0 {
			t.Fatalf("calls=%d elapsed=%v err=%v", calls, time.Since(start), err)
		}
	})
}
