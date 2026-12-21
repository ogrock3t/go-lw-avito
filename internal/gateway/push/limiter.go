package push

import (
	"context"
	"math"
	"sync"
	"time"
)

type tokenBucket struct {
	mu             sync.Mutex
	rate, capacity float64
	tokens         float64
	last           time.Time
}

func newTokenBucket(rps, burst int) *tokenBucket {
	return &tokenBucket{
		rate: float64(rps), capacity: float64(burst),
		tokens: float64(burst), last: time.Now(),
	}
}

func (b *tokenBucket) wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delay := b.take()
		if delay == 0 {
			return nil
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (b *tokenBucket) take() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	b.tokens = min(b.capacity, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--

		return 0
	}

	return time.Duration(math.Ceil((1 - b.tokens) * float64(time.Second) / b.rate))
}
