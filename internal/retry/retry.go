package retry

import (
	"context"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Policy struct {
	MaxAttempts int           `env:"PUSH_RETRY_MAX_ATTEMPTS" env-default:"3" validate:"gte=1"`
	Initial     time.Duration `env:"PUSH_BACKOFF_INITIAL" env-default:"100ms" validate:"gt=0"`
	Max         time.Duration `env:"PUSH_BACKOFF_MAX" env-default:"2s" validate:"gtefield=Initial"`
	Multiplier  float64       `env:"PUSH_BACKOFF_MULTIPLIER" env-default:"2.0" validate:"gt=1"`
	Jitter      float64       `env:"PUSH_BACKOFF_JITTER" env-default:"0.2" validate:"gt=0,lte=1"`
}

type Decision struct {
	Retry      bool
	RetryAfter string
}

func HTTPDecision(code int, header http.Header) Decision {
	if code == http.StatusTooManyRequests {
		return Decision{Retry: true, RetryAfter: header.Get("Retry-After")}
	}
	return Decision{Retry: code >= 500 && code < 600}
}

func (p Policy) Do(ctx context.Context, call func() error, classify func(error) Decision) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := call()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt+1 >= p.MaxAttempts {
			return err
		}
		decision := classify(err)
		if !decision.Retry {
			return err
		}
		delay, ok := retryAfter(decision.RetryAfter)
		if !ok {
			delay = p.Delay(attempt)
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

func (p Policy) Delay(attempt int) time.Duration {
	return p.delay(attempt, rand.Float64()) //nolint:gosec
}

func (p Policy) delay(attempt int, sample float64) time.Duration {
	base := min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	delay := base * (1 + p.Jitter*(2*sample-1))
	if delay >= float64(p.Max) {
		return p.Max
	}

	return time.Duration(delay)
}

func retryAfter(value string) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}

	if seconds, err := strconv.ParseUint(value, 10, 63); err == nil {
		if seconds > math.MaxInt64/uint64(time.Second) {
			return math.MaxInt64, true
		}

		return time.Duration(seconds) * time.Second, true
	}

	when, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}

	return max(0, time.Until(when)), true
}
