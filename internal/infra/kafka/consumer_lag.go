package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

func (c *Consumer) reportLag(ctx context.Context) {
	admin := kadm.NewClient(c.client)
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		c.recordLag(ctx, admin)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Consumer) recordLag(ctx context.Context, admin *kadm.Client) {
	requestCtx, cancel := context.WithTimeout(ctx, c.config.ConsumerTimeout)
	defer cancel()

	groups, err := admin.Lag(requestCtx, c.config.ConsumerGroup)
	if err != nil {
		if ctx.Err() == nil {
			c.logger.DebugContext(ctx, "query Kafka consumer lag", slog.Any("error", err))
		}

		return
	}

	group := groups[c.config.ConsumerGroup]
	partitions := group.Lag[c.config.CommandsTopic]
	if group.Error() != nil || len(partitions) == 0 {
		return
	}

	var lag int64
	for _, partition := range partitions {
		if partition.Err != nil || partition.Lag < 0 {
			return
		}
		lag += partition.Lag
	}
	c.lag.Record(ctx, lag)
}
