package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/ogrock3t/go-lw-avito/internal/config"
)

type Consumer struct {
	client       *kgo.Client
	cancelClient context.CancelFunc
	config       config.BrokerConfig
	handle       func(context.Context, *kgo.Record) (string, error)
	logger       *slog.Logger
	tracer       trace.Tracer
	consumed     metric.Int64Counter
	lag          metric.Int64Gauge
	rebalance    chan struct{}

	cancelPoll context.CancelFunc
	cancelWork context.CancelFunc
	done       chan struct{}
}

func NewConsumer(
	ctx context.Context,
	cfg config.BrokerConfig,
	handle func(context.Context, *kgo.Record) (string, error),
	logger *slog.Logger,
	tracerProvider trace.TracerProvider,
	meterProvider metric.MeterProvider,
) (*Consumer, error) {
	meter := meterProvider.Meter(instrumentationScope)
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("create commands consumed counter: %w", err)
	}
	lag, err := meter.Int64Gauge("tripgo.consumer.lag")
	if err != nil {
		return nil, fmt.Errorf("create consumer lag gauge: %w", err)
	}

	rebalance := make(chan struct{}, 1)
	clientCtx, cancelClient := context.WithCancel(context.WithoutCancel(ctx))
	client, err := kgo.NewClient(
		kgo.WithContext(clientCtx),
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsCallbackBlocked(func(context.Context, *kgo.Client) {
			select {
			case rebalance <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		cancelClient()
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}

	return &Consumer{
		client:       client,
		cancelClient: cancelClient,
		config:       cfg,
		handle:       handle,
		logger:       logger,
		tracer:       tracerProvider.Tracer(instrumentationScope),
		consumed:     consumed,
		lag:          lag,
		rebalance:    rebalance,
	}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	if c.done != nil {
		return
	}

	pollCtx, cancelPoll := context.WithCancel(ctx)
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	c.cancelPoll = cancelPoll
	c.cancelWork = cancelWork
	c.done = make(chan struct{})

	go func() {
		defer close(c.done)
		defer cancelWork()
		logger := c.logger.With("topic", c.config.CommandsTopic, "group", c.config.ConsumerGroup)
		logger.InfoContext(ctx, "Kafka consumer started")
		defer logger.InfoContext(ctx, "Kafka consumer stopped")

		var lagWorker sync.WaitGroup
		lagWorker.Go(func() { c.reportLag(pollCtx) })
		c.run(pollCtx, workCtx)
		cancelPoll()
		lagWorker.Wait()
	}()
}

func (c *Consumer) Close(ctx context.Context) error {
	if c.done != nil {
		c.cancelPoll()
		select {
		case <-c.done:
		case <-ctx.Done():
			c.cancelWork()
			<-c.done
		}
	}

	defer c.client.Close()
	defer c.cancelClient()
	if err := c.client.LeaveGroupContext(ctx); err != nil {
		return fmt.Errorf("leave Kafka consumer group: %w", err)
	}

	return nil
}

func (c *Consumer) run(pollCtx, workCtx context.Context) {
	defer c.client.AllowRebalance()
	completed := make(chan commandResult, c.config.ConsumerWorkers)
	active := 0

	drain := func() {
		for active > 0 {
			c.resumeCommand(<-completed)
			active--
		}
	}

	for pollCtx.Err() == nil {
		select {
		case <-c.rebalance:
			drain()
		default:
		}
		if active == 0 {
			c.client.AllowRebalance()
		}
		select {
		case result := <-completed:
			c.resumeCommand(result)
			active--
			continue
		default:
		}
		if active == cap(completed) {
			select {
			case result := <-completed:
				c.resumeCommand(result)
				active--
			case <-pollCtx.Done():
			}
			continue
		}

		record, closed := c.pollCommand(pollCtx, active > 0)
		if closed {
			break
		}
		if record == nil || pollCtx.Err() != nil {
			continue
		}
		c.client.PauseFetchPartitions(map[string][]int32{record.Topic: {record.Partition}})
		active++
		go func() {
			err := c.processCommand(workCtx, record, c.client.CommitRecords)
			if err != nil {
				select {
				case <-pollCtx.Done():
				case <-time.After(time.Second):
				}
			}
			completed <- commandResult{record: record, rewind: err != nil}
		}()
	}

	for range active {
		<-completed
	}
}

func (c *Consumer) pollCommand(ctx context.Context, hasInFlight bool) (*kgo.Record, bool) {
	pollCtx := ctx
	if hasInFlight {
		var cancel context.CancelFunc
		pollCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
	}

	fetches := c.client.PollRecords(pollCtx, 1)
	if fetches.IsClientClosed() {
		return nil, true
	}

	for _, fetched := range fetches.Errors() {
		if fetched.Topic == "" && errors.Is(fetched.Err, pollCtx.Err()) {
			continue
		}
		c.logger.WarnContext(ctx, "fetch Kafka commands",
			slog.String("topic", fetched.Topic),
			slog.Int("partition", int(fetched.Partition)),
			slog.Any("error", fetched.Err),
		)
	}

	iter := fetches.RecordIter()
	if iter.Done() {
		return nil, false
	}

	return iter.Next(), false
}

type commandResult struct {
	record *kgo.Record
	rewind bool
}

func (c *Consumer) resumeCommand(result commandResult) {
	record := result.record
	if result.rewind {
		c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
			record.Topic: {record.Partition: {Epoch: record.LeaderEpoch, Offset: record.Offset}},
		})
	}
	c.client.ResumeFetchPartitions(map[string][]int32{record.Topic: {record.Partition}})
}

func (c *Consumer) processCommand(ctx context.Context, record *kgo.Record, commit func(context.Context, ...*kgo.Record) error) error {
	if err := c.processRecord(ctx, record); err != nil {
		return err
	}

	commitCtx, cancel := context.WithTimeout(ctx, c.config.ConsumerTimeout)
	defer cancel()
	if err := commit(commitCtx, record); err != nil {
		c.logger.WarnContext(ctx, "commit Kafka command offset",
			slog.String("topic", record.Topic),
			slog.Int("partition", int(record.Partition)),
			slog.Int64("offset", record.Offset),
			slog.Any("error", err),
		)

		return err
	}

	return nil
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record) error {
	headers := make(propagation.MapCarrier, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	ctx = propagation.TraceContext{}.Extract(ctx, headers)

	ctx, span := c.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
		attribute.String("messaging.destination.name", record.Topic),
	))
	defer span.End()

	result, err := c.handle(ctx, record)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "handle command")

		if !errors.Is(err, context.Canceled) {
			c.logger.ErrorContext(ctx, "handle Kafka command",
				slog.String("topic", record.Topic),
				slog.Int("partition", int(record.Partition)),
				slog.Int64("offset", record.Offset),
				slog.Any("error", err),
			)
		}

		return err
	}

	c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))

	return nil
}
