package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	nethttp "net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/consumer/tripcommands"
	"github.com/ogrock3t/go-lw-avito/internal/gateway/push"
	api "github.com/ogrock3t/go-lw-avito/internal/generated"
	transportgrpc "github.com/ogrock3t/go-lw-avito/internal/grpc"
	tripgrpc "github.com/ogrock3t/go-lw-avito/internal/grpc/trip"
	transporthttp "github.com/ogrock3t/go-lw-avito/internal/http"
	"github.com/ogrock3t/go-lw-avito/internal/http/domainerror"
	"github.com/ogrock3t/go-lw-avito/internal/http/health"
	httpmiddleware "github.com/ogrock3t/go-lw-avito/internal/http/middleware"
	createhttp "github.com/ogrock3t/go-lw-avito/internal/http/trip/create"
	finishhttp "github.com/ogrock3t/go-lw-avito/internal/http/trip/finish"
	gethttp "github.com/ogrock3t/go-lw-avito/internal/http/trip/get"
	getpositionshttp "github.com/ogrock3t/go-lw-avito/internal/http/trip/getpositions"
	savepositionshttp "github.com/ogrock3t/go-lw-avito/internal/http/trip/saveposititons"
	"github.com/ogrock3t/go-lw-avito/internal/infra/kafka"
	"github.com/ogrock3t/go-lw-avito/internal/infra/postgres"
	"github.com/ogrock3t/go-lw-avito/internal/infra/postgres/transaction"
	telemetryinfra "github.com/ogrock3t/go-lw-avito/internal/infra/telemetry"
	outboxrepo "github.com/ogrock3t/go-lw-avito/internal/repository/outbox"
	"github.com/ogrock3t/go-lw-avito/internal/repository/trip"
	createuc "github.com/ogrock3t/go-lw-avito/internal/usecase/trip/create"
	finishuc "github.com/ogrock3t/go-lw-avito/internal/usecase/trip/finish"
	getuc "github.com/ogrock3t/go-lw-avito/internal/usecase/trip/get"
	getpositionsuc "github.com/ogrock3t/go-lw-avito/internal/usecase/trip/getpositions"
	savepositionsuc "github.com/ogrock3t/go-lw-avito/internal/usecase/trip/savepositions"
	"github.com/ogrock3t/go-lw-avito/internal/worker/outbox"
	"github.com/ogrock3t/go-lw-avito/internal/worker/positions"
)

type Container struct {
	HTTPServer *nethttp.Server
	GRPCServer *transportgrpc.Server
	Logger     *slog.Logger

	pool      *pgxpool.Pool
	telemetry *telemetryinfra.Telemetry

	pushGateway     *push.Gateway
	eventProducer   *kafka.Producer
	commandConsumer *kafka.Consumer
	positionTicker  positions.Ticker
	positionWorker  *positions.Worker
	outboxWorker    *outbox.Worker
	cancelOutbox    context.CancelFunc
	outboxDone      chan struct{}

	cancelHTTP      context.CancelFunc
	httpConnections sync.WaitGroup
}

func New(ctx context.Context, cfg config.Config) (_ *Container, err error) {
	telemetryService, err := telemetryinfra.New(ctx, cfg.Telemetry, cfg.LogLevel)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}

	app := &Container{
		Logger:    telemetryService.Logger,
		telemetry: telemetryService,
	}

	defer func() {
		if err == nil {
			return
		}

		cleanupCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			cfg.ShutdownTimeout,
		)
		defer cancel()

		if cleanupErr := app.closeResources(cleanupCtx); cleanupErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("clean up container: %w", cleanupErr),
			)
		}
	}()

	app.pool, err = postgres.NewPool(
		ctx,
		cfg.Database,
		telemetryService.TracerProvider,
		telemetryService.MeterProvider,
	)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	tripMetrics, err := telemetryinfra.NewTripMetrics(
		telemetryService.MeterProvider,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize trip metrics: %w", err)
	}

	tripRepository := trip.NewRepository(app.pool)
	txManager := transaction.NewTxManager(app.pool)

	positionQueue, err := positions.NewQueue(cfg.Positions.QueueSize)
	if err != nil {
		return nil, fmt.Errorf("create position queue: %w", err)
	}

	positionMetrics, err := positions.NewMetrics(
		telemetryService.MeterProvider,
		positionQueue,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize position metrics: %w", err)
	}

	app.pushGateway, err = push.NewGateway(
		cfg.Push,
		cfg.Retry,
		telemetryService.TracerProvider,
		telemetryService.MeterProvider,
	)
	if err != nil {
		return nil, fmt.Errorf("create push gateway: %w", err)
	}

	app.eventProducer, err = kafka.NewProducer(
		cfg.Broker, cfg.Retry, telemetryService.Logger, telemetryService.TracerProvider, telemetryService.MeterProvider,
	)
	if err != nil {
		return nil, fmt.Errorf("create event producer: %w", err)
	}

	events := outboxrepo.New(app.pool)
	app.outboxWorker, err = outbox.New(cfg, events, txManager, app.eventProducer, app.Logger, telemetryService.MeterProvider)
	if err != nil {
		return nil, fmt.Errorf("create outbox worker: %w", err)
	}

	app.positionTicker, err = positions.NewTicker(
		cfg.Positions.CheckInterval,
	)
	if err != nil {
		return nil, fmt.Errorf("create position ticker: %w", err)
	}

	positionTracer := telemetryService.TracerProvider.Tracer(
		"github.com/ogrock3t/go-lw-avito/internal/worker/positions",
	)

	app.positionWorker, err = positions.NewWorker(
		positionQueue,
		cfg.Positions.Workers,
		cfg.Push.RequestTimeout,
		app.pushGateway,
		telemetryService.Logger,
		tripRepository,
		app.positionTicker,
		cfg.Positions.StaleAfter,
		positionMetrics,
		positionTracer,
	)
	if err != nil {
		return nil, fmt.Errorf("create position worker: %w", err)
	}

	createUseCase := createuc.NewUseCase(
		tripRepository,
		txManager,
		telemetryService.Logger,
		tripMetrics,
	)
	commandHandler := tripcommands.NewHandler(
		createUseCase, app.eventProducer, cfg.Broker.CommandsDLQTopic, cfg.Database.QueryTimeout, app.Logger,
	)
	app.commandConsumer, err = kafka.NewConsumer(
		ctx, cfg.Broker, commandHandler.Handle, app.Logger, telemetryService.TracerProvider, telemetryService.MeterProvider,
	)
	if err != nil {
		return nil, fmt.Errorf("create commands consumer: %w", err)
	}

	getUseCase := getuc.NewUseCase(tripRepository)
	finishUseCase := finishuc.NewUseCase(
		tripRepository,
		txManager,
		telemetryService.Logger,
		tripMetrics,
		events,
	)
	savePositionUseCase := savepositionsuc.NewUseCase(
		tripRepository,
		txManager,
		telemetryService.Logger,
		tripMetrics,
		app.positionWorker,
	)
	getPositionsUseCase := getpositionsuc.NewUseCase(tripRepository)

	createHandler := createhttp.NewHandler(
		createUseCase,
		cfg.Database.QueryTimeout,
		telemetryService.Logger,
	)
	getHandler := gethttp.NewHandler(
		getUseCase,
		cfg.Database.QueryTimeout,
		telemetryService.Logger,
	)
	finishHandler := finishhttp.NewHandler(
		finishUseCase,
		cfg.Database.QueryTimeout,
		telemetryService.Logger,
	)
	healthHandler := health.NewHandler(
		app.pool,
		cfg.Database.QueryTimeout,
		telemetryService.Logger,
	)
	savePositionHandler := savepositionshttp.NewHandler(
		savePositionUseCase,
		cfg.Database.QueryTimeout,
		telemetryService.Logger,
	)
	getPositionsHandler := getpositionshttp.NewHandler(
		getPositionsUseCase,
		cfg.Database.QueryTimeout,
		telemetryService.Logger,
	)

	apiServer := transporthttp.NewServer(
		createHandler,
		getHandler,
		finishHandler,
		healthHandler,
		savePositionHandler,
		getPositionsHandler,
	)

	httpMetrics, err := httpmiddleware.NewHTTPMetrics(
		telemetryService.MeterProvider,
	)
	if err != nil {
		return nil, fmt.Errorf("initialize HTTP metrics: %w", err)
	}

	grpcService := tripgrpc.NewService(tripgrpc.UseCases{
		Create: createUseCase.CreateTrip,
		Get:    getUseCase.GetTrip,
		Finish: finishUseCase.FinishTrip,
		Save:   savePositionUseCase.SavePosition,
		List:   getPositionsUseCase.ListTripPositions,
	})
	app.GRPCServer, err = transportgrpc.NewServer(
		grpcService,
		telemetryService.Logger,
		telemetryService.TracerProvider,
		telemetryService.MeterProvider,
		cfg.Database.QueryTimeout,
	)
	if err != nil {
		return nil, fmt.Errorf("create gRPC server: %w", err)
	}

	router := chi.NewRouter()
	router.Use(
		httpmiddleware.Tracing(telemetryService.TracerProvider),
		httpmiddleware.Logging(telemetryService.Logger),
		httpMetrics.Middleware(router),
	)

	handler := api.HandlerWithOptions(apiServer, api.ChiServerOptions{
		BaseRouter: router,
		ErrorHandlerFunc: domainerror.NewGeneratedErrorHandler(
			telemetryService.Logger,
		),
	})

	handler = httpmiddleware.Recover(telemetryService.Logger)(handler)

	httpCtx, cancelHTTP := context.WithCancel(ctx)
	app.cancelHTTP = cancelHTTP

	app.HTTPServer = &nethttp.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           handler,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
		BaseContext: func(_ net.Listener) context.Context {
			return httpCtx
		},
		ConnState: func(_ net.Conn, state nethttp.ConnState) {
			switch state {
			case nethttp.StateNew:
				app.httpConnections.Add(1)

			case nethttp.StateClosed, nethttp.StateHijacked:
				app.httpConnections.Done()
			}
		},
	}

	return app, nil
}

func (c *Container) Start(ctx context.Context) error {
	if err := c.positionWorker.Start(ctx); err != nil {
		return fmt.Errorf("start position worker: %w", err)
	}
	if c.outboxWorker != nil {
		workCtx, cancel := context.WithCancel(ctx)
		c.cancelOutbox = cancel
		c.outboxDone = make(chan struct{})
		go func() {
			defer close(c.outboxDone)
			c.outboxWorker.Run(workCtx)
		}()
	}
	if c.commandConsumer != nil {
		c.commandConsumer.Start(ctx)
	}

	return nil
}

func (c *Container) Close(ctx context.Context) error {
	var shutdownErr error
	var grpcDone chan error
	if c.GRPCServer != nil {
		grpcDone = make(chan error, 1)
		go func() {
			grpcTimeout := 5 * time.Second
			if deadline, ok := ctx.Deadline(); ok {
				grpcTimeout = min(grpcTimeout, time.Until(deadline)/2)
			}
			grpcCtx, cancel := context.WithTimeout(ctx, grpcTimeout)
			defer cancel()
			grpcDone <- c.GRPCServer.Shutdown(grpcCtx)
		}()
	}

	if err := c.HTTPServer.Shutdown(ctx); err != nil {
		shutdownErr = fmt.Errorf("shutdown HTTP server: %w", err)

		c.cancelHTTP()

		if closeErr := c.HTTPServer.Close(); closeErr != nil {
			shutdownErr = errors.Join(
				shutdownErr,
				fmt.Errorf("close HTTP server: %w", closeErr),
			)
		}
	}

	c.cancelHTTP()
	c.httpConnections.Wait()

	if grpcDone != nil {
		shutdownErr = errors.Join(shutdownErr, <-grpcDone)
	}

	if c.cancelOutbox != nil {
		c.cancelOutbox()
	}
	var consumerDone chan error
	if c.commandConsumer != nil {
		consumerDone = make(chan error, 1)
		go func() {
			consumerDone <- c.commandConsumer.Close(ctx)
		}()
	}

	if err := c.positionWorker.Shutdown(ctx); err != nil {
		shutdownErr = errors.Join(
			shutdownErr,
			fmt.Errorf("shutdown position worker: %w", err),
		)
	}

	if consumerDone != nil {
		shutdownErr = errors.Join(shutdownErr, <-consumerDone)
		c.commandConsumer = nil
	}

	if err := c.closeResources(ctx); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close service resources: %w", err))
	}

	return shutdownErr
}

func (c *Container) closeResources(ctx context.Context) error {
	var closeErr error

	if c.cancelHTTP != nil {
		c.cancelHTTP()
	}

	if c.positionTicker != nil {
		c.positionTicker.Stop()
	}

	if c.pushGateway != nil {
		if err := c.pushGateway.Close(); err != nil {
			closeErr = fmt.Errorf("close push gateway: %w", err)
		}
	}

	if c.commandConsumer != nil {
		if err := c.commandConsumer.Close(ctx); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
	}

	if c.outboxDone != nil {
		select {
		case <-c.outboxDone:
		case <-ctx.Done():
			return errors.Join(closeErr, fmt.Errorf("stop outbox: %w", ctx.Err()))
		}
	}
	if c.eventProducer != nil {
		c.eventProducer.Close()
	}

	if c.pool != nil {
		c.pool.Close()
	}

	if err := c.telemetry.Shutdown(ctx); err != nil {
		closeErr = errors.Join(closeErr, fmt.Errorf("shutdown telemetry: %w", err))
	}

	return closeErr
}
