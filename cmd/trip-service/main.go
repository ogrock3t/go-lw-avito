package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"google.golang.org/grpc"

	"github.com/ogrock3t/go-lw-avito/internal/config"
	"github.com/ogrock3t/go-lw-avito/internal/container"
	"github.com/ogrock3t/go-lw-avito/internal/infra/telemetry"
)

func main() {
	if err := run(); err != nil {
		bootstrapLogger := telemetry.NewBootstrapLogger()

		bootstrapLogger.Error("service stopped with error", slog.Any("error", err))

		os.Exit(1)
	}
}

func run() (runErr error) {
	ctx := context.Background()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	app, err := container.New(ctx, cfg)
	if err != nil {
		return fmt.Errorf("create container: %w", err)
	}

	logger := app.Logger

	var servers sync.WaitGroup

	defer func() {
		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			cfg.ShutdownTimeout,
		)
		defer cancel()

		done := make(chan error, 1)
		go func() {
			err := app.Close(shutdownCtx)
			servers.Wait()
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				runErr = errors.Join(runErr, fmt.Errorf("shutdown application: %w", err))
			}
		case <-shutdownCtx.Done():
			runErr = errors.Join(runErr, fmt.Errorf("forced shutdown after %s: %w", cfg.ShutdownTimeout, shutdownCtx.Err()))
			return
		}
		logger.Info("service stopped")
	}()

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(shutdownCh)

	if err := app.Start(ctx); err != nil {
		return err
	}

	var listenerConfig net.ListenConfig
	grpcListener, err := listenerConfig.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return fmt.Errorf("listen gRPC on %s: %w", cfg.GRPC.Addr, err)
	}

	serverErrCh := make(chan error, 2)

	servers.Go(func() {
		logger.Info(
			"starting HTTP server",
			slog.String("http_addr", cfg.HTTP.Addr),
		)
		err := app.HTTPServer.ListenAndServe()
		serverErrCh <- serverError("HTTP", err, http.ErrServerClosed)
	})

	servers.Go(func() {
		logger.Info(
			"starting gRPC server",
			slog.String("grpc_addr", grpcListener.Addr().String()),
		)
		err := app.GRPCServer.Serve(grpcListener)
		serverErrCh <- serverError("gRPC", err, grpc.ErrServerStopped)
	})

	select {
	case err := <-serverErrCh:
		return err

	case sig := <-shutdownCh:
		logger.Info(
			"shutdown signal received",
			slog.String("signal", sig.String()),
		)

		return nil
	}
}

func serverError(protocol string, err, closed error) error {
	if err == nil || errors.Is(err, closed) {
		return nil
	}
	return fmt.Errorf("serve %s: %w", protocol, err)
}
