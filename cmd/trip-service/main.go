package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ksusha-Pushkova/trip_go/internal/config"
	"github.com/Ksusha-Pushkova/trip_go/internal/container"
	"github.com/Ksusha-Pushkova/trip_go/internal/logger"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("application failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	appLogger := logger.New(cfg.LogLevel, cfg.ServiceName)

	telemetryProvider, err := telemetry.New(
		ctx,
		cfg.OTLPEndpoint,
		cfg.ServiceName,
		cfg.OTLPProtocol,
	)
	if err != nil {
		return fmt.Errorf("initialize telemetry: %w", err)
	}

	app, err := container.New(ctx, cfg, appLogger)
	if err != nil {
		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			cfg.ShutdownTimeout,
		)
		defer cancel()

		if shutdownErr := telemetryProvider.Shutdown(shutdownCtx); shutdownErr != nil {
			appLogger.Error("shutdown telemetry", "error", shutdownErr)
		}
		return fmt.Errorf("initialize application: %w", err)
	}

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- app.Run(ctx)
	}()

	var runErr error

	runFinished := false

	select {
	case err := <-serverErr:
		runFinished = true
		if err != nil && !errors.Is(err, context.Canceled) {
			runErr = fmt.Errorf("server run: %w", err)
		}
	case <-ctx.Done():
		appLogger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		cfg.ShutdownTimeout,
	)
	defer cancel()

	if err := app.ShutdownHTTP(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("shutdown HTTP server: %w", err))
	}

	if err := app.ShutdownGRPC(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("shutdown gRPC server: %w", err))
	}

	if !runFinished {
		select {
		case err := <-serverErr:
			runFinished = true
			if err != nil && !errors.Is(err, context.Canceled) {
				runErr = errors.Join(
					runErr,
					fmt.Errorf("server run during shutdown: %w", err),
				)
			}
		case <-shutdownCtx.Done():
			return errors.Join(
				runErr,
				fmt.Errorf("wait for application shutdown: %w", shutdownCtx.Err()),
			)
		}
	}

	if err := app.Close(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("close application: %w", err))
	}

	if err := telemetryProvider.Shutdown(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("shutdown telemetry: %w", err))
	}

	appLogger.Info("application stopped")
	return runErr
}
