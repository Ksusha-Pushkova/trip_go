// Package main starts the trip service application.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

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
	defer app.Close()

	appLogger.Info("application started")

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- app.Run(ctx)
	}()

	select {
	case err := <-serverErr:
		if err != nil {
			return fmt.Errorf("server run: %w", err)
		}
	case <-ctx.Done():
		appLogger.Info("shutdown signal received, starting graceful shutdown")
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		cfg.ShutdownTimeout,
	)
	defer cancel()

	if err := telemetryProvider.Shutdown(shutdownCtx); err != nil {
		appLogger.Error("shutdown telemetry", "error", err)
	}

	// If the server is still running, app.Run returns after graceful shutdown.
	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("server shutdown: %w", err)
		}
	case <-time.After(cfg.ShutdownTimeout):
		return fmt.Errorf("server shutdown timed out")
	}

	appLogger.Info("application stopped")
	return nil
}
