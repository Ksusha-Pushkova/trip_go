// Package container wires application dependencies and manages their lifecycle.
package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Ksusha-Pushkova/trip_go/internal/config"
	"github.com/Ksusha-Pushkova/trip_go/internal/gateway/push"
	"github.com/Ksusha-Pushkova/trip_go/internal/repository/postgres"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	grpctransport "github.com/Ksusha-Pushkova/trip_go/internal/transport/grpc"
	httptransport "github.com/Ksusha-Pushkova/trip_go/internal/transport/http"
	createusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/create"
	finishusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/finish"
	getusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/get"
	savepositionusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/saveposition"
	"github.com/Ksusha-Pushkova/trip_go/internal/worker/positions"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Container holds application dependencies and manages their lifecycle.
type Container struct {
	pool         *pgxpool.Pool
	server       *httptransport.Server
	positionPool *positions.Pool
	pushGateway  push.Gateway
	grpcServer   *grpctransport.Server
}

// New creates and initializes the application container.
func New(
	ctx context.Context,
	cfg config.Config,
	appLogger *slog.Logger,
) (*Container, error) {
	pool, err := postgres.NewPool(ctx, cfg)
	if err != nil {
		return nil, err
	}

	metrics, err := telemetry.NewMetrics()
	if err != nil {
		pool.Close()
		return nil, err
	}

	txManager := postgres.NewTxManager(pool, cfg.Database.QueryTimeout)
	tripRepo := postgres.NewTripRepository(pool, cfg.Database.QueryTimeout)

	activeTrips, err := tripRepo.CountActive(ctx)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("count active trips: %w", err)
	}
	metrics.SetActiveTrips(activeTrips)

	createUC := createusecase.New(tripRepo, txManager, metrics)
	getUC := getusecase.New(tripRepo)
	finishUC := finishusecase.New(tripRepo, txManager, metrics)
	savePositionUC := savepositionusecase.New(tripRepo, txManager)

	pushGateway := push.NewGateway(cfg.PushHTTPURL, cfg.PushRequestTimeout)

	positionPool := positions.New(
		tripRepo,
		pushGateway,
		metrics,
		appLogger,
		cfg.PositionCheckInterval,
		cfg.PositionStaleAfter,
		int(cfg.PositionWorkers),
		int(cfg.PositionQueueSize),
		cfg.PushRequestTimeout,
	)

	positionPool.Start(context.Background())

	handlers := httptransport.NewHandlers(
		appLogger,
		createUC,
		getUC,
		finishUC,
		savePositionUC,
		positionPool,
		metrics,
		pool,
		cfg.Database.QueryTimeout,
	)

	router := httptransport.NewRouter(handlers, appLogger, metrics)
	server := httptransport.NewServer(cfg.HTTP, router, appLogger)
	grpcHandlers := grpctransport.NewHandlers(
		createUC,
		getUC,
		finishUC,
		savePositionUC,
	)

	grpcServer := grpctransport.NewServer(
		cfg.GRPC,
		grpcHandlers,
		appLogger,
		metrics,
	)

	return &Container{
		pool:         pool,
		server:       server,
		positionPool: positionPool,
		pushGateway:  pushGateway,
		grpcServer:   grpcServer,
	}, nil
}

// Run starts the background application components.
func (c *Container) Run(ctx context.Context) error {
	errCh := make(chan error, 2)

	go func() {
		errCh <- c.server.Run(ctx)
	}()

	go func() {
		errCh <- c.grpcServer.Run()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return nil
	}
}

// ShutdownHTTP останавливает HTTP-сервер в рамках общего контекста завершения.
func (c *Container) ShutdownHTTP(ctx context.Context) error {
	return c.server.Shutdown(ctx)
}

// ShutdownGRPC останавливает gRPC-сервер в рамках общего контекста завершения.
func (c *Container) ShutdownGRPC(ctx context.Context) error {
	return c.grpcServer.Shutdown(ctx)
}

// Close останавливает фоновые задачи и освобождает ресурсы.
func (c *Container) Close(ctx context.Context) error {
	var closeErr error

	if c.positionPool != nil {
		closeErr = errors.Join(closeErr, c.positionPool.Stop(ctx))
	}

	if c.pushGateway != nil {
		c.pushGateway.Close()
	}

	if c.pool != nil {
		c.pool.Close()
	}

	return closeErr
}
