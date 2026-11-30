package container

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ksusha-Pushkova/trip_go/internal/config"
	"github.com/Ksusha-Pushkova/trip_go/internal/gateway/push"
	"github.com/Ksusha-Pushkova/trip_go/internal/repository/postgres"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	httptransport "github.com/Ksusha-Pushkova/trip_go/internal/transport/http"
	createusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/create"
	finishusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/finish"
	getusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/get"
	savepositionusecase "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/saveposition"
	"github.com/Ksusha-Pushkova/trip_go/internal/worker/positions"
)

type Container struct {
	pool         *pgxpool.Pool
	server       *httptransport.Server
	positionPool *positions.Pool
	pushGateway  push.Gateway
}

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

	return &Container{
		pool:         pool,
		server:       server,
		positionPool: positionPool,
		pushGateway:  pushGateway,
	}, nil
}

func (c *Container) Run(ctx context.Context) error {
	return c.server.Run(ctx)
}

// ShutdownHTTP останавливает HTTP-сервер в рамках общего контекста завершения.
func (c *Container) ShutdownHTTP(ctx context.Context) error {
	return c.server.Shutdown(ctx)
}

// Close останавливает фоновые задачи и освобождает ресурсы.
func (c *Container) Close(ctx context.Context) {
	if c.positionPool != nil {
		c.positionPool.Stop(ctx)
	}

	if c.pushGateway != nil {
		c.pushGateway.Close()
	}

	if c.pool != nil {
		c.pool.Close()
	}
}
