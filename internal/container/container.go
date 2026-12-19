package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/Ksusha-Pushkova/trip_go/internal/config"
	"github.com/Ksusha-Pushkova/trip_go/internal/gateway/push"
	kafkainfra "github.com/Ksusha-Pushkova/trip_go/internal/infra/kafka"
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

type Container struct {
	pool            *pgxpool.Pool
	server          *httptransport.Server
	positionPool    *positions.Pool
	pushGateway     push.Gateway
	grpcServer      *grpctransport.Server
	eventProducer   *kafkainfra.Producer
	commandConsumer *kafkainfra.Consumer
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

	eventProducer := kafkainfra.NewProducer(
		cfg.BrokerBrokers,
		cfg.TripEventsTopic,
		appLogger,
		metrics,
	)

	activeTrips, err := tripRepo.CountActive(ctx)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("count active trips: %w", err)
	}
	metrics.SetActiveTrips(activeTrips)

	createUC := createusecase.New(tripRepo, txManager, metrics)
	commandConsumer := kafkainfra.NewConsumer(
		cfg.BrokerBrokers,
		cfg.TripCommandsTopic,
		cfg.ConsumerGroup,
		cfg.TripCommandsDLQTopic,
		createUC,
		appLogger,
		metrics,
		cfg.ShutdownTimeout,
	)
	getUC := getusecase.New(tripRepo)
	finishUC := finishusecase.New(
		tripRepo,
		txManager,
		metrics,
		eventProducer,
	)

	pushGateway, err := push.NewGateway(
		cfg.PushGRPCAddr,
		cfg.PushRequestTimeout,
		appLogger,
		metrics,
	)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create push gateway: %w", err)
	}

	positionPool := positions.New(
		tripRepo, pushGateway, metrics, appLogger,
		cfg.PositionCheckInterval, cfg.PositionStaleAfter,
		int(cfg.PositionWorkers), int(cfg.PositionQueueSize), cfg.PushRequestTimeout,
	)

	savePositionUC := savepositionusecase.New(
		tripRepo,
		txManager,
		positionPool,
		metrics,
	)

	positionPool.Start(context.Background())

	handlers := httptransport.NewHandlers(
		appLogger,
		createUC,
		getUC,
		finishUC,
		savePositionUC,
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
		pool:            pool,
		server:          server,
		positionPool:    positionPool,
		pushGateway:     pushGateway,
		grpcServer:      grpcServer,
		eventProducer:   eventProducer,
		commandConsumer: commandConsumer,
	}, nil
}

func (c *Container) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	serverErr := make(chan error, 2)
	consumerDone := make(chan error, 1)

	go func() {
		serverErr <- c.server.Run(runCtx)
	}()

	go func() {
		serverErr <- c.grpcServer.Run()
	}()

	go func() {
		consumerDone <- c.commandConsumer.Run(runCtx)
	}()

	select {
	case err := <-serverErr:
		cancel()

		consumerErr := <-consumerDone

		if err != nil {
			return errors.Join(
				fmt.Errorf("server stopped: %w", err),
				wrapConsumerError(consumerErr),
			)
		}

		return wrapConsumerError(consumerErr)

	case err := <-consumerDone:
		if ctx.Err() != nil {
			return nil
		}

		cancel()

		if err != nil {
			return fmt.Errorf("consumer stopped: %w", err)
		}

		return errors.New("consumer stopped unexpectedly")

	case <-ctx.Done():
		cancel()

		if err := <-consumerDone; err != nil {
			return fmt.Errorf("consumer shutdown: %w", err)
		}

		return nil
	}
}

func wrapConsumerError(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("consumer shutdown: %w", err)
}

func (c *Container) ShutdownHTTP(ctx context.Context) error {
	return c.server.Shutdown(ctx)
}

func (c *Container) ShutdownGRPC(ctx context.Context) error {
	return c.grpcServer.Shutdown(ctx)
}

func (c *Container) Close(ctx context.Context) error {
	var closeErr error

	if c.positionPool != nil {
		if err := c.positionPool.Stop(ctx); err != nil {
			return errors.Join(closeErr, fmt.Errorf("stop position pool: %w", err))
		}
	}

	if c.commandConsumer != nil {
		closeErr = errors.Join(closeErr, c.commandConsumer.Close())
	}

	if c.eventProducer != nil {
		closeErr = errors.Join(closeErr, c.eventProducer.Close())
	}

	if c.pushGateway != nil {
		c.pushGateway.Close()
	}

	if c.pool != nil {
		c.pool.Close()
	}

	return closeErr
}
