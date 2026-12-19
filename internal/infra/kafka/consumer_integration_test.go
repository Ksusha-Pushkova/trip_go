//go:build integration

package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Ksusha-Pushkova/trip_go/internal/repository/postgres"
	createuc "github.com/Ksusha-Pushkova/trip_go/internal/usecase/trip/create"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	kafkago "github.com/segmentio/kafka-go"
)

func ptrInt64(value int64) *int64 {
    return &value
}

func TestConsumerIntegration_CommandCreatesTripInPostgres(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	brokers := integrationBrokers()
	topic := os.Getenv("TRIP_COMMANDS_TOPIC")
	dlqTopic := os.Getenv("TRIP_COMMANDS_DLQ_TOPIC")

	if databaseURL == "" || len(brokers) == 0 || topic == "" || dlqTopic == "" {
		t.Skip("set DATABASE_URL, BROKER_BROKERS, TRIP_COMMANDS_TOPIC and TRIP_COMMANDS_DLQ_TOPIC")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("create PostgreSQL pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}

	const queryTimeout = 5 * time.Second

	repo := postgres.NewTripRepository(pool, queryTimeout)
	txManager := postgres.NewTxManager(pool, queryTimeout)
	useCase := createuc.New(repo, txManager)

	command := createTripCommand{
		CommandID: uuid.New(),
		UserID:    uuid.New(),
		DriverID:  uuid.New(),
		StartPoint: &commandCoordinates{
			Latitude:  55.751244,
			Longitude: 37.618423,
		},
		EndPoint: commandCoordinates{
			Latitude:  55.760000,
			Longitude: 37.620000,
		},
		Price:    ptrInt64(777),
		IssuedAt: time.Now().UTC(),
	}

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        "trip-service-integration-" + uuid.NewString(),
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        time.Second,
		CommitInterval: 0,
		StartOffset:    kafkago.LastOffset,
	})

	dlqWriter := &kafkago.Writer{
		Addr:     kafkago.TCP(brokers...),
		Topic:    dlqTopic,
		Balancer: &kafkago.Hash{},
	}

	consumer := &Consumer{
		reader:          reader,
		dlqWriter:       dlqWriter,
		useCase:         useCase,
		dlqTopic:        dlqTopic,
		shutdownTimeout: 10 * time.Second,
	}

	runCtx, stopConsumer := context.WithCancel(ctx)
	consumerDone := make(chan error, 1)

	go func() {
		consumerDone <- consumer.Run(runCtx)
	}()

	t.Cleanup(func() {
		stopConsumer()

		select {
		case runErr := <-consumerDone:
			if runErr != nil {
				t.Errorf("consumer.Run(): %v", runErr)
			}
		case <-time.After(12 * time.Second):
			t.Error("consumer did not stop in time")
		}

		if err := consumer.Close(); err != nil {
			t.Errorf("close consumer: %v", err)
		}

		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cleanupCancel()

		_, err := pool.Exec(
			cleanupCtx,
			`DELETE FROM trip_status_history
			 WHERE trip_id IN (
			   SELECT trip_id FROM processed_commands WHERE command_id = $1
			 )`,
			command.CommandID,
		)
		if err != nil {
			t.Errorf("cleanup trip status history: %v", err)
		}

		_, err = pool.Exec(
			cleanupCtx,
			`DELETE FROM processed_commands WHERE command_id = $1`,
			command.CommandID,
		)
		if err != nil {
			t.Errorf("cleanup processed command: %v", err)
		}

		_, err = pool.Exec(
			cleanupCtx,
			`DELETE FROM trips WHERE driver_id = $1`,
			command.DriverID,
		)
		if err != nil {
			t.Errorf("cleanup trip: %v", err)
		}
	})

	if err := waitForReaderFetch(ctx, reader); err != nil {
		t.Fatalf("consumer did not start fetching: %v", err)
	}

	payload, err := json.Marshal(command)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}

	producer := &kafkago.Writer{
		Addr:     kafkago.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafkago.Hash{},
	}
	defer producer.Close()

	err = producer.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(command.DriverID.String()),
		Value: payload,
	})
	if err != nil {
		t.Fatalf("publish command to Kafka: %v", err)
	}

	tripID, err := waitForProcessedCommand(ctx, pool, command.CommandID)
	if err != nil {
		t.Fatalf("consumer did not process command: %v", err)
	}

	var userID uuid.UUID
	var driverID uuid.UUID
	var price int64

	err = pool.QueryRow(
		ctx,
		`SELECT user_id, driver_id, price
		 FROM trips
		 WHERE id = $1`,
		tripID,
	).Scan(&userID, &driverID, &price)
	if err != nil {
		t.Fatalf("created trip was not found: %v", err)
	}

	if userID != command.UserID {
		t.Errorf("trip user_id = %s, want %s", userID, command.UserID)
	}
	if driverID != command.DriverID {
		t.Errorf("trip driver_id = %s, want %s", driverID, command.DriverID)
	}
	if price != command.Price {
		t.Errorf("trip price = %d, want %d", price, command.Price)
	}

	var processedCount int
	err = pool.QueryRow(
		ctx,
		`SELECT COUNT(*)
		 FROM processed_commands
		 WHERE command_id = $1 AND trip_id = $2`,
		command.CommandID,
		tripID,
	).Scan(&processedCount)
	if err != nil {
		t.Fatalf("count processed command: %v", err)
	}
	if processedCount != 1 {
		t.Fatalf("processed command rows = %d, want 1", processedCount)
	}
}

func integrationBrokers() []string {
	raw := strings.TrimSpace(os.Getenv("BROKER_BROKERS"))
	if raw == "" {
		return nil
	}

	var brokers []string
	for _, broker := range strings.Split(raw, ",") {
		if broker = strings.TrimSpace(broker); broker != "" {
			brokers = append(brokers, broker)
		}
	}

	return brokers
}

func waitForReaderFetch(
	ctx context.Context,
	reader *kafkago.Reader,
) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		if reader.Stats().Fetches > 0 {
			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for Kafka fetch: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitForProcessedCommand(
	ctx context.Context,
	pool *pgxpool.Pool,
	commandID uuid.UUID,
) (uuid.UUID, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		var tripID uuid.UUID

		err := pool.QueryRow(
			ctx,
			`SELECT trip_id
			 FROM processed_commands
			 WHERE command_id = $1`,
			commandID,
		).Scan(&tripID)

		if err == nil {
			return tripID, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, fmt.Errorf("query processed command: %w", err)
		}

		select {
		case <-ctx.Done():
			return uuid.Nil, fmt.Errorf("wait for processed command: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
