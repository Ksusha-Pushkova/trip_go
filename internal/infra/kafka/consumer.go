package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	consumerWorkers   = 4
	consumerQueueSize = 16
)

type tripCommandExecutor interface {
	ExecuteCommand(
		ctx context.Context,
		trip tripdomain.Trip,
		commandID uuid.UUID,
	) (bool, error)
}

type messageReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

type deadLetterWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

type Consumer struct {
	reader          messageReader
	dlqWriter       deadLetterWriter
	useCase         tripCommandExecutor
	logger          *slog.Logger
	metrics         *telemetry.Metrics
	dlqTopic        string
	shutdownTimeout time.Duration
}

func NewConsumer(
	brokers []string,
	topic string,
	groupID string,
	dlqTopic string,
	useCase tripCommandExecutor,
	logger *slog.Logger,
	metrics *telemetry.Metrics,
	shutdownTimeout time.Duration,
) *Consumer {
	if logger != nil {
		logger.Info(
			"creating Kafka reader",
			"brokers", brokers,
			"topic", topic,
			"group_id", groupID,
		)
	}
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        time.Second,
		CommitInterval: 0,
	})

	dlqWriter := &kafkago.Writer{
		Addr:     kafkago.TCP(brokers...),
		Topic:    dlqTopic,
		Balancer: &kafkago.Hash{},
	}

	return &Consumer{
		reader:          reader,
		dlqWriter:       dlqWriter,
		useCase:         useCase,
		logger:          logger,
		metrics:         metrics,
		dlqTopic:        dlqTopic,
		shutdownTimeout: shutdownTimeout,
	}
}

func (c *Consumer) HandleMessage(
	ctx context.Context,
	message kafkago.Message,
) error {
	command, err := decodeCreateTripCommand(message.Value)
	if err != nil {
		return c.moveToDLQ(ctx, message, err)
	}

	created, err := c.useCase.ExecuteCommand(
		ctx,
		command.toTrip(),
		command.CommandID,
	)
	if err != nil {
		if errors.Is(err, tripdomain.ErrDriverBusy) {
			return c.moveToDLQ(ctx, message, err)
		}

		return fmt.Errorf("execute create trip command: %w", err)
	}

	if c.logger != nil {
		c.logger.Info(
			"create trip command processed",
			"command_id", command.CommandID,
			"created", created,
		)
	}

	if err := c.reader.CommitMessages(ctx, message); err != nil {
		return fmt.Errorf("commit processed command: %w", err)
	}

	if c.logger != nil {
		c.logger.Info(
			"Kafka message committed",
			"topic", message.Topic,
			"partition", message.Partition,
			"offset", message.Offset,
		)
	}

	if c.metrics != nil {
		if created {
			c.metrics.CommandConsumed(ctx, "ok")
		} else {
			c.metrics.CommandConsumed(ctx, "duplicate")
		}
	}

	return nil
}

func (c *Consumer) moveToDLQ(
	ctx context.Context,
	message kafkago.Message,
	cause error,
) error {
	headers := append([]kafkago.Header(nil), message.Headers...)

	headers = append(headers,
		kafkago.Header{
			Key:   "dlq.reason",
			Value: []byte("unprocessable_message"),
		},
		kafkago.Header{
			Key:   "dlq.error",
			Value: []byte(cause.Error()),
		},
		kafkago.Header{
			Key:   "dlq.original_topic",
			Value: []byte(message.Topic),
		},
		kafkago.Header{
			Key:   "dlq.original_partition",
			Value: []byte(fmt.Sprint(message.Partition)),
		},
		kafkago.Header{
			Key:   "dlq.original_offset",
			Value: []byte(fmt.Sprint(message.Offset)),
		},
		kafkago.Header{
			Key:   "dlq.occurred_at",
			Value: []byte(time.Now().UTC().Format(time.RFC3339)),
		},
	)

	dlqMessage := kafkago.Message{
		Key:     message.Key,
		Value:   message.Value,
		Headers: headers,
	}

	if err := c.dlqWriter.WriteMessages(ctx, dlqMessage); err != nil {
		return fmt.Errorf("write message to DLQ: %w", err)
	}

	if err := c.reader.CommitMessages(ctx, message); err != nil {
		return fmt.Errorf("commit message after DLQ delivery: %w", err)
	}

	if c.logger != nil {
		c.logger.Error(
			"unprocessable command moved to DLQ",
			"topic", message.Topic,
			"partition", message.Partition,
			"offset", message.Offset,
			"error", cause,
		)
	}

	if c.metrics != nil {
		c.metrics.CommandConsumed(ctx, "error")
	}

	return nil
}

func (c *Consumer) Run(ctx context.Context) error {
	if c.logger != nil {
		c.logger.Info("Kafka consumer started", "dlq_topic", c.dlqTopic)
	}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	queues := make([]chan kafkago.Message, consumerWorkers)

	var workers sync.WaitGroup
	errCh := make(chan error, consumerWorkers+1)

	for i := 0; i < consumerWorkers; i++ {
		queues[i] = make(chan kafkago.Message, consumerQueueSize)

		workers.Add(1)

		go func(queue <-chan kafkago.Message) {
			defer workers.Done()

			for message := range queue {
				processCtx := context.WithoutCancel(ctx)

				var processCancel context.CancelFunc
				if c.shutdownTimeout > 0 {
					processCtx, processCancel = context.WithTimeout(
						processCtx,
						c.shutdownTimeout,
					)
				} else {
					processCtx, processCancel = context.WithCancel(processCtx)
				}

				err := c.HandleMessage(processCtx, message)
				processCancel()

				if err != nil {
					select {
					case errCh <- err:
					default:
					}

					cancel()
					return
				}
			}
		}(queues[i])
	}

fetchLoop:
	for {
		message, err := c.reader.FetchMessage(workerCtx)
		if err != nil {
			if c.logger != nil {
				c.logger.Error("Kafka fetch failed", "error", err)
			}

			if workerCtx.Err() != nil {
				break
			}

			cancel()

			select {
			case errCh <- fmt.Errorf("fetch Kafka message: %w", err):
			default:
			}

			break
		}

		if c.logger != nil {
			c.logger.Info(
				"Kafka message fetched",
				"topic", message.Topic,
				"partition", message.Partition,
				"offset", message.Offset,
			)
		}

		workerIndex := message.Partition % consumerWorkers

		select {
		case queues[workerIndex] <- message:
		case <-workerCtx.Done():
			break fetchLoop
		}
	}

	for _, queue := range queues {
		close(queue)
	}

	workers.Wait()

	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func (c *Consumer) Close() error {
	var closeErr error

	if c.reader != nil {
		closeErr = errors.Join(closeErr, c.reader.Close())
	}

	if c.dlqWriter != nil {
		closeErr = errors.Join(closeErr, c.dlqWriter.Close())
	}

	return closeErr
}
