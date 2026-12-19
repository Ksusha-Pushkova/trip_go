package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

const maxPendingMessages = 1024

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

type readerStatsProvider interface {
	Stats() kafkago.ReaderStats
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
		Addr:         kafkago.TCP(brokers...),
		Topic:        dlqTopic,
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireAll,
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
		return c.moveToDLQ(ctx, message, err)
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
		c.metrics.CommandConsumed(ctx, "dlq")
	}

	return nil
}

func (c *Consumer) Run(ctx context.Context) error {
	if c.logger != nil {
		c.logger.Info("Kafka consumer started")
	}

	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	statsReader, hasStats := c.reader.(readerStatsProvider)

	var lagTicker *time.Ticker

	if hasStats && c.metrics != nil {
		lagTicker = time.NewTicker(10 * time.Second)
		defer lagTicker.Stop()

		c.metrics.SetConsumerLag(statsReader.Stats().Lag)
	}

	type fetchResult struct {
		message kafkago.Message
		err     error
	}

	type partitionWorker struct {
		queue chan kafkago.Message
	}

	type selectCaseInfo struct {
		kind      int
		partition int
	}

	const (
		fetchCase = iota
		contextCase
		workerErrorCase
		sendCase
		lagCase
	)

	fetchCh := make(chan fetchResult)
	fetchDone := make(chan struct{})
	errCh := make(chan error, 1)

	go func() {
		defer close(fetchDone)
		defer close(fetchCh)

		for {
			message, err := c.reader.FetchMessage(fetchCtx)

			select {
			case fetchCh <- fetchResult{
				message: message,
				err:     err,
			}:
			case <-fetchCtx.Done():
				return
			}

			if err != nil {
				return
			}
		}
	}()

	workers := make(map[int]*partitionWorker)
	pending := make(map[int][]kafkago.Message)

	var workersWG sync.WaitGroup

	pendingCount := 0
	fetchClosed := false
	ctxDone := ctx.Done()

	var runErr error

	startWorker := func(partition int) {
		worker := &partitionWorker{
			queue: make(chan kafkago.Message),
		}

		workers[partition] = worker
		workersWG.Add(1)

		go func() {
			defer workersWG.Done()

			for message := range worker.queue {
				processCtx := context.WithoutCancel(ctx)

				var processCancel context.CancelFunc

				if c.shutdownTimeout > 0 {
					processCtx, processCancel = context.WithTimeout(
						processCtx,
						c.shutdownTimeout,
					)
				} else {
					processCtx, processCancel = context.WithCancel(
						processCtx,
					)
				}

				err := c.HandleMessage(processCtx, message)
				processCancel()

				if err != nil {
					select {
					case errCh <- err:
					default:
					}

					cancelFetch()
					return
				}
			}
		}()
	}

	for {
		if fetchClosed && pendingCount == 0 {
			break
		}

		cases := make([]reflect.SelectCase, 0, len(pending)+4)
		caseInfo := make([]selectCaseInfo, 0, len(pending)+4)

		if !fetchClosed && pendingCount < maxPendingMessages {
			cases = append(cases, reflect.SelectCase{
				Dir:  reflect.SelectRecv,
				Chan: reflect.ValueOf(fetchCh),
			})
			caseInfo = append(caseInfo, selectCaseInfo{
				kind: fetchCase,
			})
		}

		if ctxDone != nil {
			cases = append(cases, reflect.SelectCase{
				Dir:  reflect.SelectRecv,
				Chan: reflect.ValueOf(ctxDone),
			})
			caseInfo = append(caseInfo, selectCaseInfo{
				kind: contextCase,
			})
		}

		cases = append(cases, reflect.SelectCase{
			Dir:  reflect.SelectRecv,
			Chan: reflect.ValueOf(errCh),
		})
		caseInfo = append(caseInfo, selectCaseInfo{
			kind: workerErrorCase,
		})

		if lagTicker != nil {
			cases = append(cases, reflect.SelectCase{
				Dir:  reflect.SelectRecv,
				Chan: reflect.ValueOf(lagTicker.C),
			})
			caseInfo = append(caseInfo, selectCaseInfo{
				kind: lagCase,
			})
		}

		for partition, messages := range pending {
			if len(messages) == 0 {
				continue
			}

			worker := workers[partition]

			cases = append(cases, reflect.SelectCase{
				Dir:  reflect.SelectSend,
				Chan: reflect.ValueOf(worker.queue),
				Send: reflect.ValueOf(messages[0]),
			})
			caseInfo = append(caseInfo, selectCaseInfo{
				kind:      sendCase,
				partition: partition,
			})
		}

		chosen, received, ok := reflect.Select(cases)
		info := caseInfo[chosen]

		switch info.kind {
		case fetchCase:
			if !ok {
				fetchClosed = true
				continue
			}

			result := received.Interface().(fetchResult)

			if result.err != nil {
				if ctx.Err() == nil && runErr == nil {
					runErr = fmt.Errorf(
						"fetch Kafka message: %w",
						result.err,
					)
				}

				fetchClosed = true
				cancelFetch()
				continue
			}

			partition := result.message.Partition

			if _, exists := workers[partition]; !exists {
				startWorker(partition)
			}

			pending[partition] = append(
				pending[partition],
				result.message,
			)
			pendingCount++

			if c.logger != nil {
				c.logger.Debug(
					"Kafka message received",
					slog.Int("partition", partition),
					slog.Int64("offset", result.message.Offset),
				)
			}

		case contextCase:
			cancelFetch()
			ctxDone = nil

			pending = make(map[int][]kafkago.Message)
			pendingCount = 0

		case workerErrorCase:
			if ok {
				runErr = received.Interface().(error)
			}

			cancelFetch()
			fetchClosed = true

			pending = make(map[int][]kafkago.Message)
			pendingCount = 0

		case sendCase:
			partition := info.partition

			messages := pending[partition]
			pending[partition] = messages[1:]
			pendingCount--

			if len(pending[partition]) == 0 {
				delete(pending, partition)
			}

		case lagCase:
			c.metrics.SetConsumerLag(statsReader.Stats().Lag)
		}
	}

	<-fetchDone

	for _, worker := range workers {
		close(worker.queue)
	}

	workersWG.Wait()

	if runErr != nil {
		return runErr
	}

	return nil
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
