package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

type fakeMessageReader struct {
	committed []kafkago.Message
	commitErr error
}

func (r *fakeMessageReader) FetchMessage(context.Context) (kafkago.Message, error) {
	return kafkago.Message{}, errors.New("unexpected FetchMessage call")
}

func (r *fakeMessageReader) CommitMessages(_ context.Context, messages ...kafkago.Message) error {
	if r.commitErr != nil {
		return r.commitErr
	}
	r.committed = append(r.committed, messages...)
	return nil
}

func (r *fakeMessageReader) Close() error {
	return nil
}

type fakeDLQWriter struct {
	messages []kafkago.Message
	writeErr error
}

func (w *fakeDLQWriter) WriteMessages(_ context.Context, messages ...kafkago.Message) error {
	if w.writeErr != nil {
		return w.writeErr
	}
	w.messages = append(w.messages, messages...)
	return nil
}

func (w *fakeDLQWriter) Close() error {
	return nil
}

type fakeTripCommandExecutor struct {
	created    bool
	executeErr error
	called     bool
	trip       tripdomain.Trip
	commandID  uuid.UUID
}

func (e *fakeTripCommandExecutor) ExecuteCommand(
	_ context.Context,
	trip tripdomain.Trip,
	commandID uuid.UUID,
) (bool, error) {
	e.called = true
	e.trip = trip
	e.commandID = commandID
	return e.created, e.executeErr
}

func newTestConsumer(executor *fakeTripCommandExecutor) (*Consumer, *fakeMessageReader, *fakeDLQWriter) {
	reader := &fakeMessageReader{}
	writer := &fakeDLQWriter{}

	consumer := &Consumer{
		reader:    reader,
		dlqWriter: writer,
		useCase:   executor,
		metrics:   nil,
	}

	return consumer, reader, writer
}

func validCommandMessage() kafkago.Message {
	return kafkago.Message{
		Topic:     "trip.commands.v1",
		Partition: 0,
		Offset:    42,
		Value: []byte(`{
			"command_id": "11111111-1111-4111-8111-111111111111",
			"user_id": "22222222-2222-4222-8222-222222222222",
			"driver_id": "33333333-3333-4333-8333-333333333333",
			"start_point": {"latitude": 55.75, "longitude": 37.61},
			"end_point": {"latitude": 55.76, "longitude": 37.62},
			"price": 500,
			"issued_at": "2026-12-10T10:00:00Z"
		}`),
	}
}

func TestConsumerHandleMessageSuccess(t *testing.T) {
	executor := &fakeTripCommandExecutor{created: true}
	consumer, reader, writer := newTestConsumer(executor)

	err := consumer.HandleMessage(context.Background(), validCommandMessage())
	if err != nil {
		t.Fatalf("HandleMessage() error = %v", err)
	}
	if !executor.called {
		t.Fatal("expected command executor to be called")
	}
	if len(reader.committed) != 1 {
		t.Fatalf("expected 1 committed message, got %d", len(reader.committed))
	}
	if len(writer.messages) != 0 {
		t.Fatalf("expected no DLQ messages, got %d", len(writer.messages))
	}
}

func TestConsumerHandleMessageDuplicate(t *testing.T) {
	executor := &fakeTripCommandExecutor{created: false}
	consumer, reader, writer := newTestConsumer(executor)

	err := consumer.HandleMessage(context.Background(), validCommandMessage())
	if err != nil {
		t.Fatalf("HandleMessage() error = %v", err)
	}
	if !executor.called {
		t.Fatal("expected command executor to be called")
	}
	if len(reader.committed) != 1 {
		t.Fatalf("expected duplicate message to be committed, got %d commits", len(reader.committed))
	}
	if len(writer.messages) != 0 {
		t.Fatalf("expected no DLQ messages, got %d", len(writer.messages))
	}
}

func TestConsumerHandleMessageInvalidMessage(t *testing.T) {
	executor := &fakeTripCommandExecutor{}
	consumer, reader, writer := newTestConsumer(executor)

	message := validCommandMessage()
	message.Value = []byte(`{"invalid": true}`)

	err := consumer.HandleMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("HandleMessage() error = %v", err)
	}
	if executor.called {
		t.Fatal("command executor must not be called for invalid message")
	}
	if len(writer.messages) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(writer.messages))
	}
	if len(reader.committed) != 1 {
		t.Fatalf("expected message to be committed after DLQ delivery, got %d commits", len(reader.committed))
	}
}

func TestConsumerHandleMessageUseCaseErrorMovesToDLQ(t *testing.T) {
	executor := &fakeTripCommandExecutor{
		executeErr: errors.New("database unavailable"),
	}
	consumer, reader, writer := newTestConsumer(executor)

	message := validCommandMessage()

	err := consumer.HandleMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("HandleMessage() error = %v", err)
	}

	if !executor.called {
		t.Fatal("expected command executor to be called")
	}

	if len(writer.messages) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(writer.messages))
	}

	if string(writer.messages[0].Value) != string(message.Value) {
		t.Fatal("DLQ message body differs from original message")
	}

	headers := make(map[string]string)
	for _, header := range writer.messages[0].Headers {
		headers[header.Key] = string(header.Value)
	}

	if headers["dlq.error"] != "database unavailable" {
		t.Errorf(
			"dlq.error = %q, want %q",
			headers["dlq.error"],
			"database unavailable",
		)
	}

	if len(reader.committed) != 1 {
		t.Fatalf(
			"expected message to be committed after DLQ delivery, got %d commits",
			len(reader.committed),
		)
	}
}

func TestConsumerHandleMessageDriverBusy(t *testing.T) {
	executor := &fakeTripCommandExecutor{
		executeErr: tripdomain.ErrDriverBusy,
	}
	consumer, reader, writer := newTestConsumer(executor)

	err := consumer.HandleMessage(context.Background(), validCommandMessage())
	if err != nil {
		t.Fatalf("HandleMessage() error = %v", err)
	}

	if !executor.called {
		t.Fatal("expected command executor to be called")
	}
	if len(writer.messages) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(writer.messages))
	}
	if len(reader.committed) != 1 {
		t.Fatalf("expected message to be committed after DLQ delivery, got %d commits", len(reader.committed))
	}
}

func TestConsumerHandleMessageDLQHeaders(t *testing.T) {
	executor := &fakeTripCommandExecutor{}
	consumer, reader, writer := newTestConsumer(executor)

	message := validCommandMessage()
	message.Value = []byte(`{"invalid": true}`)

	err := consumer.HandleMessage(context.Background(), message)
	if err != nil {
		t.Fatalf("HandleMessage() error = %v", err)
	}

	if len(writer.messages) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(writer.messages))
	}

	dlqMessage := writer.messages[0]

	requiredHeaders := []string{
		"dlq.reason",
		"dlq.error",
		"dlq.original_topic",
		"dlq.original_partition",
		"dlq.original_offset",
		"dlq.occurred_at",
	}

	headers := make(map[string]string)
	for _, header := range dlqMessage.Headers {
		headers[header.Key] = string(header.Value)
	}

	for _, key := range requiredHeaders {
		if headers[key] == "" {
			t.Errorf("missing or empty DLQ header %q", key)
		}
	}

	if headers["dlq.original_topic"] != message.Topic {
		t.Errorf("original topic = %q, want %q", headers["dlq.original_topic"], message.Topic)
	}
	if headers["dlq.original_partition"] != "0" {
		t.Errorf("original partition = %q, want 0", headers["dlq.original_partition"])
	}
	if headers["dlq.original_offset"] != "42" {
		t.Errorf("original offset = %q, want 42", headers["dlq.original_offset"])
	}

	if len(reader.committed) != 1 {
		t.Fatalf("expected message to be committed after DLQ delivery")
	}
}

func TestConsumerHandleMessageDLQWriteError(t *testing.T) {
	executor := &fakeTripCommandExecutor{}
	consumer, reader, writer := newTestConsumer(executor)

	writer.writeErr = errors.New("DLQ unavailable")

	message := validCommandMessage()
	message.Value = []byte(`{"invalid": true}`)

	err := consumer.HandleMessage(context.Background(), message)

	if err == nil {
		t.Fatal("expected an error when DLQ write fails")
	}
	if len(reader.committed) != 0 {
		t.Fatal("message must not be committed when DLQ write fails")
	}
}

func TestConsumerHandleMessageCommitError(t *testing.T) {
	executor := &fakeTripCommandExecutor{created: true}
	consumer, reader, writer := newTestConsumer(executor)

	reader.commitErr = errors.New("broker unavailable")

	err := consumer.HandleMessage(context.Background(), validCommandMessage())

	if err == nil {
		t.Fatal("expected an error when commit fails")
	}
	if !executor.called {
		t.Fatal("expected command executor to be called")
	}
	if len(writer.messages) != 0 {
		t.Fatal("successfully processed message must not be sent to DLQ")
	}
}

type oneMessageReader struct {
	message   kafkago.Message
	mu        sync.Mutex
	delivered bool
}

func (r *oneMessageReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	if !r.delivered {
		r.delivered = true
		message := r.message
		r.mu.Unlock()
		return message, nil
	}
	r.mu.Unlock()

	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *oneMessageReader) CommitMessages(context.Context, ...kafkago.Message) error {
	return nil
}

func (r *oneMessageReader) Close() error {
	return nil
}

type blockingExecutor struct {
	started chan struct{}
	release chan struct{}
}

func (e *blockingExecutor) ExecuteCommand(
	context.Context,
	tripdomain.Trip,
	uuid.UUID,
) (bool, error) {
	close(e.started)
	<-e.release
	return true, nil
}

func TestConsumerRunWaitsForCurrentMessage(t *testing.T) {
	reader := &oneMessageReader{
		message: validCommandMessage(),
	}

	executor := &blockingExecutor{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	consumer := &Consumer{
		reader:    reader,
		dlqWriter: &fakeDLQWriter{},
		useCase:   executor,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- consumer.Run(ctx)
	}()

	select {
	case <-executor.started:
	case <-time.After(time.Second):
		t.Fatal("message processing did not start")
	}

	cancel()

	select {
	case err := <-done:
		t.Fatalf("Consumer stopped before current message finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(executor.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consumer.Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Consumer did not stop after current message finished")
	}
}

type sequenceMessageReader struct {
	messages []kafkago.Message
	mu       sync.Mutex
	index    int
}

func (r *sequenceMessageReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()

	if r.index < len(r.messages) {
		message := r.messages[r.index]
		r.index++
		r.mu.Unlock()
		return message, nil
	}

	r.mu.Unlock()

	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *sequenceMessageReader) CommitMessages(context.Context, ...kafkago.Message) error {
	return nil
}

func (r *sequenceMessageReader) Close() error {
	return nil
}

type partitionProgressExecutor struct {
	calls         int
	mu            sync.Mutex
	firstStarted  chan struct{}
	secondStarted chan struct{}
	release       chan struct{}
}

func (e *partitionProgressExecutor) ExecuteCommand(
	context.Context,
	tripdomain.Trip,
	uuid.UUID,
) (bool, error) {
	e.mu.Lock()
	e.calls++
	call := e.calls
	e.mu.Unlock()

	if call == 1 {
		close(e.firstStarted)
		<-e.release
	}

	if call == 2 {
		close(e.secondStarted)
	}

	return true, nil
}

func TestConsumerRunProcessesOtherPartitionWhenOneIsBlocked(t *testing.T) {
	messages := make([]kafkago.Message, 0, 19)

	for i := 0; i < 18; i++ {
		message := validCommandMessage()
		message.Partition = 0
		message.Offset = int64(i)
		messages = append(messages, message)
	}

	otherPartitionMessage := validCommandMessage()
	otherPartitionMessage.Partition = 1
	otherPartitionMessage.Offset = 0
	messages = append(messages, otherPartitionMessage)

	reader := &sequenceMessageReader{
		messages: messages,
	}

	executor := &partitionProgressExecutor{
		firstStarted:  make(chan struct{}),
		secondStarted: make(chan struct{}),
		release:       make(chan struct{}),
	}

	consumer := &Consumer{
		reader:    reader,
		dlqWriter: &fakeDLQWriter{},
		useCase:   executor,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- consumer.Run(ctx)
	}()

	select {
	case <-executor.firstStarted:
	case <-time.After(time.Second):
		close(executor.release)
		cancel()
		t.Fatal("first message processing did not start")
	}

	select {
	case <-executor.secondStarted:
	case <-time.After(time.Second):
		close(executor.release)
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("consumer did not stop after cancellation")
		}

		t.Fatal("message from another partition was blocked")
	}

	close(executor.release)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consumer.Run() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
}
