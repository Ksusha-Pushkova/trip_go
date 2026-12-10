package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

type fakeWriter struct {
	messages []kafkago.Message
	err      error
}

func (f *fakeWriter) WriteMessages(
	_ context.Context,
	msgs ...kafkago.Message,
) error {
	f.messages = append(f.messages, msgs...)
	return f.err
}

func (f *fakeWriter) Close() error {
	return nil
}

func TestPublishTripCompleted(t *testing.T) {
	writer := &fakeWriter{}
	producer := &Producer{
		writer: writer,
		topic:  "trip.events.v1",
	}

	tripID := uuid.New()
	userID := uuid.New()
	driverID := uuid.New()
	startedAt := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	finishedAt := startedAt.Add(18 * time.Minute)

	trip := &tripdomain.Trip{
		ID:         tripID,
		UserID:     userID,
		DriverID:   driverID,
		Price:      1450,
		Status:     tripdomain.StatusCompleted,
		StartedAt:  startedAt,
		FinishedAt: &finishedAt,
	}

	err := producer.PublishTripCompleted(context.Background(), trip)
	if err != nil {
		t.Fatalf("PublishTripCompleted() error = %v", err)
	}

	if len(writer.messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(writer.messages))
	}

	msg := writer.messages[0]

	if string(msg.Key) != tripID.String() {
		t.Errorf("unexpected key: %s", msg.Key)
	}

	var event tripCompletedEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}

	if event.EventType != tripCompletedEventType {
		t.Errorf("unexpected event type: %s", event.EventType)
	}
	if event.TripID != tripID.String() {
		t.Errorf("unexpected trip ID: %s", event.TripID)
	}
	if event.UserID != userID.String() {
		t.Errorf("unexpected user ID: %s", event.UserID)
	}
	if event.DriverID != driverID.String() {
		t.Errorf("unexpected driver ID: %s", event.DriverID)
	}
	if event.Price != 1450 {
		t.Errorf("unexpected price: %d", event.Price)
	}
	if event.EventID == "" {
		t.Error("event ID must not be empty")
	}

	if len(msg.Headers) != 3 {
		t.Fatalf("expected 3 headers, got %d", len(msg.Headers))
	}

	headers := make(map[string]string)
	for _, header := range msg.Headers {
		headers[header.Key] = string(header.Value)
	}

	if headers["event_type"] != tripCompletedEventType {
		t.Errorf("unexpected event_type header: %s", headers["event_type"])
	}
	if headers["event_id"] != event.EventID {
		t.Errorf("event_id header does not match body")
	}
	if headers["content-type"] != "application/json" {
		t.Errorf("unexpected content-type: %s", headers["content-type"])
	}
}

func TestPublishTripCompletedReturnsError(t *testing.T) {
	writer := &fakeWriter{
		err: fmt.Errorf("kafka unavailable"),
	}
	producer := &Producer{
		writer: writer,
		topic:  "trip.events.v1",
	}

	trip := &tripdomain.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		StartedAt:  time.Now().UTC(),
		FinishedAt: ptrTime(time.Now().UTC()),
	}

	err := producer.PublishTripCompleted(context.Background(), trip)
	if err == nil {
		t.Fatal("expected publish error")
	}
}

func ptrTime(t time.Time) *time.Time {
	return &t
}
