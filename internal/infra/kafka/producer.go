package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	tripCompletedEventType = "trip.completed"
	publishTimeout         = time.Second
)

type tripCompletedEvent struct {
	EventID    string `json:"event_id"`
	EventType  string `json:"event_type"`
	TripID     string `json:"trip_id"`
	UserID     string `json:"user_id"`
	DriverID   string `json:"driver_id"`
	Price      int64  `json:"price"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	OccurredAt string `json:"occurred_at"`
}

type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

type Producer struct {
	writer  messageWriter
	topic   string
	logger  *slog.Logger
	metrics *telemetry.Metrics
}

func NewProducer(
	brokers []string,
	topic string,
	logger *slog.Logger,
	metrics *telemetry.Metrics,
) *Producer {
	writer := &kafkago.Writer{
		Addr:     kafkago.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafkago.Hash{},
	}

	return &Producer{
		writer:  writer,
		topic:   topic,
		logger:  logger,
		metrics: metrics,
	}
}

func (p *Producer) PublishTripCompleted(
	ctx context.Context,
	trip *tripdomain.Trip,
) error {
	if trip == nil {
		return fmt.Errorf("trip is nil")
	}
	if trip.FinishedAt == nil {
		return fmt.Errorf("trip has no finished_at")
	}

	eventID := uuid.NewString()
	occurredAt := time.Now().UTC()

	event := tripCompletedEvent{
		EventID:    eventID,
		EventType:  tripCompletedEventType,
		TripID:     trip.ID.String(),
		UserID:     trip.UserID.String(),
		DriverID:   trip.DriverID.String(),
		Price:      trip.Price,
		StartedAt:  trip.StartedAt.UTC().Format(time.RFC3339),
		FinishedAt: trip.FinishedAt.UTC().Format(time.RFC3339),
		OccurredAt: occurredAt.Format(time.RFC3339),
	}

	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}

	publishCtx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()

	start := time.Now()

	err = p.writer.WriteMessages(publishCtx, kafkago.Message{
		Key:   []byte(trip.ID.String()),
		Value: body,
		Headers: []kafkago.Header{
			{Key: "event_type", Value: []byte(tripCompletedEventType)},
			{Key: "event_id", Value: []byte(eventID)},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})

	if p.metrics != nil {
		p.metrics.PublishDuration(ctx, p.topic, time.Since(start))
	}

	if err != nil {
		if p.metrics != nil {
			p.metrics.EventPublished(ctx, tripCompletedEventType, "error")
		}
		if p.logger != nil {
			p.logger.Error(
				"failed to publish trip completed event",
				"trip_id", trip.ID,
				"event_id", eventID,
				"error", err,
			)
		}
		return fmt.Errorf("publish trip completed event: %w", err)
	}

	if p.metrics != nil {
		p.metrics.EventPublished(ctx, tripCompletedEventType, "ok")
	}

	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
