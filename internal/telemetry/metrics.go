package telemetry

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Metrics struct {
	httpDuration          metric.Float64Histogram
	rpcServerDuration     metric.Float64Histogram
	rpcClientDuration     metric.Float64Histogram
	grpcActiveRequests    metric.Int64UpDownCounter
	grpcRequests          metric.Int64Counter
	activeRequests        metric.Int64UpDownCounter
	tripsCreated          metric.Int64Counter
	tripsCompleted        metric.Int64Counter
	activeTrips           atomic.Int64
	positionsSaved        metric.Int64Counter
	staleChecks           metric.Int64Counter
	positionQueueSize     metric.Int64ObservableGauge
	positionWorkersActive metric.Int64UpDownCounter
	positionRequests      metric.Int64Counter
	positionReqDuration   metric.Float64Histogram
	pushGRPCErrors        metric.Int64Counter
	eventsPublished       metric.Int64Counter
	publishDuration       metric.Float64Histogram
	commandsConsumed      metric.Int64Counter

	queueSizeMu      sync.RWMutex
	queueSizeFunc    func() int64
	consumerLag      atomic.Int64
	consumerLagGauge metric.Int64ObservableGauge
}

func NewMetrics() (*Metrics, error) {
	meter := otel.Meter("trip-service")

	httpDuration, err := meter.Float64Histogram(
		"http.server.request.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of HTTP server requests"),
	)
	if err != nil {
		return nil, err
	}

	activeRequests, err := meter.Int64UpDownCounter(
		"http.server.active_requests",
		metric.WithDescription("Number of active HTTP requests"),
	)
	if err != nil {
		return nil, err
	}

	rpcServerDuration, err := meter.Float64Histogram(
		"rpc.server.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of incoming gRPC calls"),
	)
	if err != nil {
		return nil, err
	}

	rpcClientDuration, err := meter.Float64Histogram(
		"rpc.client.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of outgoing gRPC calls"),
	)
	if err != nil {
		return nil, err
	}

	grpcActiveRequests, err := meter.Int64UpDownCounter(
		"grpc.server.active_requests",
		metric.WithDescription("Number of active gRPC requests"),
	)
	if err != nil {
		return nil, err
	}

	grpcRequests, err := meter.Int64Counter(
		"grpc.server.requests",
		metric.WithDescription("Number of completed gRPC requests"),
	)
	if err != nil {
		return nil, err
	}

	tripsCreated, err := meter.Int64Counter(
		"tripgo.trips.created",
		metric.WithDescription("Number of created trips"),
	)
	if err != nil {
		return nil, err
	}

	tripsCompleted, err := meter.Int64Counter(
		"tripgo.trips.completed",
		metric.WithDescription("Number of completed trips"),
	)
	if err != nil {
		return nil, err
	}

	positionsSaved, err := meter.Int64Counter(
		"tripgo.positions.saved",
		metric.WithDescription("Number of saved positions"),
	)
	if err != nil {
		return nil, err
	}

	staleChecks, err := meter.Int64Counter(
		"tripgo.stale_checks",
		metric.WithDescription("Result of stale trips check"),
	)
	if err != nil {
		return nil, err
	}

	positionWorkersActive, err := meter.Int64UpDownCounter(
		"tripgo.position_requests.workers.active",
		metric.WithDescription("Number of active workers"),
	)
	if err != nil {
		return nil, err
	}

	positionRequests, err := meter.Int64Counter(
		"tripgo.position_requests",
		metric.WithDescription("Result of position request"),
	)
	if err != nil {
		return nil, err
	}

	positionReqDuration, err := meter.Float64Histogram(
		"tripgo.position_requests.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of position request"),
	)
	if err != nil {
		return nil, err
	}

	pushGRPCErrors, err := meter.Int64Counter(
		"tripgo.push.grpc.errors",
		metric.WithDescription("Number of failed gRPC calls to Push Service"),
	)
	if err != nil {
		return nil, err
	}

	positionQueueSize, err := meter.Int64ObservableGauge(
		"tripgo.position_requests.queue.size",
		metric.WithDescription("Number of tasks in queue"),
	)
	if err != nil {
		return nil, err
	}

	consumerLagGauge, err := meter.Int64ObservableGauge(
		"tripgo.consumer.lag",
		metric.WithDescription("Estimated number of unread Kafka messages for the consumer reader"),
	)
	if err != nil {
		return nil, err
	}

	eventsPublished, err := meter.Int64Counter(
		"tripgo.events.published",
		metric.WithDescription("Number of published trip events"),
	)
	if err != nil {
		return nil, fmt.Errorf("create events published counter: %w", err)
	}

	commandsConsumed, err := meter.Int64Counter(
		"tripgo.commands.consumed",
		metric.WithDescription("Number of consumed trip commands"),
	)
	if err != nil {
		return nil, fmt.Errorf("create commands consumed counter: %w", err)
	}

	publishDuration, err := meter.Float64Histogram(
		"messaging.publish.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Kafka message publish duration"),
	)
	if err != nil {
		return nil, fmt.Errorf("create publish duration histogram: %w", err)
	}

	metrics := &Metrics{
		httpDuration:          httpDuration,
		rpcServerDuration:     rpcServerDuration,
		rpcClientDuration:     rpcClientDuration,
		grpcActiveRequests:    grpcActiveRequests,
		grpcRequests:          grpcRequests,
		activeRequests:        activeRequests,
		tripsCreated:          tripsCreated,
		tripsCompleted:        tripsCompleted,
		positionsSaved:        positionsSaved,
		staleChecks:           staleChecks,
		positionQueueSize:     positionQueueSize,
		positionWorkersActive: positionWorkersActive,
		positionRequests:      positionRequests,
		positionReqDuration:   positionReqDuration,
		pushGRPCErrors:        pushGRPCErrors,
		eventsPublished:       eventsPublished,
		publishDuration:       publishDuration,
		commandsConsumed:      commandsConsumed,
		consumerLagGauge:      consumerLagGauge,
	}

	activeTripsGauge, err := meter.Int64ObservableGauge(
		"tripgo.trips.active",
		metric.WithDescription("Number of active trips"),
	)
	if err != nil {
		return nil, err
	}

	_, err = meter.RegisterCallback(
		func(_ context.Context, observer metric.Observer) error {
			observer.ObserveInt64(activeTripsGauge, metrics.activeTrips.Load())
			observer.ObserveInt64(consumerLagGauge, metrics.consumerLag.Load())
			metrics.queueSizeMu.RLock()
			queueSizeFunc := metrics.queueSizeFunc
			metrics.queueSizeMu.RUnlock()

			if queueSizeFunc != nil {
				observer.ObserveInt64(positionQueueSize, queueSizeFunc())
			}
			return nil
		},
		activeTripsGauge,
		positionQueueSize,
		consumerLagGauge,
	)
	if err != nil {
		return nil, err
	}

	return metrics, nil
}

func (m *Metrics) SetQueueSizeFunc(f func() int64) {
	if m == nil {
		return
	}

	m.queueSizeMu.Lock()
	defer m.queueSizeMu.Unlock()

	m.queueSizeFunc = f
}

func (m *Metrics) RequestStarted(ctx context.Context, method string, route string) {
	if m == nil {
		return
	}
	attributes := metric.WithAttributes(
		attribute.String("http.request.method", method),
		attribute.String("http.route", route),
	)
	m.activeRequests.Add(ctx, 1, attributes)
}

func (m *Metrics) RequestFinished(
	ctx context.Context,
	method string,
	route string,
	status int,
	duration time.Duration,
) {
	if m == nil {
		return
	}

	activeAttrs := metric.WithAttributes(
		attribute.String("http.request.method", method),
		attribute.String("http.route", route),
	)

	requestAttrs := metric.WithAttributes(
		attribute.String("http.request.method", method),
		attribute.String("http.route", route),
		attribute.Int("http.response.status_code", status),
	)

	m.activeRequests.Add(ctx, -1, activeAttrs)
	m.httpDuration.Record(ctx, duration.Seconds(), requestAttrs)
}

func (m *Metrics) TripCreated(ctx context.Context) {
	if m == nil {
		return
	}
	m.tripsCreated.Add(ctx, 1)
	m.activeTrips.Add(1)
}

func (m *Metrics) TripCompleted(ctx context.Context) {
	if m == nil {
		return
	}
	m.tripsCompleted.Add(ctx, 1)
	m.activeTrips.Add(-1)
}

func (m *Metrics) SetActiveTrips(count int64) {
	if m == nil {
		return
	}
	m.activeTrips.Store(count)
}

func (m *Metrics) PositionSaved(ctx context.Context) {
	if m == nil {
		return
	}
	m.positionsSaved.Add(ctx, 1)
}

func (m *Metrics) StaleCheck(ctx context.Context, result string) {
	if m == nil {
		return
	}
	m.staleChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *Metrics) PositionWorkerStarted(ctx context.Context) {
	if m == nil {
		return
	}
	m.positionWorkersActive.Add(ctx, 1)
}

func (m *Metrics) PositionWorkerStopped(ctx context.Context) {
	if m == nil {
		return
	}
	m.positionWorkersActive.Add(ctx, -1)
}

func (m *Metrics) PositionRequest(ctx context.Context, result string) {
	if m == nil {
		return
	}
	m.positionRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *Metrics) RecordPositionRequestDuration(ctx context.Context, duration time.Duration, result string) {
	if m == nil {
		return
	}
	m.positionReqDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(attribute.String("result", result)))
}

func (m *Metrics) GRPCRequestStarted(ctx context.Context, method string) {
	if m == nil {
		return
	}

	m.grpcActiveRequests.Add(
		ctx,
		1,
		metric.WithAttributes(attribute.String("rpc.method", method)),
	)
}

func (m *Metrics) GRPCRequestFinished(
	ctx context.Context,
	method string,
	code string,
	duration time.Duration,
) {
	if m == nil {
		return
	}

	activeAttrs := metric.WithAttributes(
		attribute.String("rpc.method", method),
	)

	requestAttrs := metric.WithAttributes(
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", code),
	)

	m.grpcActiveRequests.Add(ctx, -1, activeAttrs)
	m.grpcRequests.Add(ctx, 1, requestAttrs)
	m.rpcServerDuration.Record(ctx, duration.Seconds(), requestAttrs)
}

func (m *Metrics) PushGRPCError(ctx context.Context, code string) {
	if m == nil {
		return
	}

	m.pushGRPCErrors.Add(
		ctx,
		1,
		metric.WithAttributes(attribute.String("rpc.grpc.status_code", code)),
	)
}

func (m *Metrics) EventPublished(ctx context.Context, eventType, result string) {
	if m == nil {
		return
	}

	m.eventsPublished.Add(ctx, 1,
		metric.WithAttributes(
			attribute.String("event_type", eventType),
			attribute.String("result", result),
		),
	)
}

func (m *Metrics) PublishDuration(ctx context.Context, destination string, duration time.Duration) {
	if m == nil {
		return
	}

	m.publishDuration.Record(ctx, duration.Seconds(),
		metric.WithAttributes(
			attribute.String("messaging.destination.name", destination),
		),
	)
}

func (m *Metrics) CommandConsumed(ctx context.Context, result string) {
	if m == nil {
		return
	}

	m.commandsConsumed.Add(
		ctx,
		1,
		metric.WithAttributes(
			attribute.String("result", result),
		),
	)
}

func (m *Metrics) SetConsumerLag(lag int64) {
	if m == nil {
		return
	}

	m.consumerLag.Store(lag)
}

func (m *Metrics) GRPCClientRequestFinished(
	ctx context.Context,
	method string,
	code string,
	duration time.Duration,
) {
	if m == nil {
		return
	}

	attrs := metric.WithAttributes(
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", code),
	)

	m.rpcClientDuration.Record(ctx, duration.Seconds(), attrs)
}
