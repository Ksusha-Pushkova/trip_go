// Package telemetry provides application metrics and telemetry instrumentation.
package telemetry

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics stores application metrics for HTTP requests and trips.
type Metrics struct {
	httpDuration          metric.Float64Histogram
	grpcDuration          metric.Float64Histogram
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

	queueSizeMu   sync.RWMutex
	queueSizeFunc func() int64
}

// NewMetrics creates and registers application metrics.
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

	grpcDuration, err := meter.Float64Histogram(
		"grpc.server.request.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of gRPC server requests"),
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

	positionQueueSize, err := meter.Int64ObservableGauge(
		"tripgo.position_requests.queue.size",
		metric.WithDescription("Number of tasks in queue"),
	)
	if err != nil {
		return nil, err
	}

	metrics := &Metrics{
		httpDuration:          httpDuration,
		grpcDuration:          grpcDuration,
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
	)
	if err != nil {
		return nil, err
	}

	return metrics, nil
}

// SetQueueSizeFunc sets the callback used to observe the current position queue size.
func (m *Metrics) SetQueueSizeFunc(f func() int64) {
	if m == nil {
		return
	}

	m.queueSizeMu.Lock()
	defer m.queueSizeMu.Unlock()

	m.queueSizeFunc = f
}

// RequestStarted records the start of an HTTP request.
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

// RequestFinished records the completion and duration of an HTTP request.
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
	attributes := metric.WithAttributes(
		attribute.String("http.request.method", method),
		attribute.String("http.route", route),
		attribute.Int("http.response.status_code", status),
	)
	m.activeRequests.Add(ctx, -1, attributes)
	m.httpDuration.Record(ctx, duration.Seconds(), attributes)
}

// TripCreated records the creation of a trip.
func (m *Metrics) TripCreated(ctx context.Context) {
	if m == nil {
		return
	}
	m.tripsCreated.Add(ctx, 1)
	m.activeTrips.Add(1)
}

// TripCompleted records the completion of a trip.
func (m *Metrics) TripCompleted(ctx context.Context) {
	if m == nil {
		return
	}
	m.tripsCompleted.Add(ctx, 1)
	m.activeTrips.Add(-1)
}

// SetActiveTrips updates the current number of active trips.
func (m *Metrics) SetActiveTrips(count int64) {
	if m == nil {
		return
	}
	m.activeTrips.Store(count)
}

// PositionSaved records the saving of a new position.
func (m *Metrics) PositionSaved(ctx context.Context) {
	if m == nil {
		return
	}
	m.positionsSaved.Add(ctx, 1)
}

// StaleCheck records the result of checking a stale trip.
func (m *Metrics) StaleCheck(ctx context.Context, result string) {
	if m == nil {
		return
	}
	m.staleChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// PositionWorkerStarted increments active workers.
func (m *Metrics) PositionWorkerStarted(ctx context.Context) {
	if m == nil {
		return
	}
	m.positionWorkersActive.Add(ctx, 1)
}

// PositionWorkerStopped decrements active workers.
func (m *Metrics) PositionWorkerStopped(ctx context.Context) {
	if m == nil {
		return
	}
	m.positionWorkersActive.Add(ctx, -1)
}

// PositionRequest records the result of a position request.
func (m *Metrics) PositionRequest(ctx context.Context, result string) {
	if m == nil {
		return
	}
	m.positionRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// RecordPositionRequestDuration records the duration of a position request.
func (m *Metrics) RecordPositionRequestDuration(ctx context.Context, duration time.Duration, result string) {
	if m == nil {
		return
	}
	m.positionReqDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(attribute.String("result", result)))
}

// GRPCRequestStarted records the start of a gRPC request.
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

// GRPCRequestFinished records the completion of a gRPC request.
func (m *Metrics) GRPCRequestFinished(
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

	m.grpcActiveRequests.Add(ctx, -1, attrs)
	m.grpcRequests.Add(ctx, 1, attrs)
	m.grpcDuration.Record(ctx, duration.Seconds(), attrs)
}
