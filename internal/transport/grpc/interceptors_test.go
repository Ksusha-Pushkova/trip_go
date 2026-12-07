package grpctransport

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecoveryInterceptor(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	interceptor := recoveryInterceptor(logger)

	handler := func(
		ctx context.Context,
		req any,
	) (any, error) {
		panic("test panic")
	}

	resp, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/trip.v1.TripService/CreateTrip"},
		handler,
	)

	if resp != nil {
		t.Fatalf("expected nil response, got %v", resp)
	}

	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal status, got %v", status.Code(err))
	}
}

func TestLoggingInterceptor(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	interceptor := loggingInterceptor(logger)

	expectedResponse := "success"

	handler := func(
		ctx context.Context,
		req any,
	) (any, error) {
		return expectedResponse, nil
	}

	resp, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/trip.v1.TripService/CreateTrip"},
		handler,
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if resp != expectedResponse {
		t.Fatalf("expected %q, got %v", expectedResponse, resp)
	}
}

func TestTracingInterceptor(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(recorder),
	)

	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)

	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		_ = provider.Shutdown(context.Background())
	})

	interceptor := tracingInterceptor()
	expectedErr := errors.New("test error")

	handler := func(
		ctx context.Context,
		req any,
	) (any, error) {
		return nil, expectedErr
	}

	_, err := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/trip.v1.TripService/CreateTrip"},
		handler,
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected original error, got %v", err)
	}

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("expected 1 ended span, got %d", len(spans))
	}

	if spans[0].Status().Code != otelcodes.Error {
		t.Fatalf("expected Error span status, got %v", spans[0].Status().Code)
	}
}

func TestMetricsInterceptor(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
	)

	previousProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)

	t.Cleanup(func() {
		otel.SetMeterProvider(previousProvider)
		_ = provider.Shutdown(context.Background())
	})

	metrics, err := telemetry.NewMetrics()
	if err != nil {
		t.Fatalf("create metrics: %v", err)
	}

	interceptor := metricsInterceptor(metrics)

	handler := func(
		ctx context.Context,
		req any,
	) (any, error) {
		return "success", nil
	}

	_, err = interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{
			FullMethod: "/trip.v1.TripService/CreateTrip",
		},
		handler,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}

	var requests, activeRequests int64
	var durationCount uint64

	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "grpc.server.requests":
				data, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("unexpected requests metric type: %T", m.Data)
				}
				for _, point := range data.DataPoints {
					requests += point.Value
				}

			case "grpc.server.active_requests":
				data, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("unexpected active requests metric type: %T", m.Data)
				}
				for _, point := range data.DataPoints {
					activeRequests += point.Value
				}

			case "grpc.server.request.duration":
				data, ok := m.Data.(metricdata.Histogram[float64])
				if !ok {
					t.Fatalf("unexpected duration metric type: %T", m.Data)
				}
				for _, point := range data.DataPoints {
					durationCount += point.Count
				}
			}
		}
	}

	if requests != 1 {
		t.Errorf("expected 1 completed request, got %d", requests)
	}

	if activeRequests != 0 {
		t.Errorf("expected 0 active requests, got %d", activeRequests)
	}

	if durationCount != 1 {
		t.Errorf("expected 1 duration measurement, got %d", durationCount)
	}
}
