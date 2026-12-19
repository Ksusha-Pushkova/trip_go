package push

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	pushv1 "github.com/Ksusha-Pushkova/trip_go/gen/push/v1"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testPushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *testPushServer) SendPush(
	ctx context.Context,
	req *pushv1.SendPushRequest,
) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func startTestGateway(
	t *testing.T,
	timeout time.Duration,
	handler func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error),
	serverOptions ...grpc.ServerOption,
) Gateway {
	return startTestGatewayWithMetrics(
		t, timeout, handler, nil, serverOptions...,
	)
}

func startTestGatewayWithMetrics(
	t *testing.T,
	timeout time.Duration,
	handler func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error),
	metrics *telemetry.Metrics,
	serverOptions ...grpc.ServerOption,
) Gateway {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := grpc.NewServer(serverOptions...)
	pushv1.RegisterPushServiceServer(server, &testPushServer{
		send: handler,
	})

	go func() {
		_ = server.Serve(listener)
	}()

	t.Cleanup(server.Stop)

	gateway, err := NewGateway(listener.Addr().String(), timeout, nil, metrics)
	if err != nil {
		t.Fatalf("create gateway: %v", err)
	}

	t.Cleanup(gateway.Close)

	return gateway
}

func TestSendPositionRequestSuccess(t *testing.T) {
	recipientID := uuid.New()
	tripID := uuid.New()

	gateway := startTestGateway(
		t,
		time.Second,
		func(_ context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			if req.GetRequestId() == "" {
				t.Error("request_id is empty")
			}

			if req.GetRecipientId() != recipientID.String() {
				t.Errorf("unexpected recipient_id: %s", req.GetRecipientId())
			}

			if req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
				t.Errorf("unexpected push kind: %v", req.GetKind())
			}

			if req.GetData()["trip_id"] != tripID.String() {
				t.Errorf("unexpected trip_id: %s", req.GetData()["trip_id"])
			}

			return &pushv1.SendPushResponse{
				MessageId: "message-123",
			}, nil
		},
	)

	err := gateway.SendPositionRequest(context.Background(), recipientID, tripID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendPositionRequestGRPCError(t *testing.T) {
	gateway := startTestGateway(
		t,
		time.Second,
		func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			return nil, status.Error(codes.Unavailable, "service unavailable")
		},
	)

	err := gateway.SendPositionRequest(context.Background(), uuid.New(), uuid.New())
	if err == nil {
		t.Fatal("expected gRPC error")
	}

	if status.Code(errors.Unwrap(err)) != codes.Unavailable {
		t.Fatalf("expected Unavailable status, got: %v", status.Code(errors.Unwrap(err)))
	}
}

func TestSendPositionRequestContextCancellation(t *testing.T) {
	started := make(chan struct{})

	gateway := startTestGateway(
		t,
		5*time.Second,
		func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			close(started)
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		},
	)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- gateway.SendPositionRequest(ctx, uuid.New(), uuid.New())
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("server did not receive request")
	}

	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected cancellation error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request did not stop after context cancellation")
	}
}

func TestGatewayClose(t *testing.T) {
	gateway, err := NewGateway("127.0.0.1:9095", time.Second, nil, nil)
	if err != nil {
		t.Fatalf("create gateway: %v", err)
	}

	gateway.Close()
}

func TestSendPositionRequestTimeout(t *testing.T) {
	gateway := startTestGateway(
		t,
		50*time.Millisecond,
		func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		},
	)

	err := gateway.SendPositionRequest(context.Background(), uuid.New(), uuid.New())
	if err == nil {
		t.Fatal("expected timeout error")
	}

	if status.Code(errors.Unwrap(err)) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded status, got: %v", status.Code(errors.Unwrap(err)))
	}
}

func TestSendPositionRequestPropagatesTraceContext(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(recorder),
	)

	oldProvider := otel.GetTracerProvider()
	oldPropagator := otel.GetTextMapPropagator()

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	t.Cleanup(func() {
		otel.SetTracerProvider(oldProvider)
		otel.SetTextMapPropagator(oldPropagator)
		_ = tp.Shutdown(context.Background())
	})

	serverTrace := make(chan trace.SpanContext, 1)

	gateway := startTestGateway(
		t,
		time.Second,
		func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			serverTrace <- trace.SpanContextFromContext(ctx)
			return &pushv1.SendPushResponse{MessageId: "message-123"}, nil
		},
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)

	tracer := tp.Tracer("test")
	parentCtx, parentSpan := tracer.Start(context.Background(), "positions.process_task")
	parentSpanContext := parentSpan.SpanContext()

	err := gateway.SendPositionRequest(parentCtx, uuid.New(), uuid.New())
	parentSpan.End()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var propagated trace.SpanContext
	select {
	case propagated = <-serverTrace:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not receive trace context")
	}

	if !propagated.IsValid() {
		t.Fatal("propagated span context is invalid")
	}

	if propagated.TraceID() != parentSpanContext.TraceID() {
		t.Fatal("gRPC request has a different trace ID")
	}

	if propagated.SpanID() == parentSpanContext.SpanID() {
		t.Fatal("gRPC request did not create its own client span")
	}

	var clientSpanFound bool

	for _, span := range recorder.Ended() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}

		clientSpanFound = true

		if span.SpanContext().TraceID() != parentSpanContext.TraceID() {
			t.Fatal("gRPC client span belongs to a different trace")
		}

		if span.Parent().SpanID() != parentSpanContext.SpanID() {
			t.Fatal("gRPC client span has an unexpected parent")
		}
	}

	if !clientSpanFound {
		t.Fatal("expected an ended gRPC client span")
	}
}

func TestSendPositionRequestRecordsClientDuration(t *testing.T) {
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

	gateway := startTestGatewayWithMetrics(
		t,
		time.Second,
		func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			return &pushv1.SendPushResponse{
				MessageId: "message-123",
			}, nil
		},
		metrics,
	)

	err = gateway.SendPositionRequest(
		context.Background(),
		uuid.New(),
		uuid.New(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}

	var metricFound bool

	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "rpc.client.duration" {
				continue
			}

			metricFound = true

			data, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("unexpected metric type: %T", m.Data)
			}

			if len(data.DataPoints) != 1 {
				t.Fatalf(
					"expected 1 data point, got %d",
					len(data.DataPoints),
				)
			}

			point := data.DataPoints[0]

			if point.Count != 1 {
				t.Errorf("expected 1 measurement, got %d", point.Count)
			}

			methodValue, methodExists := point.Attributes.Value(attribute.Key("rpc.method"))
			if !methodExists {
				t.Fatal("rpc.method attribute is missing")
			}

			method := methodValue.AsString()
			if method != pushv1.PushService_SendPush_FullMethodName {
				t.Errorf(
					"unexpected rpc.method: got %q, want %q",
					method,
					pushv1.PushService_SendPush_FullMethodName,
				)
			}

			codeValue, codeExists := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
			if !codeExists {
				t.Fatal("rpc.grpc.status_code attribute is missing")
			}

			code := codeValue.AsString()
			if code != codes.OK.String() {
				t.Errorf(
					"unexpected rpc.grpc.status_code: got %q, want %q",
					code,
					codes.OK.String(),
				)
			}
		}
	}

	if !metricFound {
		t.Fatal("rpc.client.duration metric was not recorded")
	}
}
