package push

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	pushv1 "github.com/Ksusha-Pushkova/trip_go/gen/push/v1"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Gateway interface {
	SendPositionRequest(ctx context.Context, recipientID, tripID uuid.UUID) error
	Close()
}

type grpcGateway struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
	logger  *slog.Logger
	metrics *telemetry.Metrics
}

func NewGateway(
	addr string,
	timeout time.Duration,
	logger *slog.Logger,
	metrics *telemetry.Metrics,
) (Gateway, error) {
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}

	return &grpcGateway{
		conn:    conn,
		client:  pushv1.NewPushServiceClient(conn),
		timeout: timeout,
		logger:  logger,
		metrics: metrics,
	}, nil
}

func (g *grpcGateway) SendPositionRequest(
	ctx context.Context,
	recipientID, tripID uuid.UUID,
) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: recipientID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{
			"trip_id": tripID.String(),
		},
	}

	start := time.Now()

	_, err := g.client.SendPush(ctx, req)

	duration := time.Since(start)
	code := status.Code(err)

	g.metrics.GRPCClientRequestFinished(
		ctx,
		pushv1.PushService_SendPush_FullMethodName,
		code.String(),
		duration,
	)

	if err != nil {

		g.metrics.PushGRPCError(ctx, code.String())

		if g.logger != nil {
			switch code {
			case codes.Unavailable:
				g.logger.Warn(
					"Push Service is unavailable",
					"grpc_code", code.String(),
					"recipient_id", recipientID,
					"trip_id", tripID,
					"error", err,
				)
			case codes.DeadlineExceeded:
				g.logger.Warn(
					"Push Service request deadline exceeded",
					"grpc_code", code.String(),
					"recipient_id", recipientID,
					"trip_id", tripID,
					"error", err,
				)
			case codes.ResourceExhausted:
				g.logger.Warn(
					"Push Service resource exhausted",
					"grpc_code", code.String(),
					"recipient_id", recipientID,
					"trip_id", tripID,
					"error", err,
				)
			default:
				g.logger.Error(
					"Push Service request failed",
					"grpc_code", code.String(),
					"recipient_id", recipientID,
					"trip_id", tripID,
					"error", err,
				)
			}
		}

		return fmt.Errorf("send push request: %w", err)
	}

	return nil
}

func (g *grpcGateway) Close() {
	if err := g.conn.Close(); err != nil && g.logger != nil {
		g.logger.Warn("close Push Service gRPC connection", "error", err)
	}
}
