package create

import (
	"context"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
)

type tripRepository interface {
	Create(ctx context.Context, trip tripdomain.Trip) error
	AddStatusHistory(
		ctx context.Context,
		tripID uuid.UUID,
		from tripdomain.Status,
		to tripdomain.Status,
		reason string,
	) error
	CreateProcessedCommand(
		ctx context.Context,
		commandID uuid.UUID,
		tripID uuid.UUID,
	) (bool, error)
	LockCommand(ctx context.Context, commandID uuid.UUID) error
	ProcessedCommandExists(ctx context.Context, commandID uuid.UUID) (bool, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}
