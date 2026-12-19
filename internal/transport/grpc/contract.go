package grpctransport

import (
	"context"

	"github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
)

type createUseCase interface {
	Execute(ctx context.Context, trip trip.Trip) error
}

type getUseCase interface {
	Execute(ctx context.Context, id uuid.UUID) (*trip.Trip, error)
	GetPositions(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error)
}

type finishUseCase interface {
	Execute(ctx context.Context, id uuid.UUID) (*trip.Trip, error)
}

type savePositionUseCase interface {
	Execute(ctx context.Context, position trip.Position) (int64, error)
}
