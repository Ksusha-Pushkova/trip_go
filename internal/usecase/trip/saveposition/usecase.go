
package saveposition

import (
	"context"
	"fmt"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
)

type tripRepository interface {
	GetByID(ctx context.Context, id uuid.UUID) (*tripdomain.Trip, error)
	SavePosition(ctx context.Context, pos tripdomain.Position) (int64, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type positionQueue interface {
	CancelInQueue(tripID uuid.UUID)
}

type positionMetrics interface {
	PositionSaved(ctx context.Context)
}

type UseCase struct {
	repo      tripRepository
	txManager txManager
	queue     positionQueue
	metrics   positionMetrics
}

func New(
	repo tripRepository,
	txManager txManager,
	queue positionQueue,
	metrics positionMetrics,
) *UseCase {
	return &UseCase{
		repo:      repo,
		txManager: txManager,
		queue:     queue,
		metrics:   metrics,
	}
}

func (u *UseCase) Execute(
	ctx context.Context,
	pos tripdomain.Position,
) (int64, error) {
	var positionID int64

	err := u.txManager.Do(ctx, func(ctx context.Context) error {
		trip, err := u.repo.GetByID(ctx, pos.TripID)
		if err != nil {
			return err
		}

		if trip.Status != tripdomain.StatusActive {
			return tripdomain.ErrTripCompleted
		}

		positionID, err = u.repo.SavePosition(ctx, pos)
		if err != nil {
			return fmt.Errorf("save position: %w", err)
		}

		return nil
	})
	if err != nil {
		return 0, err
	}

	if u.queue != nil {
		u.queue.CancelInQueue(pos.TripID)
	}

	if u.metrics != nil {
		u.metrics.PositionSaved(ctx)
	}

	return positionID, nil
}
