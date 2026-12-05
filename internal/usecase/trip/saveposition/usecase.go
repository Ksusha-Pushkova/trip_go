// Package saveposition provides the use case for saving trip positions.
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

// UseCase saves trip positions through the repository.
type UseCase struct {
	repo      tripRepository
	txManager txManager
}

// New creates a use case for saving trip positions.
func New(repo tripRepository, txManager txManager) *UseCase {
	return &UseCase{repo: repo, txManager: txManager}
}

// Execute saves a trip position.
func (u *UseCase) Execute(ctx context.Context, pos tripdomain.Position) (int64, error) {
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

	return positionID, nil
}
