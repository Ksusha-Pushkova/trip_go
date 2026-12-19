package create

import (
	"context"
	"errors"
	"fmt"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
)

type tripMetrics interface {
	TripCreated(context.Context)
}

type UseCase struct {
	repo      tripRepository
	txManager txManager
	metrics   tripMetrics
}

func New(repo tripRepository, txManager txManager, metrics ...tripMetrics) *UseCase {
	var m tripMetrics
	if len(metrics) > 0 {
		m = metrics[0]
	}

	return &UseCase{
		repo:      repo,
		txManager: txManager,
		metrics:   m,
	}
}

func (u *UseCase) Execute(ctx context.Context, trip tripdomain.Trip) error {
	err := u.txManager.Do(ctx, func(ctx context.Context) error {
		if err := u.repo.Create(ctx, trip); err != nil {
			return fmt.Errorf("create trip: %w", err)
		}

		if err := u.repo.AddStatusHistory(
			ctx,
			trip.ID,
			"",
			tripdomain.StatusActive,
			"created",
		); err != nil {
			return fmt.Errorf("add status history: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	if u.metrics != nil {
		u.metrics.TripCreated(ctx)
	}

	return nil
}

var errDuplicateCommand = errors.New("duplicate command")

func (u *UseCase) ExecuteCommand(
	ctx context.Context,
	trip tripdomain.Trip,
	commandID uuid.UUID,
) (bool, error) {
	err := u.txManager.Do(ctx, func(ctx context.Context) error {
		if err := u.repo.LockCommand(ctx, commandID); err != nil {
			return err
		}

		exists, err := u.repo.ProcessedCommandExists(ctx, commandID)
		if err != nil {
			return err
		}

		if exists {
			return errDuplicateCommand
		}

		if err := u.repo.Create(ctx, trip); err != nil {
			return fmt.Errorf("create trip: %w", err)
		}

		if err := u.repo.AddStatusHistory(
			ctx,
			trip.ID,
			"",
			tripdomain.StatusActive,
			"created",
		); err != nil {
			return fmt.Errorf("add status history: %w", err)
		}

		if _, err := u.repo.CreateProcessedCommand(
			ctx,
			commandID,
			trip.ID,
		); err != nil {
			return err
		}

		return nil
	})

	if errors.Is(err, errDuplicateCommand) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if u.metrics != nil {
		u.metrics.TripCreated(ctx)
	}

	return true, nil
}
