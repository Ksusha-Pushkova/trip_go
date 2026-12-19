package get

import (
	"context"
	"errors"
	"testing"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
)

func TestUseCase_Execute_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)

	id := uuid.New()
	expectedTrip := &tripdomain.Trip{
		ID:     id,
		Status: tripdomain.StatusActive,
	}

	repo.EXPECT().
		GetByID(gomock.Any(), id).
		Return(expectedTrip, nil)

	uc := New(repo)

	result, err := uc.Execute(context.Background(), id)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if result != expectedTrip {
		t.Fatalf("expected trip %v, got %v", expectedTrip, result)
	}
}

func TestUseCase_Execute_RepositoryError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)

	id := uuid.New()
	expectedErr := errors.New("database error")

	repo.EXPECT().
		GetByID(gomock.Any(), id).
		Return(nil, expectedErr)

	uc := New(repo)

	result, err := uc.Execute(context.Background(), id)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}

	if result != nil {
		t.Fatalf("expected nil trip, got %v", result)
	}
}

func TestUseCase_GetPositions_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)

	tripID := uuid.New()
	expectedTrip := &tripdomain.Trip{
		ID:     tripID,
		Status: tripdomain.StatusActive,
	}
	expectedPositions := []tripdomain.Position{
		{
			ID:        1,
			TripID:    tripID,
			Latitude:  55.7558,
			Longitude: 37.6173,
		},
		{
			ID:        2,
			TripID:    tripID,
			Latitude:  55.7512,
			Longitude: 37.6184,
		},
	}

	repo.EXPECT().
		GetByID(gomock.Any(), tripID).
		Return(expectedTrip, nil)

	repo.EXPECT().
		GetPositions(gomock.Any(), tripID).
		Return(expectedPositions, nil)

	uc := New(repo)

	result, err := uc.GetPositions(context.Background(), tripID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(result) != len(expectedPositions) {
		t.Fatalf("expected %d positions, got %d", len(expectedPositions), len(result))
	}
}

func TestUseCase_GetPositions_GetTripError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)

	tripID := uuid.New()
	expectedErr := errors.New("database error")

	repo.EXPECT().
		GetByID(gomock.Any(), tripID).
		Return(nil, expectedErr)

	uc := New(repo)

	result, err := uc.GetPositions(context.Background(), tripID)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}

	if result != nil {
		t.Fatalf("expected nil positions, got %v", result)
	}
}

func TestUseCase_GetPositions_RepositoryError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)

	tripID := uuid.New()
	expectedTrip := &tripdomain.Trip{
		ID:     tripID,
		Status: tripdomain.StatusActive,
	}
	expectedErr := errors.New("positions query error")

	repo.EXPECT().
		GetByID(gomock.Any(), tripID).
		Return(expectedTrip, nil)

	repo.EXPECT().
		GetPositions(gomock.Any(), tripID).
		Return(nil, expectedErr)

	uc := New(repo)

	result, err := uc.GetPositions(context.Background(), tripID)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}

	if result != nil {
		t.Fatalf("expected nil positions, got %v", result)
	}
}
