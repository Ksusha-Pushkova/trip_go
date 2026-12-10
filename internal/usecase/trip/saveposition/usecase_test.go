package saveposition

import (
	"context"
	"errors"
	"testing"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
)

type mockTripRepository struct {
	trip       *tripdomain.Trip
	getErr     error
	positionID int64
	saveErr    error
	getCalls   int
	saveCalls  int
}

func (m *mockTripRepository) GetByID(
	_ context.Context,
	_ uuid.UUID,
) (*tripdomain.Trip, error) {
	m.getCalls++
	return m.trip, m.getErr
}

func (m *mockTripRepository) SavePosition(
	_ context.Context,
	_ tripdomain.Position,
) (int64, error) {
	m.saveCalls++
	return m.positionID, m.saveErr
}

type mockTxManager struct {
	err   error
	calls int
}

func (m *mockTxManager) Do(
	ctx context.Context,
	fn func(context.Context) error,
) error {
	m.calls++
	if m.err != nil {
		return m.err
	}
	return fn(ctx)
}

func TestUseCase_Execute_Success(t *testing.T) {
	tripID := uuid.New()
	positionID := int64(42)

	repo := &mockTripRepository{
		trip: &tripdomain.Trip{
			ID:     tripID,
			Status: tripdomain.StatusActive,
		},
		positionID: positionID,
	}
	tx := &mockTxManager{}

	uc := New(repo, tx)

	pos := tripdomain.Position{
		TripID:     tripID,
		Latitude:   55.75,
		Longitude:  37.61,
		RecordedAt: time.Now(),
	}

	got, err := uc.Execute(context.Background(), pos)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got != positionID {
		t.Fatalf("expected position ID %d, got %d", positionID, got)
	}

	if tx.calls != 1 {
		t.Errorf("expected 1 transaction call, got %d", tx.calls)
	}

	if repo.getCalls != 1 {
		t.Errorf("expected 1 GetByID call, got %d", repo.getCalls)
	}

	if repo.saveCalls != 1 {
		t.Errorf("expected 1 SavePosition call, got %d", repo.saveCalls)
	}
}

func TestUseCase_Execute_GetTripError(t *testing.T) {
	expectedErr := errors.New("database error")

	repo := &mockTripRepository{
		getErr: expectedErr,
	}
	tx := &mockTxManager{}

	uc := New(repo, tx)

	_, err := uc.Execute(context.Background(), tripdomain.Position{
		TripID: uuid.New(),
	})

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}

	if repo.saveCalls != 0 {
		t.Errorf("SavePosition should not be called, got %d calls", repo.saveCalls)
	}
}

func TestUseCase_Execute_TripCompleted(t *testing.T) {
	repo := &mockTripRepository{
		trip: &tripdomain.Trip{
			ID:     uuid.New(),
			Status: tripdomain.StatusCompleted,
		},
	}
	tx := &mockTxManager{}

	uc := New(repo, tx)

	_, err := uc.Execute(context.Background(), tripdomain.Position{
		TripID: uuid.New(),
	})

	if !errors.Is(err, tripdomain.ErrTripCompleted) {
		t.Fatalf("expected ErrTripCompleted, got %v", err)
	}

	if repo.saveCalls != 0 {
		t.Errorf("SavePosition should not be called, got %d calls", repo.saveCalls)
	}
}

func TestUseCase_Execute_SavePositionError(t *testing.T) {
	expectedErr := errors.New("save position failed")

	repo := &mockTripRepository{
		trip: &tripdomain.Trip{
			ID:     uuid.New(),
			Status: tripdomain.StatusActive,
		},
		saveErr: expectedErr,
	}
	tx := &mockTxManager{}

	uc := New(repo, tx)

	_, err := uc.Execute(context.Background(), tripdomain.Position{
		TripID: uuid.New(),
	})

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}

	if repo.saveCalls != 1 {
		t.Errorf("expected 1 SavePosition call, got %d", repo.saveCalls)
	}
}
