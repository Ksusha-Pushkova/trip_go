package grpctransport

import (
	"fmt"
	"time"

	tripv1 "github.com/Ksusha-Pushkova/trip_go/gen/trip/v1"
	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func toDomainDestination(coords *tripv1.Coordinates) tripdomain.Destination {
	if coords == nil {
		return tripdomain.Destination{}
	}

	return tripdomain.Destination{
		Latitude:  coords.GetLatitude(),
		Longitude: coords.GetLongitude(),
	}
}

func toProtoCoordinates(destination tripdomain.Destination) *tripv1.Coordinates {
	return &tripv1.Coordinates{
		Latitude:  destination.Latitude,
		Longitude: destination.Longitude,
	}
}

func toProtoTrip(t *tripdomain.Trip) *tripv1.Trip {
	if t == nil {
		return nil
	}

	result := &tripv1.Trip{
		Id:         t.ID.String(),
		UserId:     t.UserID.String(),
		DriverId:   t.DriverID.String(),
		StartPoint: toProtoCoordinates(t.Start),
		EndPoint:   toProtoCoordinates(t.End),
		Price:      t.Price,
		StartedAt:  timestamppb.New(t.StartedAt),
	}

	switch t.Status {
	case tripdomain.StatusActive:
		result.Status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case tripdomain.StatusCompleted:
		result.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		result.Status = tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}

	if t.FinishedAt != nil {
		result.FinishedAt = timestamppb.New(*t.FinishedAt)
	}

	if t.LastPositionAt != nil {
		result.LastPositionAt = timestamppb.New(*t.LastPositionAt)
	}

	return result
}

func toDomainTrip(req *tripv1.CreateTripRequest) (tripdomain.Trip, error) {
	userID, err := uuid.Parse(req.GetUserId())
	if err != nil {
		return tripdomain.Trip{}, fmt.Errorf("invalid user_id: %w", err)
	}

	if userID == uuid.Nil {
		return tripdomain.Trip{}, fmt.Errorf("invalid user_id: must not be empty")
	}

	driverID, err := uuid.Parse(req.GetDriverId())
	if err != nil {
		return tripdomain.Trip{}, fmt.Errorf("invalid driver_id: %w", err)
	}

	if driverID == uuid.Nil {
		return tripdomain.Trip{}, fmt.Errorf("invalid driver_id: must not be empty")
	}

	now := time.Now().UTC()

	return tripdomain.Trip{
		ID:        uuid.New(),
		UserID:    userID,
		DriverID:  driverID,
		Start:     toDomainDestination(req.GetStartPoint()),
		End:       toDomainDestination(req.GetEndPoint()),
		Price:     req.GetPrice(),
		Status:    tripdomain.StatusActive,
		StartedAt: now,
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

func toProtoPosition(position tripdomain.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:     position.ID,
		TripId: position.TripID.String(),
		Coordinates: &tripv1.Coordinates{
			Latitude:  position.Latitude,
			Longitude: position.Longitude,
		},
		RecordedAt: timestamppb.New(position.RecordedAt),
	}
}
