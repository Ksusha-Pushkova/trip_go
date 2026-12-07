package grpctransport

import (
	"context"
	"time"

	tripv1 "github.com/Ksusha-Pushkova/trip_go/gen/trip/v1"
	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Handlers struct {
	tripv1.UnimplementedTripServiceServer

	createUC       createUseCase
	getUC          getUseCase
	finishUC       finishUseCase
	savePositionUC savePositionUseCase
}

func NewHandlers(
	createUC createUseCase,
	getUC getUseCase,
	finishUC finishUseCase,
	savePositionUC savePositionUseCase,
) *Handlers {
	return &Handlers{
		createUC:       createUC,
		getUC:          getUC,
		finishUC:       finishUC,
		savePositionUC: savePositionUC,
	}
}

func (h *Handlers) CreateTrip(
	ctx context.Context,
	req *tripv1.CreateTripRequest,
) (*tripv1.Trip, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	if req.GetStartPoint() == nil || req.GetEndPoint() == nil {
		return nil, status.Error(codes.InvalidArgument, "start_point and end_point are required")
	}

	domainTrip, err := toDomainTrip(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	if domainTrip.Price < 0 {
		return nil, status.Error(codes.InvalidArgument, "price must not be negative")
	}

	if !validCoordinates(domainTrip.Start) || !validCoordinates(domainTrip.End) {
		return nil, status.Error(codes.InvalidArgument, "coordinates are out of range")
	}

	if err := h.createUC.Execute(ctx, domainTrip); err != nil {
		return nil, toGRPCError(err)
	}

	return toProtoTrip(&domainTrip), nil
}

func validCoordinates(coords tripdomain.Destination) bool {
	return coords.Latitude >= -90 &&
		coords.Latitude <= 90 &&
		coords.Longitude >= -180 &&
		coords.Longitude <= 180
}

func (h *Handlers) GetTrip(
	ctx context.Context,
	req *tripv1.GetTripRequest,
) (*tripv1.Trip, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	id, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid trip_id")
	}

	result, err := h.getUC.Execute(ctx, id)
	if err != nil {
		return nil, toGRPCError(err)
	}

	return toProtoTrip(result), nil
}

func (h *Handlers) FinishTrip(
	ctx context.Context,
	req *tripv1.FinishTripRequest,
) (*tripv1.Trip, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	id, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid trip_id")
	}

	result, err := h.finishUC.Execute(ctx, id)
	if err != nil {
		return nil, toGRPCError(err)
	}

	return toProtoTrip(result), nil
}

func (h *Handlers) AddPosition(
	ctx context.Context,
	req *tripv1.AddPositionRequest,
) (*tripv1.Position, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid trip_id")
	}

	if req.GetCoordinates() == nil {
		return nil, status.Error(codes.InvalidArgument, "coordinates are required")
	}

	coordinates := toDomainDestination(req.GetCoordinates())
	if !validCoordinates(coordinates) {
		return nil, status.Error(codes.InvalidArgument, "coordinates are out of range")
	}

	recordedAt := req.GetRecordedAt()
	if recordedAt == nil {
		return nil, status.Error(codes.InvalidArgument, "recorded_at is required")
	}

	if err := recordedAt.CheckValid(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid recorded_at")
	}

	positionTime := recordedAt.AsTime().UTC()
	if positionTime.After(time.Now().UTC().Add(time.Minute)) {
		return nil, status.Error(codes.InvalidArgument, "recorded_at is too far in the future")
	}

	position := tripdomain.Position{
		TripID:     tripID,
		Latitude:   coordinates.Latitude,
		Longitude:  coordinates.Longitude,
		RecordedAt: positionTime,
	}

	positionID, err := h.savePositionUC.Execute(ctx, position)
	if err != nil {
		return nil, toGRPCError(err)
	}

	position.ID = positionID

	return toProtoPosition(position), nil
}

func (h *Handlers) ListPositions(
	ctx context.Context,
	req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid trip_id")
	}

	positions, err := h.getUC.GetPositions(ctx, tripID)
	if err != nil {
		return nil, toGRPCError(err)
	}

	result := &tripv1.ListPositionsResponse{
		Positions: make([]*tripv1.Position, 0, len(positions)),
	}

	for _, position := range positions {
		result.Positions = append(result.Positions, toProtoPosition(position))
	}

	return result, nil
}
