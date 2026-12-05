package httptransport

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Ksusha-Pushkova/trip_go/api"
	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/Ksusha-Pushkova/trip_go/internal/telemetry"
	"github.com/google/uuid"
)

// SavePositionUseCase — интерфейс для юзкейса сохранения координаты.
type SavePositionUseCase interface {
	Execute(ctx context.Context, pos tripdomain.Position) (int64, error)
}

// PositionPool — интерфейс для отмены задачи в пуле.
type PositionPool interface {
	CancelInQueue(tripID uuid.UUID)
}

// Handlers implements the HTTP handlers for trip and health endpoints.
type Handlers struct {
	logger               *slog.Logger
	createUseCase        createUseCase
	getUseCase           getUseCase
	finishUseCase        finishUseCase
	savePositionUseCase  SavePositionUseCase
	positionPool         PositionPool
	metrics              *telemetry.Metrics
	readiness            readinessChecker
	databaseQueryTimeout time.Duration
}

type savePositionRequest struct {
	Coordinates *positionCoordinates `json:"coordinates"`
	RecordedAt  *time.Time           `json:"recorded_at"`
}

type positionCoordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// NewHandlers creates a new set of HTTP handlers.
func NewHandlers(
	logger *slog.Logger,
	createUC createUseCase,
	getUC getUseCase,
	finishUC finishUseCase,
	savePositionUC SavePositionUseCase,
	pool PositionPool,
	metrics *telemetry.Metrics,
	readiness readinessChecker,
	databaseQueryTimeout time.Duration,
) *Handlers {
	return &Handlers{
		logger:               logger,
		createUseCase:        createUC,
		getUseCase:           getUC,
		finishUseCase:        finishUC,
		savePositionUseCase:  savePositionUC,
		positionPool:         pool,
		metrics:              metrics,
		readiness:            readiness,
		databaseQueryTimeout: databaseQueryTimeout,
	}
}

var _ api.ServerInterface = (*Handlers)(nil)

// Health returns the health status of the service.
func (h *Handlers) Health(
	w http.ResponseWriter,
	_ *http.Request,
) {
	writeJSON(
		w,
		http.StatusOK,
		api.HealthResponse{Status: api.Ok},
	)
}

// Ready checks whether the service dependencies are ready.
func (h *Handlers) Ready(
	w http.ResponseWriter,
	r *http.Request,
) {
	ctx, cancel := context.WithTimeout(
		r.Context(),
		h.databaseQueryTimeout,
	)
	defer cancel()

	if err := h.readiness.Ping(ctx); err != nil {
		h.logger.Warn("readiness check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, api.HealthResponse{Status: api.Unavailable})
		return
	}

	writeJSON(w, http.StatusOK, api.HealthResponse{Status: api.Ok})
}

// CreateTrip validates the request and creates a new trip.
func (h *Handlers) CreateTrip(
	w http.ResponseWriter,
	r *http.Request,
	_ api.CreateTripParams,
) {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var body api.TripData
	if err := dec.Decode(&body); err != nil {
		h.logger.Warn("invalid createTrip body", "error", err)
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "Request body is not valid JSON or contains unknown fields")
		return
	}

	if dec.More() {
		h.logger.Warn("invalid createTrip body", "error", "multiple JSON objects")
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "Request body must contain only one JSON object")
		return
	}

	if err := validateTripData(body); err != nil {
		h.logger.Warn("createTrip validation failed", "error", err)
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", err.Error())
		return
	}

	now := time.Now().UTC()

	trip := tripdomain.Trip{
		ID:       uuid.New(),
		UserID:   body.UserId,
		DriverID: body.DriverId,
		Start: tripdomain.Destination{
			Latitude:  body.StartPoint.Latitude,
			Longitude: body.StartPoint.Longitude,
		},
		End: tripdomain.Destination{
			Latitude:  body.EndPoint.Latitude,
			Longitude: body.EndPoint.Longitude,
		},
		Price:     body.Price,
		Status:    tripdomain.StatusActive,
		StartedAt: now,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := h.createUseCase.Execute(r.Context(), trip); err != nil {
		h.writeError(w, r, err)
		return
	}

	w.Header().Set("Location", "/api/v1/trips/"+trip.ID.String())
	writeJSON(w, http.StatusCreated, toAPITrip(&trip))
}

// GetTrip retrieves a trip by its ID.
func (h *Handlers) GetTrip(
	w http.ResponseWriter,
	r *http.Request,
	tripID api.TripId,
) {
	trip, err := h.getUseCase.Execute(r.Context(), tripID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAPITrip(trip))
}

// FinishTrip completes a trip by its ID.
func (h *Handlers) FinishTrip(
	w http.ResponseWriter,
	r *http.Request,
	tripID api.TripId,
) {
	trip, err := h.finishUseCase.Execute(r.Context(), tripID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAPITrip(trip))
}

// CreateTripPosition handles POST /api/v1/trips/{tripId}/positions.
func (h *Handlers) CreateTripPosition(
	w http.ResponseWriter,
	r *http.Request,
	tripID api.TripId,
) {
	h.SavePosition(w, r, tripID)
}

// ListTripPositions handles GET /api/v1/trips/{tripId}/positions.
func (h *Handlers) ListTripPositions(
	w http.ResponseWriter,
	r *http.Request,
	tripID api.TripId,
) {
	h.GetPositions(w, r, tripID)
}

// SavePosition handles POST /api/v1/trips/{tripId}/positions
func (h *Handlers) SavePosition(
	w http.ResponseWriter,
	r *http.Request,
	tripID api.TripId,
) {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var body savePositionRequest
	if err := dec.Decode(&body); err != nil {
		h.logger.Warn("invalid savePosition body", "error", err)
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "Request body is not valid JSON or contains unknown fields")
		return
	}

	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		h.logger.Warn("invalid savePosition body", "error", "multiple JSON values or trailing data")
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "Request body must contain only one JSON object")
		return
	}

	if body.Coordinates == nil ||
		body.Coordinates.Latitude == nil ||
		body.Coordinates.Longitude == nil ||
		body.RecordedAt == nil {
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "coordinates.latitude, coordinates.longitude and recorded_at are required")
		return
	}

	coordinates := api.Coordinates{
		Latitude:  *body.Coordinates.Latitude,
		Longitude: *body.Coordinates.Longitude,
	}

	if err := validateCoordinates(coordinates); err != nil {
		h.logger.Warn("savePosition validation failed", "error", err)
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", err.Error())
		return
	}

	if body.RecordedAt.After(time.Now().Add(time.Minute)) {
		h.logger.Warn("savePosition validation failed", "error", "recorded_at in future")
		writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "recorded_at cannot be in the future")
		return
	}

	pos := tripdomain.Position{
		TripID:     tripID,
		Latitude:   coordinates.Latitude,
		Longitude:  coordinates.Longitude,
		RecordedAt: *body.RecordedAt,
	}

	positionID, err := h.savePositionUseCase.Execute(r.Context(), pos)
	if err != nil {
		h.writeError(w, r, err)
		return
	}

	if h.positionPool != nil {
		h.positionPool.CancelInQueue(tripID)
	}

	if h.metrics != nil {
		h.metrics.PositionSaved(r.Context())
	}

	writeJSON(w, http.StatusCreated, api.TripPosition{
		Id:          positionID,
		TripId:      tripID,
		Coordinates: coordinates,
		RecordedAt:  *body.RecordedAt,
	})
}

func (h *Handlers) writeError(
	w http.ResponseWriter,
	r *http.Request,
	err error,
) {
	switch {
	case errors.Is(err, tripdomain.ErrTripNotFound):
		writeProblem(w, r, http.StatusNotFound, "trip_not_found", "Trip not found", "Trip was not found")
	case errors.Is(err, tripdomain.ErrDriverBusy):
		writeProblem(w, r, http.StatusConflict, "driver_busy", "Driver busy", "Driver already has an active trip")
	case errors.Is(err, tripdomain.ErrTripCompleted):
		writeProblem(w, r, http.StatusConflict, "trip_completed", "Trip completed", "Operation is not allowed for a completed trip")
	default:
		h.logger.Error("internal error", "error", err)
		writeProblem(w, r, http.StatusInternalServerError, "internal_error", "Internal Server Error", "Internal server error")
	}
}

func validateTripData(d api.TripData) error {
	if d.UserId == (api.TripId{}) {
		return errors.New("user_id is required")
	}
	if d.DriverId == (api.TripId{}) {
		return errors.New("driver_id is required")
	}
	if err := validateCoordinates(d.StartPoint); err != nil {
		return errors.New("start_point: " + err.Error())
	}
	if err := validateCoordinates(d.EndPoint); err != nil {
		return errors.New("end_point: " + err.Error())
	}
	if d.Price < 0 {
		return errors.New("price must be >= 0")
	}
	return nil
}

func validateCoordinates(c api.Coordinates) error {
	if c.Latitude < -90 || c.Latitude > 90 {
		return errors.New("latitude must be between -90 and 90")
	}
	if c.Longitude < -180 || c.Longitude > 180 {
		return errors.New("longitude must be between -180 and 180")
	}
	return nil
}

func toAPITrip(t *tripdomain.Trip) api.Trip {
	return api.Trip{
		Id:       t.ID,
		UserId:   t.UserID,
		DriverId: t.DriverID,
		StartPoint: api.Coordinates{
			Latitude:  t.Start.Latitude,
			Longitude: t.Start.Longitude,
		},
		EndPoint: api.Coordinates{
			Latitude:  t.End.Latitude,
			Longitude: t.End.Longitude,
		},
		Price:          t.Price,
		Status:         api.TripStatus(t.Status),
		StartedAt:      t.StartedAt,
		FinishedAt:     t.FinishedAt,
		LastPositionAt: nil,
	}
}

func writeJSON(
	w http.ResponseWriter,
	status int,
	v any,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeProblem(
	w http.ResponseWriter,
	r *http.Request,
	status int,
	code,
	title,
	detail string,
) {
	instance := r.URL.Path
	problem := api.Problem{
		Type:     "https://tripgo.example/problems/" + strings.ReplaceAll(code, "_", "-"),
		Title:    title,
		Status:   int32(status),
		Code:     code,
		Detail:   &detail,
		Instance: &instance,
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem)
}

// GetPositions handles GET /api/v1/trips/{tripId}/positions
func (h *Handlers) GetPositions(
	w http.ResponseWriter,
	r *http.Request,
	tripID api.TripId,
) {
	positions, err := h.getUseCase.GetPositions(r.Context(), tripID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}

	resp := make([]api.TripPosition, 0, len(positions))
	for _, p := range positions {
		resp = append(resp, api.TripPosition{
			Id:     p.ID,
			TripId: p.TripID,
			Coordinates: api.Coordinates{
				Latitude:  p.Latitude,
				Longitude: p.Longitude,
			},
			RecordedAt: p.RecordedAt,
		})
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"positions": resp,
	})
}
