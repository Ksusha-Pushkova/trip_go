package kafka

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"github.com/google/uuid"
)

type createTripCommand struct {
	CommandID uuid.UUID `json:"command_id"`
	UserID    uuid.UUID `json:"user_id"`
	DriverID  uuid.UUID `json:"driver_id"`

	StartPoint *commandCoordinates `json:"start_point"`
	EndPoint   *commandCoordinates `json:"end_point"`

	Price    *int64    `json:"price"`
	IssuedAt time.Time `json:"issued_at"`
}

type commandCoordinates struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

func decodeCreateTripCommand(data []byte) (createTripCommand, error) {
	var command createTripCommand

	decoder := json.NewDecoder(bytes.NewReader(data))

	if err := decoder.Decode(&command); err != nil {
		return command, fmt.Errorf("decode command: %w", err)
	}

	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return command, errors.New("multiple JSON values")
		}
		return command, fmt.Errorf("decode trailing data: %w", err)
	}

	if err := validateCreateTripCommand(command); err != nil {
		return command, err
	}

	return command, nil
}

func validateCreateTripCommand(command createTripCommand) error {
	if command.CommandID == uuid.Nil {
		return errors.New("command_id is required")
	}
	if command.UserID == uuid.Nil {
		return errors.New("user_id is required")
	}
	if command.DriverID == uuid.Nil {
		return errors.New("driver_id is required")
	}
	if command.StartPoint == nil {
		return errors.New("start_point is required")
	}
	if command.EndPoint == nil {
		return errors.New("end_point is required")
	}
	if command.Price == nil {
		return errors.New("price is required")
	}
	if command.IssuedAt.IsZero() {
		return errors.New("issued_at is required")
	}

	
	if err := validateCommandCoordinates(*command.StartPoint); err != nil {
		return fmt.Errorf("start_point: %w", err)
	}
	if err := validateCommandCoordinates(*command.EndPoint); err != nil {
		return fmt.Errorf("end_point: %w", err)
	}
	if *command.Price < 0 {
		return errors.New("price must be >= 0")
	}

	return nil
}

func validateCommandCoordinates(c commandCoordinates) error {
	if c.Latitude < -90 || c.Latitude > 90 {
		return errors.New("latitude must be between -90 and 90")
	}
	if c.Longitude < -180 || c.Longitude > 180 {
		return errors.New("longitude must be between -180 and 180")
	}

	return nil
}

func (command createTripCommand) toTrip() tripdomain.Trip {
	now := time.Now().UTC()

	return tripdomain.Trip{
		ID:       uuid.New(),
		UserID:   command.UserID,
		DriverID: command.DriverID,
		Start: tripdomain.Destination{
			Latitude:  command.StartPoint.Latitude,
			Longitude: command.StartPoint.Longitude,
		},
		End: tripdomain.Destination{
			Latitude:  command.EndPoint.Latitude,
			Longitude: command.EndPoint.Longitude,
		},
		Price:     *command.Price,
		Status:    tripdomain.StatusActive,
		StartedAt: now,
		CreatedAt: now,
		UpdatedAt: now,
	}
}
