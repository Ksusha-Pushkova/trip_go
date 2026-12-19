package trip

import (
	"time"

	"github.com/google/uuid"
)

// Position represents a recorded coordinate of a trip.
type Position struct {
	ID         int64
	TripID     uuid.UUID
	Latitude   float64
	Longitude  float64
	RecordedAt time.Time
}
