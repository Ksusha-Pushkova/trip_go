package grpctransport

import (
	"context"
	"testing"

	tripv1 "github.com/Ksusha-Pushkova/trip_go/gen/trip/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHandlersRejectNilRequests(t *testing.T) {
	h := &Handlers{}

	tests := []struct {
		name string
		call func() error
	}{
		{
			name: "CreateTrip",
			call: func() error {
				_, err := h.CreateTrip(context.Background(), nil)
				return err
			},
		},
		{
			name: "GetTrip",
			call: func() error {
				_, err := h.GetTrip(context.Background(), nil)
				return err
			},
		},
		{
			name: "FinishTrip",
			call: func() error {
				_, err := h.FinishTrip(context.Background(), nil)
				return err
			},
		},
		{
			name: "AddPosition",
			call: func() error {
				_, err := h.AddPosition(context.Background(), nil)
				return err
			},
		},
		{
			name: "ListPositions",
			call: func() error {
				_, err := h.ListPositions(context.Background(), nil)
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()

			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf(
					"expected InvalidArgument, got %v",
					status.Code(err),
				)
			}
		})
	}
}

func TestCreateTripValidation(t *testing.T) {
	h := &Handlers{}

	tests := []struct {
		name string
		req  *tripv1.CreateTripRequest
	}{
		{
			name: "invalid user_id",
			req: &tripv1.CreateTripRequest{
				UserId:     "invalid",
				DriverId:   "550e8400-e29b-41d4-a716-446655440000",
				StartPoint: &tripv1.Coordinates{},
				EndPoint:   &tripv1.Coordinates{},
			},
		},
		{
			name: "invalid driver_id",
			req: &tripv1.CreateTripRequest{
				UserId:     "550e8400-e29b-41d4-a716-446655440000",
				DriverId:   "invalid",
				StartPoint: &tripv1.Coordinates{},
				EndPoint:   &tripv1.Coordinates{},
			},
		},
		{
			name: "negative price",
			req: &tripv1.CreateTripRequest{
				UserId:     "550e8400-e29b-41d4-a716-446655440000",
				DriverId:   "550e8400-e29b-41d4-a716-446655440001",
				Price:      -1,
				StartPoint: &tripv1.Coordinates{},
				EndPoint:   &tripv1.Coordinates{},
			},
		},
		{
			name: "invalid latitude",
			req: &tripv1.CreateTripRequest{
				UserId:     "550e8400-e29b-41d4-a716-446655440000",
				DriverId:   "550e8400-e29b-41d4-a716-446655440001",
				StartPoint: &tripv1.Coordinates{Latitude: 91},
				EndPoint:   &tripv1.Coordinates{},
			},
		},
		{
			name: "missing coordinates",
			req: &tripv1.CreateTripRequest{
				UserId:   "550e8400-e29b-41d4-a716-446655440000",
				DriverId: "550e8400-e29b-41d4-a716-446655440001",
			},
		},
		{
			name: "zero user_id",
			req: &tripv1.CreateTripRequest{
				UserId:     "00000000-0000-0000-0000-000000000000",
				DriverId:   "550e8400-e29b-41d4-a716-446655440001",
				StartPoint: &tripv1.Coordinates{},
				EndPoint:   &tripv1.Coordinates{},
			},
		},
		{
			name: "zero driver_id",
			req: &tripv1.CreateTripRequest{
				UserId:     "550e8400-e29b-41d4-a716-446655440000",
				DriverId:   "00000000-0000-0000-0000-000000000000",
				StartPoint: &tripv1.Coordinates{},
				EndPoint:   &tripv1.Coordinates{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := h.CreateTrip(context.Background(), tt.req)

			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument, got %v", status.Code(err))
			}
		})
	}
}
