package kafka

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDecodeCreateTripCommand_RequiredFields(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr string
	}{
		{
			name: "missing start_point",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"end_point": {"latitude": 10, "longitude": 20},
				"price": 100,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "start_point is required",
		},
		{
			name: "null start_point",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": null,
				"end_point": {"latitude": 10, "longitude": 20},
				"price": 100,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "start_point is required",
		},
		{
			name: "missing end_point",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 0, "longitude": 0},
				"price": 100,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "end_point is required",
		},
		{
			name: "null end_point",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 0, "longitude": 0},
				"end_point": null,
				"price": 100,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "end_point is required",
		},
		{
			name: "required fields are checked before coordinate ranges",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 100, "longitude": 0},
				"end_point": {"latitude": 10, "longitude": 20},
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "price is required",
		},
		{
			name: "missing price",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 0, "longitude": 0},
				"end_point": {"latitude": 10, "longitude": 20},
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "price is required",
		},
		{
			name: "null price",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 0, "longitude": 0},
				"end_point": {"latitude": 10, "longitude": 20},
				"price": null,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "price is required",
		},
		{
			name: "zero price and zero coordinates are valid",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 0, "longitude": 0},
				"end_point": {"latitude": 10, "longitude": 20},
				"price": 0,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
		},
		{
			name: "negative price",
			payload: `{
				"command_id": "11111111-1111-1111-1111-111111111111",
				"user_id": "22222222-2222-2222-2222-222222222222",
				"driver_id": "33333333-3333-3333-3333-333333333333",
				"start_point": {"latitude": 0, "longitude": 0},
				"end_point": {"latitude": 10, "longitude": 20},
				"price": -1,
				"issued_at": "2026-12-19T10:00:00Z"
			}`,
			wantErr: "price must be >= 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var command createTripCommand

			err := json.Unmarshal([]byte(tt.payload), &command)
			if err != nil {
				t.Fatalf("unmarshal command: %v", err)
			}

			err = validateCreateTripCommand(command)

			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected validation error: %v", err)
				}
				return
			}

			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
			}
		})
	}
}
