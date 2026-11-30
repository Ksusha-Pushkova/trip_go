package config

import "testing"

func TestLoadValidatesPositionPoolSettings(t *testing.T) {
	tests := []struct {
		name      string
		workers   string
		queueSize string
		wantError bool
	}{
		{
			name:      "valid settings",
			workers:   "4",
			queueSize: "100",
		},
		{
			name:      "zero workers",
			workers:   "0",
			queueSize: "100",
			wantError: true,
		},
		{
			name:      "negative workers",
			workers:   "-1",
			queueSize: "100",
			wantError: true,
		},
		{
			name:      "zero queue size",
			workers:   "4",
			queueSize: "0",
			wantError: true,
		},
		{
			name:      "negative queue size",
			workers:   "4",
			queueSize: "-1",
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://test:test@localhost:5432/test")
			t.Setenv("POSITION_WORKERS", tt.workers)
			t.Setenv("POSITION_QUEUE_SIZE", tt.queueSize)

			_, err := Load()

			if tt.wantError && err == nil {
				t.Fatal("expected an error, got nil")
			}

			if !tt.wantError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
