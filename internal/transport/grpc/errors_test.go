package grpctransport

import (
	"errors"
	"testing"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestToGRPCError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "nil error",
			err:  nil,
			want: codes.OK,
		},
		{
			name: "trip not found",
			err:  tripdomain.ErrTripNotFound,
			want: codes.NotFound,
		},
		{
			name: "trip already completed",
			err:  tripdomain.ErrTripCompleted,
			want: codes.FailedPrecondition,
		},
		{
			name: "driver busy",
			err:  tripdomain.ErrDriverBusy,
			want: codes.AlreadyExists,
		},
		{
			name: "unknown error",
			err:  errors.New("database failure"),
			want: codes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := toGRPCError(tt.err)

			if status.Code(got) != tt.want {
				t.Errorf("expected %v, got %v", tt.want, status.Code(got))
			}
		})
	}
}
