package grpctransport

import (
	"errors"

	tripdomain "github.com/Ksusha-Pushkova/trip_go/internal/domain/trip"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func toGRPCError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, tripdomain.ErrTripNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, tripdomain.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, tripdomain.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
