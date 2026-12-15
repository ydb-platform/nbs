package common

import (
	"fmt"

	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

func NewNonRetriableAbortedError(format string, args ...interface{}) error {
	message := fmt.Sprintf(format, args...)
	return errors.NewDetailedError(
		errors.NewNonRetriableErrorf("%s", message),
		&errors.ErrorDetails{
			Code:     codes.Aborted,
			Message:  message,
			Internal: true,
		},
	)
}

func NewInvalidArgumentError(format string, args ...interface{}) error {
	message := fmt.Sprintf(format, args...)

	return errors.NewDetailedError(
		&statusError{
			err:    errors.NewNonRetriableErrorf("%s", message),
			status: grpc_status.New(grpc_codes.InvalidArgument, message),
		},
		&errors.ErrorDetails{
			Code:     codes.InvalidArgument,
			Message:  message,
			Internal: true,
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

// DetailedError reports the gRPC status of the error it wraps, and an error
// without a status reaches the client as Unknown. statusError gives err the
// status; err keeps deciding whether the error is retried.
type statusError struct {
	err    error
	status *grpc_status.Status
}

func (e *statusError) Error() string {
	return e.err.Error()
}

func (e *statusError) Unwrap() error {
	return e.err
}

func (e *statusError) GRPCStatus() *grpc_status.Status {
	return e.status
}
