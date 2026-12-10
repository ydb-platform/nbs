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
		errors.NewNonRetriableErrorf(message),
		&errors.ErrorDetails{
			Code:     codes.InvalidArgument,
			Message:  message,
			Internal: true,
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

// Retain the cause for retry decisions, but never serialize it to clients.
type publicAbortedError struct {
	err     error
	message string
}

func (e *publicAbortedError) Error() string {
	return e.message
}

func (e *publicAbortedError) Unwrap() error {
	return e.err
}

func (e *publicAbortedError) GRPCStatus() *grpc_status.Status {
	return grpc_status.New(grpc_codes.Aborted, e.message)
}

// Shows the client message with code Aborted instead of err, which keeps
// deciding whether the task retries and whether the error is silent.
func NewPublicAbortedError(err error, message string) error {
	return errors.NewDetailedErrorFull(
		&publicAbortedError{err: err, message: message},
		&errors.ErrorDetails{
			Code:     codes.Aborted,
			Message:  message,
			Internal: false,
		},
		errors.IsSilent(err),
	)
}
