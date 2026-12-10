package common

import (
	"fmt"

	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Retain the cause for retry decisions, but never serialize it to clients.
type exportHoldPublicError struct {
	err     error
	message string
}

func (e *exportHoldPublicError) Error() string {
	return e.message
}

func (e *exportHoldPublicError) Unwrap() error {
	return e.err
}

func (e *exportHoldPublicError) GRPCStatus() *grpc_status.Status {
	return grpc_status.New(grpc_codes.Aborted, e.message)
}

// Gives the errors of HoldSnapshotForExport and HoldImageForExport a message
// the client can act on. Other errors are returned as is.
func NewPublicExportHoldError(err error, resourceKind string) error {
	var notReady *resources.NotReadyForExportError
	var inProgress *resources.ExportInProgressError
	var message string
	switch {
	case errors.As(err, &notReady):
		message = fmt.Sprintf(
			"The %v is being deleted or does not exist.",
			resourceKind,
		)
	case errors.As(err, &inProgress):
		message = fmt.Sprintf(
			"Export of the %v is already in progress.",
			resourceKind,
		)
	default:
		return err
	}

	return errors.NewDetailedErrorFull(
		&exportHoldPublicError{err: err, message: message},
		&errors.ErrorDetails{
			Code:     codes.Aborted,
			Message:  message,
			Internal: false,
		},
		errors.IsSilent(err),
	)
}
