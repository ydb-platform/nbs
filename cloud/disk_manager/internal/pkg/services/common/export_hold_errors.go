package common

import (
	"fmt"

	internal_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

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

	return internal_common.NewPublicAbortedError(err, message)
}
