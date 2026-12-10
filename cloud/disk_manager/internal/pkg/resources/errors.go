package resources

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// HoldSnapshotForExport and HoldImageForExport return it, wrapped into a
// silent non-retriable error, when the resource is not found or not ready.
type NotReadyForExportError struct {
	ResourceID string
	// "not found" or "not ready".
	Reason string
}

func (e *NotReadyForExportError) Error() string {
	return fmt.Sprintf("resource with id %v is %v", e.ResourceID, e.Reason)
}

// HoldSnapshotForExport and HoldImageForExport return it, wrapped into a
// silent non-retriable error, when another export holds the resource.
type ExportInProgressError struct {
	ResourceID string
	TaskID     string
}

func (e *ExportInProgressError) Error() string {
	return fmt.Sprintf(
		"resource with id %v is exported by task %v",
		e.ResourceID,
		e.TaskID,
	)
}

// SnapshotDeleted and ImageDeleted return it while an export holds the
// resource. It is an InterruptExecutionError, so the deletion runs again
// later; TaskID lets the deletion cancel the export instead of waiting for it.
type HeldForExportError struct {
	ResourceID string
	TaskID     string
}

func (e *HeldForExportError) Error() string {
	return fmt.Sprintf(
		"resource with id %v is held by export task %v",
		e.ResourceID,
		e.TaskID,
	)
}

func (e *HeldForExportError) Unwrap() error {
	return errors.NewInterruptExecutionError()
}
