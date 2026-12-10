package resources

import (
	"fmt"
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
