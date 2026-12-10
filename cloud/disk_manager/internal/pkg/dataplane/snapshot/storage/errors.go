package storage

import (
	"fmt"
)

////////////////////////////////////////////////////////////////////////////////

// CheckSnapshotReady and HoldSnapshotForExport return it, wrapped into a
// silent non-retriable error, when the snapshot is not found or not ready.
// Other failures, such as a row that cannot be parsed, are not reported with
// it.
type SnapshotNotReadyError struct {
	SnapshotID string
	// For example "not found" or "not ready".
	Reason string
}

func (e *SnapshotNotReadyError) Error() string {
	return fmt.Sprintf("snapshot with id %v is %v", e.SnapshotID, e.Reason)
}

// HoldSnapshotForExport returns it, wrapped into a silent non-retriable error,
// when another export holds the snapshot.
type SnapshotExportInProgressError struct {
	SnapshotID string
	TaskID     string
}

func (e *SnapshotExportInProgressError) Error() string {
	return fmt.Sprintf(
		"snapshot with id %v is exported by task %v",
		e.SnapshotID,
		e.TaskID,
	)
}
