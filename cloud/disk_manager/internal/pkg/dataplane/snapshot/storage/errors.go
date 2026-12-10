package storage

import (
	"fmt"
)

////////////////////////////////////////////////////////////////////////////////

// CheckSnapshotReady returns it, wrapped into a silent non-retriable error,
// when the snapshot is not found or not ready. Other failures, such as a row
// that cannot be parsed, are not reported with it.
type SnapshotNotReadyError struct {
	SnapshotID string
	// For example "not found" or "not ready".
	Reason string
}

func (e *SnapshotNotReadyError) Error() string {
	return fmt.Sprintf("snapshot with id %v is %v", e.SnapshotID, e.Reason)
}
