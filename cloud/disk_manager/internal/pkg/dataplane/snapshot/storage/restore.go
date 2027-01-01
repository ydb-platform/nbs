package storage

import (
	"context"
	"time"
)

////////////////////////////////////////////////////////////////////////////////

// RestoreStorage imports snapshot metadata without copying chunk payloads or
// restoring incremental chains. The caller prevents concurrent operations on
// this snapshot until restore or cancellation completes. Payloads use normal
// snapshot S3 configuration; their availability is handled externally.
type RestoreStorage interface {
	// RestoreSnapshot loads metadata only when restoration must proceed.
	// Ready snapshots return false without calling readMetadata.
	RestoreSnapshot(
		ctx context.Context,
		snapshotID string,
		taskID string,
		readMetadata func(context.Context) (SnapshotMeta, time.Time, error),
	) (shouldProceedRestoring bool, err error)

	WriteRestoreChunkMap(
		ctx context.Context,
		snapshotID string,
		taskID string,
		chunkIDs []string,
		batchSize int,
	) error

	SnapshotRestored(ctx context.Context, snapshotID string, taskID string) error

	// CancelRestore leaves metadata owned by other tasks untouched.
	CancelRestore(
		ctx context.Context,
		snapshotID string,
		taskID string,
		batchSize int,
	) error
}
