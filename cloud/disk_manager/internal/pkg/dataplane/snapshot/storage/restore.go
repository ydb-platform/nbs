package storage

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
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

////////////////////////////////////////////////////////////////////////////////

// The caller stops snapshot writers, deletion and GC until finalization ends.
type SnapshotsRestoreStorage interface {
	ListSnapshots(context.Context) (SnapshotIDs, error)
	FinalizeRestoreChunkBlobs(
		context.Context,
		int,
		func(context.Context, string) (chunks.ChunkBlob, error),
	) error
}
