package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	tasks_common "github.com/ydb-platform/nbs/cloud/tasks/common"
)

////////////////////////////////////////////////////////////////////////////////

type SnapshotMeta struct {
	BlockSize        uint32
	ID               string
	Disk             *types.Disk
	CheckpointID     string
	CreateTaskID     string
	BaseSnapshotID   string
	BaseCheckpointID string
	// Snapshot virtual size, i.e. the minimum amount of disk space needed to restore.
	Size uint64
	// Snapshot real size, i.e. the amount of disk space occupied in storage.
	StorageSize uint64
	LockTaskID  string
	ChunkCount  uint32
	Encryption  *types.EncryptionDesc
	Ready       bool
	// Keeps the snapshot out of the incremental chain of its disk: it gets no
	// base snapshot and never becomes the base for the next snapshot of the
	// disk.
	ExcludedFromIncrementalChain bool
}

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

////////////////////////////////////////////////////////////////////////////////

type ChunkMapEntry struct {
	ChunkIndex uint32
	ChunkID    string
	StoredInS3 bool
}

////////////////////////////////////////////////////////////////////////////////

type BackupChunkQueueEntry struct {
	SnapshotID   string
	ChunkID      string
	StoredInS3   bool
	EncryptedDEK []byte
}

////////////////////////////////////////////////////////////////////////////////

// ChunkMapRangeReader optionally bounds chunk map reads to [start, end).
// The upper bound is applied by the backend before streaming any rows.
type ChunkMapRangeReader interface {
	ReadChunkMapRange(
		ctx context.Context,
		snapshotID string,
		start uint32,
		end uint32,
	) (<-chan ChunkMapEntry, <-chan error)
}

type Storage interface {
	CreateSnapshot(
		ctx context.Context,
		snapshotMeta SnapshotMeta,
	) (*SnapshotMeta, error)

	// The snapshot replaces its base snapshot as the base for the next snapshot
	// of its disk, unless it is excluded from the incremental chain.
	SnapshotCreated(
		ctx context.Context,
		snapshotID string,
		size uint64,
		storageSize uint64,
		chunkCount uint32,
		encryption *types.EncryptionDesc,
	) error

	DeletingSnapshot(
		ctx context.Context,
		snapshotID string,
		taskID string,
	) (*SnapshotMeta, error)

	GetSnapshotsToDelete(
		ctx context.Context,
		deletingBefore time.Time,
		limit int,
	) ([]*protos.DeletingSnapshotKey, error)

	DeleteSnapshotData(ctx context.Context, snapshotID string) error

	ClearDeletingSnapshots(
		ctx context.Context,
		keys []*protos.DeletingSnapshotKey,
	) error

	ShallowCopySnapshot(
		ctx context.Context,
		srcSnapshotID string,
		dstSnapshotID string,
		milestoneChunkIndex uint32,
		saveProgress func(context.Context, uint32) error,
	) error

	ShallowCopyChunk(
		ctx context.Context,
		srcEntry ChunkMapEntry,
		dstSnapshotID string,
	) error

	WriteChunk(
		ctx context.Context,
		uniqueID string,
		snapshotID string,
		chunk common.Chunk,
		useS3 bool,
	) (string, error)

	ReadChunkMap(
		ctx context.Context,
		snapshotID string,
		milestoneChunkIndex uint32,
	) (<-chan ChunkMapEntry, <-chan error)

	ReadChunk(ctx context.Context, chunk *common.Chunk) error

	ReadChunkBlob(
		ctx context.Context,
		chunkID string,
		storedInS3 bool,
	) (chunks.ChunkBlob, error)

	CheckSnapshotReady(
		ctx context.Context,
		snapshotID string,
	) (SnapshotMeta, error)

	CheckSnapshotAlive(ctx context.Context, snapshotID string) error

	// Returns number of non-zero chunks.
	GetDataChunkCount(ctx context.Context, snapshotID string) (uint64, error)

	GetDeletingSnapshotCount(ctx context.Context) (uint64, error)

	GetSnapshotCount(ctx context.Context) (count uint64, err error)

	GetTotalSnapshotSize(ctx context.Context) (size uint64, err error)

	GetTotalSnapshotStorageSize(ctx context.Context) (storageSize uint64, err error)

	DeleteDiskFromIncremental(
		ctx context.Context,
		zoneID string,
		diskID string,
	) error

	LockSnapshot(
		ctx context.Context,
		snapshotID string,
		lockTaskID string,
	) (locked bool, err error)

	UnlockSnapshot(ctx context.Context, snapshotID string, lockTaskID string) error

	// HoldSnapshotForBackup marks the snapshot as held by the backup copy
	// taskID; deletion waits until the copy releases it. Repeating it is
	// idempotent, another copy waits. Returns false if the snapshot is missing
	// or not ready.
	HoldSnapshotForBackup(
		ctx context.Context,
		snapshotID string,
		taskID string,
	) (bool, error)

	// ReleaseSnapshotForBackup clears the hold if taskID owns it.
	ReleaseSnapshotForBackup(
		ctx context.Context,
		snapshotID string,
		taskID string,
	) error

	// HoldSnapshotForExport marks the snapshot as read by the export taskID.
	// Deletion does not wait to start: it marks the snapshot as deleting, so
	// that the export stops, and then waits until the export releases the
	// snapshot. Repeating it is idempotent; another export fails with
	// SnapshotExportInProgressError.
	HoldSnapshotForExport(
		ctx context.Context,
		snapshotID string,
		taskID string,
	) error

	// ReleaseSnapshotForExport clears the hold if taskID owns it.
	ReleaseSnapshotForExport(
		ctx context.Context,
		snapshotID string,
		taskID string,
	) error

	GetSnapshotMeta(
		ctx context.Context,
		snapshotID string,
	) (*SnapshotMeta, error)

	GetIncremental(
		ctx context.Context,
		disk *types.Disk,
	) (snapshotID string, checkpointID string, err error)

	ListSnapshots(ctx context.Context) (tasks_common.StringSet, error)

	EnqueueBackupChunks(
		ctx context.Context,
		snapshotID string,
		entries []BackupChunkQueueEntry,
	) error

	// Returns up to limit queued chunks with firstShardID <= shard_id <=
	// lastShardID in key order, after the given entry; nil starts at
	// firstShardID. A copy task owns one shard range, so no other task reads
	// its chunks.
	GetQueuedChunksToBackup(
		ctx context.Context,
		firstShardID uint64,
		lastShardID uint64,
		after *BackupChunkQueueEntry,
		limit int,
	) ([]BackupChunkQueueEntry, error)

	// Returns the smallest shard_id of a queued chunk that is at least
	// fromShardID; found is false when no chunk is queued from there on.
	GetFirstQueuedChunkShardID(
		ctx context.Context,
		fromShardID uint64,
	) (shardID uint64, found bool, err error)

	// Returns a non-retriable error if a chunk of the snapshot could not be
	// copied, and InterruptExecutionError while a chunk of it is queued.
	CheckBackupChunksCompleted(ctx context.Context, snapshotID string) error

	// Moves a chunk that cannot be copied, such as missing or corrupt data,
	// out of the queue. The backup of its snapshot then fails.
	BackupChunkFailed(
		ctx context.Context,
		entry BackupChunkQueueEntry,
		message string,
	) error

	ChunksBackupCompleted(
		ctx context.Context,
		entries []BackupChunkQueueEntry,
	) error

	// Removes queued and failed chunks of the snapshot. Returns the number of
	// cleared queued entries: limit, or fewer if no entries are left.
	ClearBackupChunks(
		ctx context.Context,
		snapshotID string,
		limit int,
	) (int, error)

	// Used for monitoring only.
	GetBackupChunkQueueLength(ctx context.Context) (uint64, error)

	// Returns chunks deleted from chunk_blobs whose follower objects are still
	// to be deleted.
	GetBackupChunksToDelete(ctx context.Context, limit int) ([]string, error)

	// Removes the chunks from the delete queue once their follower objects
	// are deleted.
	BackupChunksDeleted(ctx context.Context, chunkIDs []string) error

	// Used for monitoring only.
	GetBackupChunkDeleteQueueLength(ctx context.Context) (uint64, error)
}
