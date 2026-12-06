package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type snapshotStatus uint32

func (s *snapshotStatus) UnmarshalYDB(res persistence.RawValue) error {
	*s = snapshotStatus(res.Int64())
	return nil
}

// NOTE: These values are stored in DB, do not shuffle them around.
const (
	snapshotStatusCreating snapshotStatus = iota
	snapshotStatusReady    snapshotStatus = iota
	snapshotStatusDeleting snapshotStatus = iota
)

func snapshotStatusToString(status snapshotStatus) string {
	switch status {
	case snapshotStatusCreating:
		return "creating"
	case snapshotStatusReady:
		return "ready"
	case snapshotStatusDeleting:
		return "deleting"
	}

	return fmt.Sprintf("unknown_%v", status)
}

////////////////////////////////////////////////////////////////////////////////

// This is mapped into a DB row. If you change this struct, make sure to update
// the mapping code.
type snapshotState struct {
	blockSize         uint32
	id                string
	zoneID            string
	diskID            string
	checkpointID      string
	createTaskID      string
	creatingAt        time.Time
	createdAt         time.Time
	deletingAt        time.Time
	baseSnapshotID    string
	baseCheckpointID  string
	size              uint64
	storageSize       uint64
	chunkCount        uint32
	lockTaskID        string
	backupTaskID      string
	exportTaskID      string
	encryptionMode    uint32
	encryptionKeyHash []byte
	status            snapshotStatus
	// See SnapshotMeta.ExcludedFromIncrementalChain.
	excludedFromIncrementalChain bool
}

func (s *snapshotState) toSnapshotMeta() *SnapshotMeta {
	var disk *types.Disk
	if len(s.diskID) != 0 {
		disk = &types.Disk{
			ZoneId: s.zoneID,
			DiskId: s.diskID,
		}
	}

	return &SnapshotMeta{
		BlockSize:        s.blockSize,
		ID:               s.id,
		Disk:             disk,
		CheckpointID:     s.checkpointID,
		CreateTaskID:     s.createTaskID,
		BaseSnapshotID:   s.baseSnapshotID,
		BaseCheckpointID: s.baseCheckpointID,
		Size:             s.size,
		StorageSize:      s.storageSize,
		LockTaskID:       s.lockTaskID,
		ChunkCount:       s.chunkCount,
		Encryption: &types.EncryptionDesc{
			Mode: types.EncryptionMode(s.encryptionMode),
			Key: &types.EncryptionDesc_KeyHash{
				KeyHash: s.encryptionKeyHash,
			},
		},
		Ready:                        s.status == snapshotStatusReady,
		ExcludedFromIncrementalChain: s.excludedFromIncrementalChain,
	}
}

func (s *snapshotState) structValue() persistence.Value {
	return persistence.StructValue(
		persistence.StructFieldValue(
			"block_size", persistence.Uint32Value(s.blockSize),
		),
		persistence.StructFieldValue("id", persistence.UTF8Value(s.id)),
		persistence.StructFieldValue("zone_id", persistence.UTF8Value(s.zoneID)),
		persistence.StructFieldValue("disk_id", persistence.UTF8Value(s.diskID)),
		persistence.StructFieldValue("checkpoint_id", persistence.UTF8Value(s.checkpointID)),
		persistence.StructFieldValue("create_task_id", persistence.UTF8Value(s.createTaskID)),
		persistence.StructFieldValue("creating_at", persistence.TimestampValue(s.creatingAt)),
		persistence.StructFieldValue("created_at", persistence.TimestampValue(s.createdAt)),
		persistence.StructFieldValue("deleting_at", persistence.TimestampValue(s.deletingAt)),
		persistence.StructFieldValue("base_snapshot_id", persistence.UTF8Value(s.baseSnapshotID)),
		persistence.StructFieldValue("base_checkpoint_id", persistence.UTF8Value(s.baseCheckpointID)),
		persistence.StructFieldValue("size", persistence.Uint64Value(s.size)),
		persistence.StructFieldValue("storage_size", persistence.Uint64Value(s.storageSize)),
		persistence.StructFieldValue("chunk_count", persistence.Uint32Value(s.chunkCount)),
		persistence.StructFieldValue("lock_task_id", persistence.UTF8Value(s.lockTaskID)),
		persistence.StructFieldValue("backup_task_id", persistence.UTF8Value(s.backupTaskID)),
		persistence.StructFieldValue("export_task_id", persistence.UTF8Value(s.exportTaskID)),
		persistence.StructFieldValue("encryption_mode", persistence.Uint32Value(s.encryptionMode)),
		persistence.StructFieldValue("encryption_keyhash", persistence.StringValue(s.encryptionKeyHash)),
		persistence.StructFieldValue("status", persistence.Int64Value(int64(s.status))),
		persistence.StructFieldValue(
			"excluded_from_incremental_chain",
			persistence.BoolValue(s.excludedFromIncrementalChain),
		),
	)
}

func scanSnapshotState(res persistence.Result) (state snapshotState, err error) {
	err = res.ScanNamed(
		persistence.OptionalWithDefault("block_size", &state.blockSize),
		persistence.OptionalWithDefault("id", &state.id),
		persistence.OptionalWithDefault("zone_id", &state.zoneID),
		persistence.OptionalWithDefault("disk_id", &state.diskID),
		persistence.OptionalWithDefault("checkpoint_id", &state.checkpointID),
		persistence.OptionalWithDefault("create_task_id", &state.createTaskID),
		persistence.OptionalWithDefault("creating_at", &state.creatingAt),
		persistence.OptionalWithDefault("created_at", &state.createdAt),
		persistence.OptionalWithDefault("deleting_at", &state.deletingAt),
		persistence.OptionalWithDefault("base_snapshot_id", &state.baseSnapshotID),
		persistence.OptionalWithDefault("base_checkpoint_id", &state.baseCheckpointID),
		persistence.OptionalWithDefault("size", &state.size),
		persistence.OptionalWithDefault("storage_size", &state.storageSize),
		persistence.OptionalWithDefault("chunk_count", &state.chunkCount),
		persistence.OptionalWithDefault("lock_task_id", &state.lockTaskID),
		persistence.OptionalWithDefault("backup_task_id", &state.backupTaskID),
		persistence.OptionalWithDefault("export_task_id", &state.exportTaskID),
		persistence.OptionalWithDefault("encryption_mode", &state.encryptionMode),
		persistence.OptionalWithDefault("encryption_keyhash", &state.encryptionKeyHash),
		persistence.OptionalWithDefault("status", &state.status),
		persistence.OptionalWithDefault(
			"excluded_from_incremental_chain",
			&state.excludedFromIncrementalChain,
		),
	)
	if err != nil {
		return state, errors.NewNonRetriableErrorf(
			"scanSnapshotStates: failed to parse row: %w",
			err,
		)
	}

	return state, nil
}

func scanSnapshotStates(ctx context.Context, res persistence.Result) ([]snapshotState, error) {
	var states []snapshotState
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			state, err := scanSnapshotState(res)
			if err != nil {
				return nil, err
			}

			states = append(states, state)
		}
	}

	return states, nil
}

func snapshotStateStructTypeString() string {
	return `Struct<
		block_size: Uint32,
		id: Utf8,
		zone_id: Utf8,
		disk_id: Utf8,
		checkpoint_id: Utf8,
		create_task_id: Utf8,
		creating_at: Timestamp,
		created_at: Timestamp,
		deleting_at: Timestamp,
		base_snapshot_id: Utf8,
		base_checkpoint_id: Utf8,
		size: Uint64,
		storage_size: Uint64,
		chunk_count: Uint32,
		lock_task_id: Utf8,
		backup_task_id: Utf8,
		export_task_id: Utf8,
		encryption_mode: Uint32,
		encryption_keyhash: String,
		status: Int64,
		excluded_from_incremental_chain: Bool>`
}

////////////////////////////////////////////////////////////////////////////////

func backupChunkKeyStructTypeString() string {
	return "Struct<shard_id: Uint64, snapshot_id: Utf8, chunk_id: Utf8>"
}

func backupChunkKeyListValue(
	entries []BackupChunkQueueEntry,
) persistence.Value {

	values := make([]persistence.Value, 0, len(entries))
	for _, entry := range entries {
		values = append(values, persistence.StructValue(
			persistence.StructFieldValue(
				"shard_id",
				persistence.Uint64Value(makeShardID(entry.ChunkID)),
			),
			persistence.StructFieldValue(
				"snapshot_id",
				persistence.UTF8Value(entry.SnapshotID),
			),
			persistence.StructFieldValue(
				"chunk_id",
				persistence.UTF8Value(entry.ChunkID),
			),
		))
	}

	return persistence.ListValue(values...)
}

func backupChunkQueueEntryStructTypeString() string {
	return "Struct<shard_id: Uint64, snapshot_id: Utf8, chunk_id: Utf8, " +
		"stored_in_s3: Bool, encrypted_dek: String>"
}

func backupChunkQueueEntryListValue(
	entries []BackupChunkQueueEntry,
) persistence.Value {

	values := make([]persistence.Value, 0, len(entries))
	for _, entry := range entries {
		values = append(values, persistence.StructValue(
			persistence.StructFieldValue(
				"shard_id",
				persistence.Uint64Value(makeShardID(entry.ChunkID)),
			),
			persistence.StructFieldValue(
				"snapshot_id",
				persistence.UTF8Value(entry.SnapshotID),
			),
			persistence.StructFieldValue(
				"chunk_id",
				persistence.UTF8Value(entry.ChunkID),
			),
			persistence.StructFieldValue(
				"stored_in_s3",
				persistence.BoolValue(entry.StoredInS3),
			),
			persistence.StructFieldValue(
				"encrypted_dek",
				persistence.StringValue(entry.EncryptedDEK),
			),
		))
	}

	return persistence.ListValue(values...)
}
