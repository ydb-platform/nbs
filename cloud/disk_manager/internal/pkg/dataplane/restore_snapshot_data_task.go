package dataplane

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
)

////////////////////////////////////////////////////////////////////////////////

type restoreSnapshotDataTask struct {
	backupFactory  recoveryBackupFactory
	backupReader   backup.ObjectReader
	storageFactory func(string) (storage.RestoreStorage, error)
	batchSize      int
	request        *protos.RestoreSnapshotDataRequest
	state          *protos.RestoreSnapshotDataTaskState
}

func (t *restoreSnapshotDataTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *restoreSnapshotDataTask) Load(request, state []byte) error {
	t.request = &protos.RestoreSnapshotDataRequest{}
	t.state = &protos.RestoreSnapshotDataTaskState{}

	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	return proto.Unmarshal(state, t.state)
}

func (t *restoreSnapshotDataTask) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *restoreSnapshotDataTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

func (t *restoreSnapshotDataTask) readBackup(
	ctx context.Context,
) (storage.SnapshotMeta, time.Time, []string, error) {

	var meta storage.SnapshotMeta

	if t.backupReader == nil {
		return meta, time.Time{}, nil, errors.NewNonRetriableErrorf(
			"restore backup is not configured",
		)
	}

	data, err := backup.ReadSnapshotMetaData(
		ctx,
		t.backupReader,
		t.request.DiskId,
		t.request.SnapshotId,
		t.request.Kind,
	)
	if err != nil {
		return meta, time.Time{}, nil, err
	}

	if uint64(len(data.ChunkIDs))*uint64(chunkSize) != data.Meta.Size {
		return meta, time.Time{}, nil, errors.NewNonRetriableErrorf(
			"invalid chunk count for %s", data.Meta.ID,
		)
	}

	m := data.Meta
	meta = storage.SnapshotMeta{
		ID:           m.ID,
		CheckpointID: m.CheckpointID,
		Size:         m.Size,
		StorageSize:  m.StorageSize,
		ChunkCount:   uint32(len(data.ChunkIDs)),
		Encryption: &types.EncryptionDesc{
			Mode: types.EncryptionMode(m.EncryptionMode),
			Key:  &types.EncryptionDesc_KeyHash{KeyHash: m.EncryptionKeyHash},
		},
	}

	if m.DiskID != "" {
		meta.Disk = &types.Disk{
			DiskId: m.DiskID,
			ZoneId: m.ZoneID,
		}
	}

	return meta, m.CreatingAt, data.ChunkIDs, nil
}

func (t *restoreSnapshotDataTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.request.RecoveryId == "" {
		return errors.NewNonRetriableErrorf("recovery ID is required")
	}

	restoreStorage, err := t.storageFactory(t.request.RecoveryId)
	if err != nil {
		return err
	}

	if t.request.SnapshotId == "" {
		return errors.NewNonRetriableErrorf("snapshot id is empty")
	}

	source, err := t.backupFactory(t.request.BackupSource)
	if err != nil {
		return err
	}
	t.backupReader = source

	var chunks []string
	readMetadata := func(
		ctx context.Context,
	) (storage.SnapshotMeta, time.Time, error) {

		meta, at, chunkIDs, err := t.readBackup(ctx)
		chunks = chunkIDs
		return meta, at, err
	}

	shouldProceedRestoring, err := restoreStorage.RestoreSnapshot(
		ctx, t.request.SnapshotId, execCtx.GetTaskID(), readMetadata,
	)
	if err != nil {
		return err
	}

	if !shouldProceedRestoring {
		return nil
	}

	if err = restoreStorage.WriteRestoreChunkMap(
		ctx,
		t.request.SnapshotId,
		execCtx.GetTaskID(),
		chunks,
		t.batchSize,
	); err != nil {
		return err
	}

	return restoreStorage.SnapshotRestored(
		ctx, t.request.SnapshotId, execCtx.GetTaskID(),
	)
}

func (t *restoreSnapshotDataTask) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	// Temporary metadata belongs to the recovery and remains available for
	// inspection even if an individual restore task fails or is cancelled.
	return nil
}
