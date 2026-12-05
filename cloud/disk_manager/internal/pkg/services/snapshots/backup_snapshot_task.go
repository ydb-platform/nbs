package snapshots

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type backupSnapshotTask struct {
	scheduler tasks.Scheduler
	storage   resources.Storage
	backupS3  *backup.S3
	request   *protos.BackupSnapshotRequest
	state     *protos.BackupSnapshotTaskState
	// The meta of a snapshot that has no disk lies under this prefix instead
	// of a disk. Empty: such snapshots are not backed up.
	snapshotsWithoutDiskKeyPrefix string
}

func (t *backupSnapshotTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *backupSnapshotTask) Load(request, state []byte) error {
	t.request = &protos.BackupSnapshotRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.BackupSnapshotTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *backupSnapshotTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	snapshotID := t.request.SnapshotId

	meta, err := t.storage.GetSnapshotMeta(ctx, snapshotID)
	if err != nil {
		return err
	}

	// Nothing to copy: the snapshot is gone or already backed up.
	if meta == nil || !meta.Ready || meta.BackupCompleted {
		return t.removeFromQueue(ctx)
	}

	var diskID string
	if meta.Disk != nil {
		diskID = meta.Disk.DiskId
	}

	// The meta lies under the disk of the snapshot. A snapshot is not
	// expected to have no disk, but some old ones have no disk ID in their
	// records: such a snapshot keeps the meta under the configured prefix.
	metaDir := diskID
	if len(diskID) == 0 {
		if len(t.snapshotsWithoutDiskKeyPrefix) == 0 {
			return errors.NewNonRetriableErrorf(
				"snapshot %v has no disk: set SnapshotsWithoutDiskKeyPrefix "+
					"to back it up",
				snapshotID,
			)
		}

		metaDir = t.snapshotsWithoutDiskKeyPrefix
	}

	snapshotMeta, err := backup.NewSnapshotMeta(*meta)
	if err != nil {
		return err
	}

	data, err := json.Marshal(snapshotMeta)
	if err != nil {
		return errors.NewNonRetriableError(err)
	}

	generated := len(t.state.EncryptedDek) == 0
	t.state.EncryptedDek, err = t.backupS3.EnsureEncryptedDEK(
		t.state.EncryptedDek,
	)
	if err != nil {
		return err
	}

	if generated && len(t.state.EncryptedDek) != 0 {
		err = execCtx.SaveState(ctx)
		if err != nil {
			return err
		}
	}

	idempotencyKey := fmt.Sprintf(
		"%v_%v_backup",
		execCtx.GetTaskID(),
		snapshotID,
	)

	taskID, err := t.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
		"dataplane.BackupSnapshotData",
		"",
		&dataplane_protos.BackupSnapshotDataRequest{
			SnapshotId:   snapshotID,
			EncryptedDek: t.state.EncryptedDek,
			// The copy writes the meta while it holds the snapshot.
			MetaKey: backup.SnapshotMetaKey(metaDir, snapshotID),
			Meta:    data,
		},
	)
	if err != nil {
		return err
	}

	t.state.DataplaneTaskID = taskID

	err = execCtx.SaveState(ctx)
	if err != nil {
		return err
	}

	_, err = t.scheduler.WaitTask(ctx, execCtx, taskID)
	if err != nil {
		return err
	}

	// The copy ends with the meta. A copy that ended without it, such as a
	// copy of an older build, left the backup incomplete: it is not marked.
	err = backup.CheckSnapshotMeta(
		ctx,
		t.backupS3,
		metaDir,
		snapshotID,
	)
	if err != nil {
		return err
	}

	// Marks only a ready snapshot: if deletion won before the copy took its
	// hold, the snapshot is already deleting and the copy copied nothing.
	err = t.storage.SnapshotBackupCompleted(ctx, snapshotID)
	if err != nil {
		return err
	}

	return t.removeFromQueue(ctx)
}

func (t *backupSnapshotTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	// TODO(https://github.com/ydb-platform/nbs/issues/7237):
	// roll back the objects already written to the follower bucket.
	// The copy clears its chunks and releases the snapshot in its own Cancel.
	if len(t.state.DataplaneTaskID) != 0 {
		_, err := t.scheduler.CancelTask(ctx, t.state.DataplaneTaskID)
		if err != nil {
			return err
		}
	}

	return t.removeFromQueue(ctx)
}

func (t *backupSnapshotTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *backupSnapshotTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

////////////////////////////////////////////////////////////////////////////////

func (t *backupSnapshotTask) removeFromQueue(ctx context.Context) error {
	return t.storage.RemoveSnapshotFromBackupQueue(
		ctx,
		t.request.SnapshotId,
		t.request.BackupId,
	)
}
