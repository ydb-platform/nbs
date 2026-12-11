package snapshots

import (
	"context"
	"fmt"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type deleteBackupMetaTask struct {
	scheduler tasks.Scheduler
	storage   resources.Storage
	batchSize int
}

func (t *deleteBackupMetaTask) Save() ([]byte, error) {
	return nil, nil
}

func (t *deleteBackupMetaTask) Load(_, _ []byte) error {
	return nil
}

func (t *deleteBackupMetaTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	for {
		snapshotIDs, err := t.storage.GetSnapshotBackupDeleteQueue(
			ctx,
			t.batchSize,
		)
		if err != nil {
			return err
		}

		if len(snapshotIDs) == 0 {
			return errors.NewInterruptExecutionError()
		}

		for _, snapshotID := range snapshotIDs {
			err = t.deleteSnapshotBackup(ctx, execCtx, snapshotID)
			if err != nil {
				return err
			}
		}

		err = t.storage.SnapshotBackupDeletionsCompleted(ctx, snapshotIDs)
		if err != nil {
			return err
		}
	}
}

func (t *deleteBackupMetaTask) deleteSnapshotBackup(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	snapshotID string,
) error {

	idempotencyKey := fmt.Sprintf(
		"%v_%v_delete_backup",
		execCtx.GetTaskID(),
		snapshotID,
	)
	taskID, err := t.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
		"dataplane.DeleteBackupSnapshotData",
		"",
		&dataplane_protos.DeleteBackupSnapshotDataRequest{
			SnapshotId: snapshotID,
		},
	)
	if err != nil {
		return err
	}

	// The task deletes the meta and then the chunk map.
	_, err = t.scheduler.WaitTask(ctx, execCtx, taskID)
	return err
}

func (t *deleteBackupMetaTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *deleteBackupMetaTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *deleteBackupMetaTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
