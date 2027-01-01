package dataplane

import (
	"context"
	"fmt"
	"slices"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
)

// RestoreBackupChunksToNormalS3 owns one source's inventory and copy batches.
// The task ID identifies its temporary folder independently of database recovery.
type restoreBackupChunksToNormalS3Task struct {
	store         *storage.BackupChunksCopyStorage
	backupFactory recoveryBackupFactory
	scheduler     tasks.Scheduler
	batchSize     int
	inflightLimit int
	request       *protos.RestoreBackupChunksToNormalS3Request
	state         *protos.RestoreBackupChunksToNormalS3TaskState
}

func (t *restoreBackupChunksToNormalS3Task) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *restoreBackupChunksToNormalS3Task) Load(request, state []byte) error {
	t.request = &protos.RestoreBackupChunksToNormalS3Request{}
	t.state = &protos.RestoreBackupChunksToNormalS3TaskState{}
	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	return proto.Unmarshal(state, t.state)
}

func (t *restoreBackupChunksToNormalS3Task) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *restoreBackupChunksToNormalS3Task) GetResponse() proto.Message {
	return &empty.Empty{}
}

func (t *restoreBackupChunksToNormalS3Task) scheduleBatch(
	ctx context.Context,
	copyTaskID string,
	batchID uint64,
) (string, error) {

	idempotencyKey := fmt.Sprintf("%s/copy-chunks/%d", copyTaskID, batchID)
	return t.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
		"dataplane.CopyBackupChunksToNormalS3",
		"",
		&protos.CopyBackupChunksToNormalS3Request{
			CopyTaskId:   copyTaskID,
			BatchId:      batchID,
			BackupSource: t.request.BackupSource,
		},
	)
}

func (t *restoreBackupChunksToNormalS3Task) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	// Persisted intents cover children scheduled before an interrupted state
	// save. Wait until all workers stop before removing their inventory tables.
	for _, batchID := range t.state.InflightBatchIds {
		taskID, err := t.scheduleBatch(ctx, execCtx.GetTaskID(), batchID)
		if err != nil {
			return err
		}

		if _, err := t.scheduler.CancelTask(ctx, taskID); err != nil {
			return err
		}

		if err := t.scheduler.WaitTaskEnded(ctx, taskID); err != nil {
			return err
		}
	}

	return t.store.DropTables(ctx, execCtx.GetTaskID())
}

func (t *restoreBackupChunksToNormalS3Task) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if err := validateRecoveryBackup(t.request.BackupSource); err != nil {
		return err
	}

	if t.batchSize <= 0 || t.inflightLimit <= 0 {
		return errors.NewNonRetriableErrorf("copy limits must be positive")
	}

	copyTaskID := execCtx.GetTaskID()
	if t.state.CopyCompleted {
		return t.store.DropTables(ctx, copyTaskID)
	}

	if err := t.store.CreateTables(ctx, copyTaskID); err != nil {
		return err
	}

	source, err := t.backupFactory(t.request.BackupSource)
	if err != nil {
		return err
	}

	if err := t.copyChunks(ctx, execCtx, source); err != nil {
		return err
	}

	// Save completion before cleanup so a restart cannot recreate an inventory
	// whose batches have already been copied and removed.
	t.state.CopyCompleted = true
	if err := execCtx.SaveState(ctx); err != nil {
		return err
	}

	return t.store.DropTables(ctx, copyTaskID)
}

func (t *restoreBackupChunksToNormalS3Task) copyChunks(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	source recoveryBackup,
) error {

	copyTaskID := execCtx.GetTaskID()
	children := make(map[string]uint64)
	for _, batchID := range t.state.InflightBatchIds {
		taskID, err := t.scheduleBatch(ctx, copyTaskID, batchID)
		if err != nil {
			return err
		}

		children[taskID] = batchID
	}

	for {
		batchIDs, err := t.store.GetCopyBatchIDs(
			ctx, copyTaskID, t.inflightLimit,
		)
		if err != nil {
			return err
		}

		for _, batchID := range batchIDs {
			if len(children) == t.inflightLimit {
				break
			}

			if slices.Contains(t.state.InflightBatchIds, batchID) {
				continue
			}

			// Save the intent before scheduling so cancellation and restart can
			// recover even a child whose scheduling response was lost.
			t.state.InflightBatchIds = append(t.state.InflightBatchIds, batchID)
			if err := execCtx.SaveState(ctx); err != nil {
				return err
			}

			taskID, err := t.scheduleBatch(ctx, copyTaskID, batchID)
			if err != nil {
				return err
			}

			children[taskID] = batchID
		}

		if len(children) != 0 {
			taskIDs := make([]string, 0, len(children))
			for taskID := range children {
				taskIDs = append(taskIDs, taskID)
			}

			ended, err := t.scheduler.WaitAnyTasksEnded(ctx, taskIDs)
			if err != nil {
				return err
			}

			for _, taskID := range ended {
				if err := waitRecoveryTask(ctx, t.scheduler, taskID); err != nil {
					return err
				}

				batchID := children[taskID]
				t.state.InflightBatchIds = slices.DeleteFunc(
					t.state.InflightBatchIds,
					func(id uint64) bool { return id == batchID },
				)
				delete(children, taskID)
			}

			if err := execCtx.SaveState(ctx); err != nil {
				return err
			}

			continue
		}

		inventory, err := t.store.GetCopyInventory(ctx, copyTaskID)
		if err != nil {
			return err
		}

		if inventory.Complete {
			return nil
		}

		ids, token, err := source.ListChunks(ctx, inventory.Token)
		if err != nil {
			return err
		}

		if token != "" && token == inventory.Token {
			return errors.NewNonRetriableErrorf("backup listing made no progress")
		}

		if err := t.store.SaveCopyPage(
			ctx, copyTaskID, inventory, ids, token, t.batchSize,
		); err != nil {
			return err
		}
	}
}

func waitRecoveryTask(
	ctx context.Context,
	scheduler tasks.Scheduler,
	taskID string,
) error {

	if err := scheduler.WaitTaskEnded(ctx, taskID); err != nil {
		return err
	}

	operation, err := scheduler.GetOperation(ctx, taskID)
	if err != nil {
		return err
	}

	if operation.GetError() != nil {
		return errors.NewNonRetriableErrorf(
			"recovery child %s failed: %s", taskID, operation.GetError().Message,
		)
	}

	return nil
}
