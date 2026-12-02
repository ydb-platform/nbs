package disks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// The decorator holds an exclusive disk lock for the task lifecycle.
// Run and Cancel may be repeated, including after a successful release.
// The underlying task owns its state, cleanup, and error classification.
//
// ForceFinishTask bypasses this lifecycle and does not release the disk lock.
// Manual release requires verifying that the operation and its cleanup have
// stopped and reconciling any effects already applied to NBS.
type exclusiveDiskAccessTask struct {
	lockableDiskTask
	storage resources.Storage
}

func (t *exclusiveDiskAccessTask) IgnoreRetryLimit() bool {
	request := t.getDiskOperationRequest()
	return request.GetPreventConcurrentDiskModifications()
}

func (t *exclusiveDiskAccessTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	request := t.getDiskOperationRequest()

	// Preserve the original behavior for tasks created without locking.
	// The saved mode is independent of the worker's current config.
	if !request.GetPreventConcurrentDiskModifications() {
		return t.lockableDiskTask.Run(ctx, execCtx)
	}

	// Capture identifiers before preparation takes the execution-context mutex.
	params := resources.LockDiskParams{
		DiskID: request.GetDisk().GetDiskId(),
		TaskID: execCtx.GetTaskID(),
	}

	// Fence the reservation with the current task execution generation.
	err := execCtx.SaveStateWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			_, err := t.storage.LockDisk(ctx, tx, params)
			return err
		},
	)
	if err != nil {
		return err
	}

	diskOperationExecCtx := &diskOperationExecutionContext{
		ExecutionContext: execCtx,
		task:             t,
	}

	err = t.lockableDiskTask.Run(ctx, diskOperationExecCtx)
	if err == nil {
		// A repeated FinishWithPreparation is a no-op if the
		// underlying task already completed it successfully.
		return diskOperationExecCtx.FinishWithPreparation(ctx, nil)
	}

	if !errors.IsNonCancellable(err) {
		return err
	}

	// Record NonCancellableError and release the lock in one transaction.
	finishErr := execCtx.FinishWithNonCancellableErrorAndPreparation(
		ctx,
		err,
		t.unlockDiskPreparation(execCtx),
	)
	if finishErr != nil {
		return finishErr
	}

	return err
}

func (t *exclusiveDiskAccessTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	request := t.getDiskOperationRequest()

	// Preserve the original behavior for tasks created without locking.
	// The saved mode is independent of the worker's current config.
	if !request.GetPreventConcurrentDiskModifications() {
		return t.lockableDiskTask.Cancel(ctx, execCtx)
	}

	err := t.lockableDiskTask.Cancel(ctx, execCtx)

	// Follow the runner's policy for when cancellation has ended.
	if errors.CanRetryCancellation(err) {
		return err
	}

	finishErr := execCtx.FinishCancellationWithPreparation(
		ctx,
		t.unlockDiskPreparation(execCtx),
	)
	if finishErr != nil {
		return finishErr
	}

	return err
}

////////////////////////////////////////////////////////////////////////////////

func (t *exclusiveDiskAccessTask) unlockDiskPreparation(
	execCtx tasks.ExecutionContext,
) func(context.Context, *persistence.Transaction) error {

	// Capture identifiers before preparation takes the execution-context mutex.
	diskID := t.getDiskOperationRequest().GetDisk().GetDiskId()
	taskID := execCtx.GetTaskID()
	return func(ctx context.Context, tx *persistence.Transaction) error {
		return t.storage.UnlockDisk(ctx, tx, diskID, taskID)
	}
}

////////////////////////////////////////////////////////////////////////////////

func newExclusiveDiskAccessTask(
	task lockableDiskTask,
	storage resources.Storage,
) tasks.Task {

	return &exclusiveDiskAccessTask{
		lockableDiskTask: task,
		storage:          storage,
	}
}
