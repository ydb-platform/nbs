package disks

import (
	"context"
	"strconv"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) recoveryError(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	operation string,
	err error,
) error {

	if transferInterrupted(ctx, err) {
		return err
	}

	if !errors.CanRetry(err) {
		t.state.RecoveryRequired = true
		// Keep the original failure for the final error after rollback.
		if !t.state.FailurePending {
			t.state.ErrorMessage = errors.ErrorForTracing(err)
		}

		if saveErr := saveVolumeTransferState(ctx, execCtx); saveErr != nil {
			return saveErr
		}
	}

	return errors.NewRetriableErrorf("%s failed: %v", operation, err)
}

func (t *transferVolumeViaLinkTask) cleanupAndFail(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if ctx.Err() != nil {
		return ctx.Err()
	}

	failure := errors.NewNonCancellableErrorf(
		"transfer failed before link creation: %s",
		t.state.ErrorMessage,
	)
	if t.state.LockReleased {
		return failure
	}

	// Roll back only before the persisted create-link intent. A failed
	// link RPC may already have promoted this target and removed the source.
	if t.state.LinkCreationStarted || t.state.LinkCreated {
		return t.recoveryError(ctx, execCtx, "unsafe target cleanup", failure)
	}

	if !t.state.CleanupDone && t.state.SrcDisk != nil && t.state.DstDisk != nil {
		if err := t.deleteTarget(ctx, execCtx); err != nil {
			return t.recoveryError(ctx, execCtx, "target cleanup", err)
		}
	}

	t.state.CleanupDone = true
	t.state.TargetCreated = false
	taskID := execCtx.GetTaskID()
	unlock := func(ctx context.Context, tx *persistence.Transaction) error {
		return t.storage.UnlockDisk(ctx, tx, t.request.LogicalDiskId, taskID)
	}

	// Commit the terminal error and release ownership in the same transaction.
	wasRecovering := t.state.RecoveryRequired
	t.state.DiskLocked, t.state.LockReleased = false, true
	t.state.RecoveryRequired = false
	err := execCtx.FinishWithNonCancellableErrorAndPreparation(ctx, failure, unlock)
	if err != nil {
		t.state.DiskLocked, t.state.LockReleased = true, false
		t.state.RecoveryRequired = wasRecovering
		if transferInterrupted(ctx, err) {
			return err
		}

		return errors.NewRetriableErrorf("release disk lock: %v", err)
	}

	return failure
}

func (t *transferVolumeViaLinkTask) finish(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	link := t.volumeLink()
	if !t.state.TargetFinalized {
		if err := t.finalizeTarget(ctx, execCtx, link); err != nil {
			return t.recoveryError(ctx, execCtx, "target finalization", err)
		}

		t.state.TargetFinalized = true
		if err := saveVolumeTransferState(ctx, execCtx); err != nil {
			return err
		}
	}

	if err := t.cleanupIncremental(ctx, execCtx, link); err != nil {
		return err
	}

	taskID := execCtx.GetTaskID()
	finish := func(ctx context.Context, tx *persistence.Transaction) error {
		return t.storage.FinishDiskTransfer(
			ctx,
			tx,
			resources.FinishDiskTransferParams{
				DiskID:       t.request.LogicalDiskId,
				SourceCellID: link.LeaderCellID,
				TargetCellID: link.FollowerCellID,
				CreateTaskID: t.request.ExpectedSourceCreateTaskId,
				TaskID:       taskID,
			},
		)
	}

	wasRecovering, message := t.state.RecoveryRequired, t.state.ErrorMessage
	t.state.DiskLocked, t.state.LockReleased = false, true
	t.state.RecoveryRequired = false
	t.state.ErrorMessage = ""
	if err := execCtx.FinishWithPreparation(ctx, finish); err != nil {
		t.state.DiskLocked, t.state.LockReleased = true, false
		t.state.RecoveryRequired, t.state.ErrorMessage = wasRecovering, message
		return t.recoveryError(ctx, execCtx, "catalog finalization", err)
	}

	return nil
}

func (t *transferVolumeViaLinkTask) cleanupIncremental(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	link nbs.VolumeLink,
) error {

	if t.state.IncrementalCleanupTaskId == "" {
		key := execCtx.GetTaskID() + "_delete_disk_from_incremental"
		if attempt := t.state.IncrementalCleanupAttempt; attempt != 0 {
			key += "_" + strconv.FormatUint(attempt, 10)
		}

		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, key),
			"dataplane.DeleteDiskFromIncremental",
			"",
			&dataplane_protos.DeleteDiskFromIncrementalRequest{
				Disk: &types.Disk{
					ZoneId: link.LeaderCellID,
					DiskId: t.request.LogicalDiskId,
				},
			},
		)
		if err != nil {
			if transferInterrupted(ctx, err) {
				return err
			}

			return errors.NewRetriableErrorf("schedule incremental cleanup: %v", err)
		}

		t.state.IncrementalCleanupTaskId = taskID
		if err := saveVolumeTransferState(ctx, execCtx); err != nil {
			return err
		}
	}

	taskID := t.state.IncrementalCleanupTaskId
	_, err := t.scheduler.WaitTask(ctx, execCtx, taskID)
	if err == nil || transferInterrupted(ctx, err) {
		return err
	}

	child, statusErr := t.scheduler.GetOperation(ctx, taskID)
	if statusErr != nil {
		if transferInterrupted(ctx, statusErr) {
			return statusErr
		}

		return errors.NewRetriableErrorf("look up incremental cleanup: %v", statusErr)
	}

	if child.GetDone() && child.GetError() != nil {
		// Done includes cancellation in progress. Do not start a second
		// cleanup until the previous attempt has actually ended.
		if endErr := t.scheduler.WaitTaskEnded(ctx, taskID); endErr != nil {
			if transferInterrupted(ctx, endErr) {
				return endErr
			}

			return errors.NewRetriableErrorf("wait for cleanup to end: %v", endErr)
		}

		t.state.IncrementalCleanupTaskId = ""
		t.state.IncrementalCleanupAttempt++
		t.state.RecoveryRequired = true
		t.state.ErrorMessage = child.GetError().GetMessage()
		if saveErr := saveVolumeTransferState(ctx, execCtx); saveErr != nil {
			return saveErr
		}
	}

	return errors.NewRetriableErrorf("wait for incremental cleanup: %v", err)
}
