package disks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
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
		if t.state.Step != protos.TransferStep_DeleteTarget {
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

	switch t.state.Step {
	case protos.TransferStep_Failed:
		return failure
	case protos.TransferStep_DeleteTarget:
		// A rejected overlay reservation cannot have created a follower.
		canHaveTarget := t.state.SourceBaseDiskId == "" ||
			t.state.TargetBaseDiskId != ""
		if canHaveTarget && t.state.SrcDisk != nil && t.state.DstDisk != nil {
			if err := t.deleteTarget(ctx, execCtx); err != nil {
				return t.recoveryError(ctx, execCtx, "target cleanup", err)
			}
		}

		t.state.Step = protos.TransferStep_ReleaseDisk
	case protos.TransferStep_ReleaseDisk:
		// Retry only the terminal transaction.
	default:
		return t.recoveryError(ctx, execCtx, "unsafe target cleanup", failure)
	}

	taskID := execCtx.GetTaskID()
	unlock := func(ctx context.Context, tx *persistence.Transaction) error {
		if err := t.finishOverlay(ctx, tx, false /* commit */); err != nil {
			return err
		}

		return t.storage.UnlockDisk(ctx, tx, t.request.LogicalDiskId, taskID)
	}

	// Commit the terminal error and release ownership in the same transaction.
	wasRecovering := t.state.RecoveryRequired
	t.state.Step = protos.TransferStep_Failed
	t.state.RecoveryRequired = false
	err := execCtx.FinishWithNonCancellableErrorAndPreparation(
		ctx,
		failure,
		unlock,
	)
	if err != nil {
		t.state.Step = protos.TransferStep_ReleaseDisk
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

	if t.state.Status != string(nbs.VolumeLinkStatusCompleted) {
		return errors.NewNonRetriableErrorf(
			"cannot finalize disk %q with link status %q",
			t.request.LogicalDiskId,
			t.state.Status,
		)
	}

	link := t.volumeLink()
	switch t.state.Step {
	case protos.TransferStep_WaitForLink, protos.TransferStep_RemoveTag:
		if err := t.finalizeTarget(ctx, execCtx, link); err != nil {
			return t.recoveryError(ctx, execCtx, "target finalization", err)
		}

		t.state.Step = protos.TransferStep_CleanSource
		if err := saveVolumeTransferState(ctx, execCtx); err != nil {
			return err
		}

		fallthrough
	case protos.TransferStep_CleanSource:
		if err := t.cleanupSource(ctx, execCtx); err != nil {
			return err
		}

		// Metadata retries can outlive the completed child's scheduler record.
		t.state.Step = protos.TransferStep_CommitTransfer
		if err := saveVolumeTransferState(ctx, execCtx); err != nil {
			return err
		}
	case protos.TransferStep_CommitTransfer:
		// Retry only the terminal transaction.
	default:
		return errors.NewNonRetriableErrorf(
			"cannot commit transfer at step %v",
			t.state.Step,
		)
	}

	taskID := execCtx.GetTaskID()
	finish := func(ctx context.Context, tx *persistence.Transaction) error {
		if err := t.finishOverlay(ctx, tx, true /* commit */); err != nil {
			return err
		}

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
	t.state.Step = protos.TransferStep_Done
	t.state.RecoveryRequired = false
	t.state.ErrorMessage = ""
	if err := execCtx.FinishWithPreparation(ctx, finish); err != nil {
		t.state.Step = protos.TransferStep_CommitTransfer
		t.state.RecoveryRequired, t.state.ErrorMessage = wasRecovering, message
		return t.recoveryError(ctx, execCtx, "update disk metadata", err)
	}

	return nil
}
