package disks

import (
	"context"
	"strconv"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	pools_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) cleanupSource(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	link nbs.VolumeLink,
) error {

	// Pools and incremental mapping both identify the original DM disk.
	source := &types.Disk{
		ZoneId: link.LeaderCellID,
		DiskId: t.request.LogicalDiskId,
	}

	if link.LeaderCellID != link.FollowerCellID &&
		t.state.SourceBaseDiskId != "" && !t.state.SourceBaseDiskSlotReleased {

		err := t.runCleanupTask(
			ctx,
			execCtx,
			"release_source_base_disk",
			func(ctx context.Context) (string, error) {
				return t.poolService.ReleaseBaseDisk(
					ctx,
					&pools_protos.ReleaseBaseDiskRequest{OverlayDisk: source},
				)
			},
		)
		if err != nil {
			return err
		}

		// Persist the phase change before assigning an ID to the next child.
		childID := t.state.CleanupTaskId
		attempt := t.state.CleanupAttempt
		t.state.SourceBaseDiskSlotReleased = true
		t.state.CleanupTaskId = ""
		t.state.CleanupAttempt = 0
		if err := saveVolumeTransferState(ctx, execCtx); err != nil {
			t.state.SourceBaseDiskSlotReleased = false
			t.state.CleanupTaskId = childID
			t.state.CleanupAttempt = attempt
			return err
		}
	}

	return t.runCleanupTask(
		ctx,
		execCtx,
		"delete_disk_from_incremental",
		func(ctx context.Context) (string, error) {
			return t.scheduler.ScheduleTask(
				ctx,
				"dataplane.DeleteDiskFromIncremental",
				"",
				&dataplane_protos.DeleteDiskFromIncrementalRequest{Disk: source},
			)
		},
	)
}

func (t *transferVolumeViaLinkTask) runCleanupTask(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	keySuffix string,
	schedule func(context.Context) (string, error),
) error {

	if t.state.CleanupTaskId == "" {
		key := execCtx.GetTaskID() + "_" + keySuffix
		if attempt := t.state.CleanupAttempt; attempt != 0 {
			key += "_" + strconv.FormatUint(attempt, 10)
		}

		taskID, err := schedule(headers.SetIncomingIdempotencyKey(ctx, key))
		if err != nil {
			if transferInterrupted(ctx, err) {
				return err
			}

			return errors.NewRetriableErrorf("schedule %s: %v", keySuffix, err)
		}

		// WaitTask persists the child ID when it adds the dependency.
		t.state.CleanupTaskId = taskID
	}

	taskID := t.state.CleanupTaskId
	_, err := t.scheduler.WaitTask(ctx, execCtx, taskID)
	if err == nil || transferInterrupted(ctx, err) {
		return err
	}

	child, statusErr := t.scheduler.GetOperation(ctx, taskID)
	if statusErr == nil {
		if !child.GetDone() || child.GetError() == nil {
			return errors.NewRetriableErrorf(
				"wait for cleanup %q: %v",
				taskID,
				err,
			)
		}

		// Done includes cancellation in progress. Wait for the child to end.
		statusErr = t.scheduler.WaitTaskEnded(ctx, taskID)
	}

	var reason string
	if statusErr != nil {
		if transferInterrupted(ctx, statusErr) {
			return statusErr
		}

		// Ended tasks can expire before the parent records their result.
		// Both cleanups are idempotent and can run again with a fresh key.
		var missing *errors.NotFoundError
		if !errors.As(statusErr, &missing) || missing.TaskID != taskID {
			return errors.NewRetriableErrorf(
				"check cleanup %q: %v",
				taskID,
				statusErr,
			)
		}

		reason = missing.Error()
	} else {
		reason = child.GetError().GetMessage()
	}

	t.state.CleanupTaskId = ""
	t.state.CleanupAttempt++
	t.state.RecoveryRequired = true
	t.state.ErrorMessage = reason
	if saveErr := saveVolumeTransferState(ctx, execCtx); saveErr != nil {
		t.state.CleanupTaskId = taskID
		t.state.CleanupAttempt--
		return saveErr
	}

	return errors.NewRetriableErrorf("retry cleanup %q: %s", taskID, reason)
}
