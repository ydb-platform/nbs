package disks

import (
	"context"
	"strconv"

	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) cleanupSource(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	// The incremental mapping is keyed by the logical ID, even for L-copy.
	if t.state.CleanupTaskId == "" {
		key := execCtx.GetTaskID() + "_delete_disk_from_incremental"
		if attempt := t.state.CleanupAttempt; attempt != 0 {
			key += "_" + strconv.FormatUint(attempt, 10)
		}

		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, key),
			"dataplane.DeleteDiskFromIncremental",
			"",
			&dataplane_protos.DeleteDiskFromIncrementalRequest{
				Disk: t.logicalSource(),
			},
		)
		if err != nil {
			if transferInterrupted(ctx, err) {
				return err
			}

			return errors.NewRetriableErrorf("schedule incremental cleanup: %v", err)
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
		// Removing the incremental mapping is idempotent.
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
