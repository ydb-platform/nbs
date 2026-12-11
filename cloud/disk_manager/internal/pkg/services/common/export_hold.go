package common

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Runs deleted, the last step of the deletion of a snapshot or an image. If an
// export holds the resource, the deletion takes priority over it.
//
// The export usually stops on its own once it sees the deletion mark, with a
// message the client can act on, so the deletion first waits for it up to
// TaskWaitingTimeout. Only if the export is still running after that, the
// deletion cancels it and runs again later; the export releases the hold when
// its cancellation ends. Repeating the cancellation is a no-op.
func FinishDeletionCancellingExport(
	ctx context.Context,
	scheduler tasks.Scheduler,
	deleted func() error,
) error {

	err := deleted()
	var held *resources.HeldForExportError
	if !errors.As(err, &held) {
		return err
	}

	// A task that is gone has ended. If it left its hold, as ForceFinishTask
	// does, deleted keeps returning InterruptExecutionError.
	err = scheduler.WaitTaskEnded(ctx, held.TaskID)
	if err == nil || errors.Is(err, errors.NewEmptyNotFoundError()) {
		return deleted()
	}

	// Other errors include the cancellation of ctx, when the runner stops or
	// the deletion loses its generation: the export is left alone then.
	if !errors.Is(err, errors.NewInterruptExecutionError()) {
		return err
	}

	logging.Info(
		ctx,
		"Cancelling export task %v of deleted resource %v",
		held.TaskID,
		held.ResourceID,
	)

	_, err = scheduler.CancelTask(ctx, held.TaskID)
	if errors.Is(err, errors.NewEmptyNotFoundError()) {
		return deleted()
	}

	if err != nil {
		return err
	}

	return errors.NewInterruptExecutionError()
}
