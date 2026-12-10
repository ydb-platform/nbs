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
// export holds the resource, the deletion takes priority: the export is
// cancelled, and the step runs again once the export has ended, which releases
// the hold. The export may still be ending after TaskWaitingTimeout: then the
// step returns InterruptExecutionError, and the deletion runs again later.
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

	logging.Info(
		ctx,
		"Cancelling export task %v of deleted resource %v",
		held.TaskID,
		held.ResourceID,
	)

	_, err = scheduler.CancelTask(ctx, held.TaskID)
	if err == nil {
		err = scheduler.WaitTaskEnded(ctx, held.TaskID)
	}
	// A task that is gone has ended. If it left its hold, as ForceFinishTask
	// does, the step keeps returning InterruptExecutionError.
	if err != nil && !errors.Is(err, errors.NewEmptyNotFoundError()) {
		return err
	}

	return deleted()
}
