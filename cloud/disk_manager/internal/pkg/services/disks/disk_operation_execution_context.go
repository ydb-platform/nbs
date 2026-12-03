package disks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type diskOperationExecutionContext struct {
	tasks.ExecutionContext
	task *exclusiveDiskAccessTask
}

// Run the underlying task's preparation (e.g. DiskRelocated for migration)
// and release the reservation in the same transaction that finishes the task.
func (c *diskOperationExecutionContext) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	unlock := c.task.unlockDiskPreparation(c.ExecutionContext)
	return c.ExecutionContext.FinishWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			if preparation != nil {
				if err := preparation(ctx, tx); err != nil {
					return err
				}
			}

			return unlock(ctx, tx)
		},
	)
}
