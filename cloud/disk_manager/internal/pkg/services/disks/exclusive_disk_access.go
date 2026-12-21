package disks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type diskOperationRequest interface {
	GetDisk() *types.Disk
	GetPreventConcurrentDiskModifications() bool
}

type lockableDiskTask interface {
	tasks.Task

	// Read the current request, including after Load replaces its pointer.
	getDiskOperationRequest() diskOperationRequest
}

////////////////////////////////////////////////////////////////////////////////

// The task holds an exclusive disk lock for its lifecycle.
type exclusiveDiskAccess struct {
	task    lockableDiskTask
	storage resources.Storage
}

// The saved mode is independent of the worker's current config.
func (a *exclusiveDiskAccess) IsExclusive() bool {
	request := a.task.getDiskOperationRequest()
	return request.GetPreventConcurrentDiskModifications()
}

func (a *exclusiveDiskAccess) IgnoreRetryLimit() bool {
	return a.IsExclusive()
}

func (a *exclusiveDiskAccess) Lock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	request := a.task.getDiskOperationRequest()
	_, err := a.storage.LockDisk(
		ctx,
		tx,
		resources.LockDiskParams{
			DiskID: request.GetDisk().GetDiskId(),
			TaskID: taskID,
		},
	)
	return err
}

func (a *exclusiveDiskAccess) Unlock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	request := a.task.getDiskOperationRequest()
	return a.storage.UnlockDisk(
		ctx,
		tx,
		request.GetDisk().GetDiskId(),
		taskID,
	)
}

////////////////////////////////////////////////////////////////////////////////

func newExclusiveDiskAccess(
	task lockableDiskTask,
	storage resources.Storage,
) tasks.ExclusiveAccess {

	return &exclusiveDiskAccess{
		task:    task,
		storage: storage,
	}
}

func newExclusiveDiskAccessTask(
	task lockableDiskTask,
	storage resources.Storage,
) tasks.Task {

	return tasks.NewExclusiveAccessTask(
		task,
		newExclusiveDiskAccess(task, storage),
	)
}
