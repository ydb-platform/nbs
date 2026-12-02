package disks

import (
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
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
