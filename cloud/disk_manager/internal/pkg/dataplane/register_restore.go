package dataplane

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

////////////////////////////////////////////////////////////////////////////////

func RegisterSnapshotRecovery(
	registry *tasks.Registry,
	snapshotStorage storage.Storage,
	backupStore *backup.S3,
	batchSize int,
	scheduler tasks.Scheduler,
	inflightLimit int,
) error {

	restoreStorage, ok := snapshotStorage.(storage.RestoreStorage)

	if !ok {
		return fmt.Errorf("snapshot storage does not support recovery")
	}

	if batchSize <= 0 {
		return fmt.Errorf("restore batch size must be positive")
	}

	masterStorage, ok := snapshotStorage.(storage.SnapshotsRestoreStorage)
	if !ok {
		return fmt.Errorf(
			"snapshot storage must implement storage.SnapshotsRestoreStorage",
		)
	}

	if inflightLimit <= 0 {
		return fmt.Errorf("restore inflight limit must be positive")
	}

	err := registry.RegisterForExecution(
		"dataplane.RestoreSnapshotsDataplaneData",
		func() tasks.Task {
			return &restoreSnapshotsDataplaneDataTask{
				backup:        backupStore,
				storage:       masterStorage,
				scheduler:     scheduler,
				batchSize:     batchSize,
				inflightLimit: inflightLimit,
			}
		},
	)
	if err != nil {
		return err
	}

	return registry.RegisterForExecution(
		"dataplane.RestoreSnapshotDataTask",
		func() tasks.Task {
			return &restoreSnapshotDataTask{
				backupReader: backupStore,
				storage:      restoreStorage,
				batchSize:    batchSize,
			}
		},
	)
}
