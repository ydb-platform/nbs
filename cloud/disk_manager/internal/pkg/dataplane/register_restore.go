package dataplane

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

////////////////////////////////////////////////////////////////////////////////

func RegisterSnapshotRecovery(
	registry *tasks.Registry,
	syncStorage *storage.BackupSyncStorage,
	backupFactory recoveryBackupFactory,
	batchSize int,
	scheduler tasks.Scheduler,
	inflightLimit int,
) error {

	if batchSize <= 0 {
		return fmt.Errorf("restore batch size must be positive")
	}

	if inflightLimit <= 0 {
		return fmt.Errorf("restore inflight limit must be positive")
	}

	err := registry.RegisterForExecution(
		"dataplane.RestoreSnapshotsDataplaneData",
		func() tasks.Task {
			return &restoreSnapshotsDataplaneDataTask{
				backupFactory: backupFactory,
				storageFactory: func(recoveryID string) (
					storage.SnapshotsRestoreStorage, error,
				) {

					st, err := syncStorage.TemporaryStorage(recoveryID)
					if err != nil {
						return nil, err
					}

					return st.(storage.SnapshotsRestoreStorage), nil
				},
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
				backupFactory: backupFactory,
				storageFactory: func(recoveryID string) (
					storage.RestoreStorage, error,
				) {

					st, err := syncStorage.TemporaryStorage(recoveryID)
					if err != nil {
						return nil, err
					}

					return st.(storage.RestoreStorage), nil
				},
				batchSize: batchSize,
			}
		},
	)
}
