package dataplane

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

func RegisterBackupSync(
	registry *tasks.Registry,
	store *storage.BackupSyncStorage,
	backupFactory recoveryBackupFactory,
	scheduler tasks.Scheduler,
	batchSize int,
) error {

	if batchSize <= 0 {
		return fmt.Errorf("backup sync batch size must be positive")
	}

	return registry.RegisterForExecution(
		"dataplane.SyncBackupS3",
		func() tasks.Task {
			return &syncBackupS3Task{
				store: store, backupFactory: backupFactory, scheduler: scheduler,
				batchSize: batchSize,
			}
		},
	)
}
