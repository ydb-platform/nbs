package dataplane

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

func RegisterBackupChunksCopy(
	registry *tasks.Registry,
	store *storage.BackupChunksCopyStorage,
	backupFactory recoveryBackupFactory,
	scheduler tasks.Scheduler,
	batchSize int,
	inflightLimit int,
	ioDepth int,
	registryMetrics metrics.Registry,
) error {

	if batchSize <= 0 || inflightLimit <= 0 || ioDepth <= 0 {
		return fmt.Errorf("backup sync limits must be positive")
	}

	if err := registry.RegisterForExecution(
		"dataplane.RestoreBackupChunksToNormalS3",
		func() tasks.Task {
			return &restoreBackupChunksToNormalS3Task{
				store:         store,
				backupFactory: backupFactory,
				scheduler:     scheduler,
				batchSize:     batchSize,
				inflightLimit: inflightLimit,
			}
		},
	); err != nil {
		return err
	}

	return registry.RegisterForExecution(
		"dataplane.CopyBackupChunksToNormalS3",
		func() tasks.Task {
			return &copyBackupChunksToNormalS3Task{
				store:         store,
				backupFactory: backupFactory,
				ioDepth:       ioDepth,
				metrics:       storage_metrics.New(registryMetrics, "sync_backup"),
			}
		},
	)
}
