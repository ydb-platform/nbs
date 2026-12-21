package snapshots

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	snapshots_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/config"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

////////////////////////////////////////////////////////////////////////////////

func RegisterForExecution(
	ctx context.Context,
	config *snapshots_config.SnapshotsConfig,
	disabledZones *common.DisabledZones,
	taskRegistry *tasks.Registry,
	taskScheduler tasks.Scheduler,
	storage resources.Storage,
	nbsFactory nbs.Factory,
	cellSelector cells.CellSelector,
	backupS3 *backup.S3,
	snapshotsWithoutDiskKeyPrefix string,
	backupMetricsRegistry metrics.Registry,
	restorationBackpuS3s []*backup.S3,
	exportConfigs ...*server_config.ExportConfig,
) error {

	var exportConfig *server_config.ExportConfig
	if len(exportConfigs) != 0 {
		exportConfig = exportConfigs[0]
	}

	if exportConfig != nil {
		err := taskRegistry.RegisterForExecution(
			"snapshots.ExportSnapshot",
			func() tasks.Task {
				return &exportSnapshotTask{
					scheduler: taskScheduler,
					storage:   storage,
					config:    exportConfig,
				}
			},
		)
		if err != nil {
			return err
		}
	}

	deletedSnapshotExpirationTimeout, err := time.ParseDuration(
		config.GetDeletedSnapshotExpirationTimeout(),
	)
	if err != nil {
		return err
	}

	clearDeletedSnapshotsTaskScheduleInterval, err := time.ParseDuration(
		config.GetClearDeletedSnapshotsTaskScheduleInterval(),
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("snapshots.CreateSnapshotFromDisk", func() tasks.Task {
		return &createSnapshotFromDiskTask{
			scheduler:     taskScheduler,
			storage:       storage,
			nbsFactory:    nbsFactory,
			cellSelector:  cellSelector,
			disabledZones: disabledZones,
		}
	})
	if err != nil {
		return err
	}

	readers := make([]backup.SnapshotMetadataReader, 0,
		len(restorationBackpuS3s),
	)
	for _, reader := range restorationBackpuS3s {
		readers = append(readers, reader)
	}
	if len(readers) != 0 {
		err = taskRegistry.RegisterForExecution(
			"snapshots.RestoreSnapshotMetadata",
			func() tasks.Task {
				return &restoreSnapshotMetadataTask{
					storage:     storage,
					backupS3s:   readers,
					workerCount: int(config.GetRestoreMetadataWorkerCount()),
					batchSize:   int(config.GetRestoreMetadataBatchSize()),
				}
			},
		)
		if err != nil {
			return err
		}
	}

	if backupS3 != nil {
		scheduleBackupSnapshotTasksScheduleInterval, err := time.ParseDuration(
			config.GetScheduleBackupSnapshotTasksScheduleInterval(),
		)
		if err != nil {
			return err
		}

		deleteBackupMetaTaskScheduleInterval, err := time.ParseDuration(
			config.GetDeleteBackupMetaTaskScheduleInterval(),
		)
		if err != nil {
			return err
		}

		collectBackupQueueMetricsTaskScheduleInterval, err := time.ParseDuration(
			config.GetCollectBackupQueueMetricsTaskScheduleInterval(),
		)
		if err != nil {
			return err
		}

		backupQueueMetricsCollectionInterval, err := time.ParseDuration(
			config.GetBackupQueueMetricsCollectionInterval(),
		)
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution("snapshots.BackupSnapshot", func() tasks.Task {
			return &backupSnapshotTask{
				scheduler:                     taskScheduler,
				storage:                       storage,
				backupS3:                      backupS3,
				snapshotsWithoutDiskKeyPrefix: snapshotsWithoutDiskKeyPrefix,
			}
		})
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution("snapshots.ScheduleBackupSnapshotTasks", func() tasks.Task {
			return &scheduleBackupSnapshotTasks{
				scheduler: taskScheduler,
				storage:   storage,
				registry:  backupMetricsRegistry,
				limit:     int(config.GetScheduleBackupSnapshotTasksLimit()),
				inflightLimit: int(
					config.GetBackupSnapshotsInflightLimit(),
				),
			}
		})
		if err != nil {
			return err
		}

		taskScheduler.ScheduleRegularTasks(
			ctx,
			"snapshots.ScheduleBackupSnapshotTasks",
			tasks.TaskSchedule{
				ScheduleInterval: scheduleBackupSnapshotTasksScheduleInterval,
				MaxTasksInflight: 1,
			},
		)

		err = taskRegistry.RegisterForExecution(
			"snapshots.CollectBackupQueueMetrics",
			func() tasks.Task {
				return &collectBackupQueueMetricsTask{
					storage:            storage,
					registry:           backupMetricsRegistry,
					collectionInterval: backupQueueMetricsCollectionInterval,
				}
			},
		)
		if err != nil {
			return err
		}

		taskScheduler.ScheduleRegularTasks(
			ctx,
			"snapshots.CollectBackupQueueMetrics",
			tasks.TaskSchedule{
				ScheduleInterval: collectBackupQueueMetricsTaskScheduleInterval,
				MaxTasksInflight: 1,
			},
		)

		err = taskRegistry.RegisterForExecution(
			"snapshots.DeleteBackupMeta",
			func() tasks.Task {
				return &deleteBackupMetaTask{
					scheduler: taskScheduler,
					storage:   storage,
					batchSize: int(
						config.GetDeleteBackupMetaTaskBatchSize(),
					),
				}
			},
		)
		if err != nil {
			return err
		}

		taskScheduler.ScheduleRegularTasks(
			ctx,
			"snapshots.DeleteBackupMeta",
			tasks.TaskSchedule{
				ScheduleInterval: deleteBackupMetaTaskScheduleInterval,
				MaxTasksInflight: 1,
			},
		)
	}

	err = taskRegistry.RegisterForExecution("snapshots.DeleteSnapshot", func() tasks.Task {
		return &deleteSnapshotTask{
			scheduler:  taskScheduler,
			storage:    storage,
			nbsFactory: nbsFactory,
		}
	})
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("snapshots.ClearDeletedSnapshots", func() tasks.Task {
		return &clearDeletedSnapshotsTask{
			storage:           storage,
			expirationTimeout: deletedSnapshotExpirationTimeout,
			limit:             int(config.GetClearDeletedSnapshotsLimit()),
		}
	})
	if err != nil {
		return err
	}

	taskScheduler.ScheduleRegularTasks(
		ctx,
		"snapshots.ClearDeletedSnapshots",
		tasks.TaskSchedule{
			ScheduleInterval: clearDeletedSnapshotsTaskScheduleInterval,
			MaxTasksInflight: 1,
		},
	)

	return nil
}
