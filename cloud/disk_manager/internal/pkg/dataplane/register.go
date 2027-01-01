package dataplane

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/snapshot"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func RegisterForExecution(
	ctx context.Context,
	config *config.DataplaneConfig,
	performanceConfig *performance_config.PerformanceConfig,
	disabledZones *common.DisabledZones,
	proxyOverlayDiskIDPrefix string,
	taskRegistry *tasks.Registry,
	taskScheduler tasks.Scheduler,
	nbsFactory nbs.Factory,
	storage storage.Storage,
	metricsRegistry metrics.Registry,
	snapshotStorageQuotaReporter snapshot.SnapshotStorageQuotaReporter,
	urlMetricsRegistry metrics.Registry,
	migrationDstStorage storage.Storage,
	useS3InMigration bool,
	backupS3 *backup.S3,
) error {

	err := taskRegistry.RegisterForExecution("dataplane.CreateSnapshotFromDisk", func() tasks.Task {
		return &createSnapshotFromDiskTask{
			config:                   config,
			performanceConfig:        performanceConfig,
			disabledZones:            disabledZones,
			nbsFactory:               nbsFactory,
			storage:                  storage,
			proxyOverlayDiskIDPrefix: proxyOverlayDiskIDPrefix,
		}
	})
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("dataplane.CreateSnapshotFromSnapshot", func() tasks.Task {
		return &createSnapshotFromSnapshotTask{
			config:            config,
			performanceConfig: performanceConfig,
			storage:           storage,
		}
	})
	if err != nil {
		return err
	}

	httpClientTimeout, err := time.ParseDuration(config.GetHTTPClientTimeout())
	if err != nil {
		return err
	}

	httpClientMinRetryTimeout, err := time.ParseDuration(
		config.GetHTTPClientMinRetryTimeout(),
	)
	if err != nil {
		return err
	}

	httpClientMaxRetryTimeout, err := time.ParseDuration(
		config.GetHTTPClientMaxRetryTimeout(),
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("dataplane.CreateSnapshotFromURL", func() tasks.Task {
		return &createSnapshotFromURLTask{
			config:                    config,
			performanceConfig:         performanceConfig,
			storage:                   storage,
			httpClientTimeout:         httpClientTimeout,
			httpClientMinRetryTimeout: httpClientMinRetryTimeout,
			httpClientMaxRetryTimeout: httpClientMaxRetryTimeout,
			metricsRegistry:           urlMetricsRegistry,
		}
	})
	if err != nil {
		return err
	}

	if migrationDstStorage != nil {
		err = taskRegistry.RegisterForExecution("dataplane.MigrateSnapshotTask", func() tasks.Task {
			return &migrateSnapshotTask{
				config:     config,
				scheduler:  taskScheduler,
				srcStorage: storage,
				dstStorage: migrationDstStorage,
				useS3:      useS3InMigration,
			}
		})
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution("dataplane.MigrateSnapshotDatabaseTask", func() tasks.Task {
			return &migrateSnapshotDatabaseTask{
				config:     config,
				registry:   metricsRegistry,
				srcStorage: storage,
				dstStorage: migrationDstStorage,
				scheduler:  taskScheduler,
			}
		})
		if err != nil {
			return err
		}

		// Reads the snapshot from the destination storage. It is a task type
		// of its own, so only the nodes that have this storage execute it.
		err = taskRegistry.RegisterForExecution(
			"dataplane.ComputeDstSnapshotChecksum",
			func() tasks.Task {
				return &computeSnapshotChecksumTask{
					config:            config,
					performanceConfig: performanceConfig,
					storage:           migrationDstStorage,
				}
			},
		)
		if err != nil {
			return err
		}
	}

	err = taskRegistry.RegisterForExecution("dataplane.TransferFromSnapshotToDisk", func() tasks.Task {
		return &transferFromSnapshotToDiskTask{
			scheduler:         taskScheduler,
			config:            config,
			performanceConfig: performanceConfig,
			nbsFactory:        nbsFactory,
			storage:           storage,
		}
	})
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution(
		"dataplane.ComputeSnapshotChecksum",
		func() tasks.Task {
			return &computeSnapshotChecksumTask{
				config:            config,
				performanceConfig: performanceConfig,
				storage:           storage,
			}
		},
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("dataplane.TransferFromDiskToDisk", func() tasks.Task {
		return &transferFromDiskToDiskTask{
			config:            config,
			performanceConfig: performanceConfig,
			nbsFactory:        nbsFactory,
		}
	})
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("dataplane.ReplicateDisk", func() tasks.Task {
		return &replicateDiskTask{
			config:            config,
			performanceConfig: performanceConfig,
			nbsFactory:        nbsFactory,
		}
	})
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("dataplane.DeleteSnapshot", func() tasks.Task {
		return &deleteSnapshotTask{
			storage:       storage,
			nbsFactory:    nbsFactory,
			disabledZones: disabledZones,
		}
	})
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution("dataplane.DeleteSnapshotData", func() tasks.Task {
		return &deleteSnapshotDataTask{
			performanceConfig: performanceConfig,
			storage:           storage,
		}
	})
	if err != nil {
		return err
	}

	snapshotCollectionTimeout, err := time.ParseDuration(
		config.GetSnapshotCollectionTimeout(),
	)
	if err != nil {
		return err
	}

	collectSnapshotsTaskScheduleInterval, err := time.ParseDuration(
		config.GetCollectSnapshotsTaskScheduleInterval(),
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution(
		"dataplane.CollectSnapshots",
		func() tasks.Task {
			return &collectSnapshotsTask{
				scheduler:                       taskScheduler,
				storage:                         storage,
				snapshotCollectionTimeout:       snapshotCollectionTimeout,
				snapshotCollectionInflightLimit: int(config.GetSnapshotCollectionInflightLimit()),
			}
		},
	)
	if err != nil {
		return err
	}

	taskScheduler.ScheduleRegularTasks(
		ctx,
		"dataplane.CollectSnapshots",
		tasks.TaskSchedule{
			ScheduleInterval: collectSnapshotsTaskScheduleInterval,
			MaxTasksInflight: 1,
		},
	)

	snapshotMetricsCollectionInterval, err := time.ParseDuration(
		config.GetSnapshotMetricsCollectionInterval(),
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution(
		"dataplane.CollectSnapshotMetrics",
		func() tasks.Task {
			return &collectSnapshotMetricsTask{
				registry:                  metricsRegistry,
				storage:                   storage,
				storageQuotaReporter:      snapshotStorageQuotaReporter,
				metricsCollectionInterval: snapshotMetricsCollectionInterval,
				backupEnabled:             backupS3 != nil,
			}
		},
	)
	if err != nil {
		return err
	}

	collectSnapshotMetricsTaskScheduleInterval, err := time.ParseDuration(
		config.GetCollectSnapshotMetricsTaskScheduleInterval(),
	)
	if err != nil {
		return err
	}

	taskScheduler.ScheduleRegularTasks(
		ctx,
		"dataplane.CollectSnapshotMetrics",
		tasks.TaskSchedule{
			ScheduleInterval: collectSnapshotMetricsTaskScheduleInterval,
			MaxTasksInflight: 1,
		},
	)

	err = taskRegistry.RegisterForExecution(
		"dataplane.DeleteDiskFromIncremental",
		func() tasks.Task {
			return &deleteDiskFromIncrementalTask{
				config:  config,
				storage: storage,
			}
		},
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution(
		"dataplane.CreateDRBasedDiskCheckpoint",
		func() tasks.Task {
			return &createDRBasedDiskCheckpointTask{
				performanceConfig: performanceConfig,
				disabledZones:     disabledZones,
				nbsFactory:        nbsFactory,
			}
		},
	)
	if err != nil {
		return err
	}

	if backupS3 != nil {
		backupChunksTaskScheduleInterval, err := time.ParseDuration(
			config.GetBackupChunksTaskScheduleInterval(),
		)
		if err != nil {
			return err
		}

		deleteBackupChunksTaskScheduleInterval, err := time.ParseDuration(
			config.GetDeleteBackupChunksTaskScheduleInterval(),
		)
		if err != nil {
			return err
		}

		err = validateDeleteBackupChunksConfig(config)
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution(
			"dataplane.BackupSnapshotData",
			func() tasks.Task {
				return &backupSnapshotDataTask{
					storage:  storage,
					backupS3: backupS3,
					batchSize: int(
						config.GetBackupSnapshotDataBatchSize(),
					),
				}
			},
		)
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution(
			"dataplane.BackupChunks",
			func() tasks.Task {
				return &backupChunksTask{
					storage:   storage,
					backupS3:  backupS3,
					registry:  metricsRegistry,
					batchSize: int(config.GetBackupChunksTaskBatchSize()),
					ioDepth:   int(config.GetBackupChunksTaskIoDepth()),
				}
			},
		)
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution(
			"dataplane.ScheduleBackupChunksTasks",
			func() tasks.Task {
				return &scheduleBackupChunksTasks{
					scheduler:  taskScheduler,
					storage:    storage,
					registry:   metricsRegistry,
					rangeCount: config.GetBackupChunksRangeCount(),
					maxTasks:   int(config.GetBackupChunksMaxTasks()),
				}
			},
		)
		if err != nil {
			return err
		}

		taskScheduler.ScheduleRegularTasks(
			ctx,
			"dataplane.ScheduleBackupChunksTasks",
			tasks.TaskSchedule{
				ScheduleInterval: backupChunksTaskScheduleInterval,
				MaxTasksInflight: 1,
			},
		)

		backupMetrics := storage_metrics.New(metricsRegistry, "backup")

		err = taskRegistry.RegisterForExecution(
			"dataplane.TransferFromBackupToDisk",
			func() tasks.Task {
				return &transferFromBackupToDiskTask{
					config:            config,
					performanceConfig: performanceConfig,
					nbsFactory:        nbsFactory,
					backupReader:      backupS3,
					metrics:           backupMetrics,
				}
			},
		)
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution(
			"dataplane.DeleteBackupSnapshotData",
			func() tasks.Task {
				return &deleteBackupSnapshotDataTask{
					storage:  storage,
					backupS3: backupS3,
				}
			},
		)
		if err != nil {
			return err
		}

		err = taskRegistry.RegisterForExecution(
			"dataplane.DeleteBackupChunks",
			func() tasks.Task {
				return &deleteBackupChunksTask{
					storage:   storage,
					backupS3:  backupS3,
					batchSize: int(config.GetDeleteBackupChunksTaskBatchSize()),
					inflightLimit: int(
						config.GetDeleteBackupChunksInflightLimit(),
					),
					batchesPerRun: int(
						config.GetDeleteBackupChunksTaskBatchesPerRun(),
					),
					registry: metricsRegistry,
				}
			},
		)
		if err != nil {
			return err
		}

		taskScheduler.ScheduleRegularTasks(
			ctx,
			"dataplane.DeleteBackupChunks",
			tasks.TaskSchedule{
				ScheduleInterval: deleteBackupChunksTaskScheduleInterval,
				MaxTasksInflight: 1,
			},
		)
	}

	return nil
}

func Register(
	ctx context.Context,
	taskRegistry *tasks.Registry,
	scheduler tasks.Scheduler,
) error {

	for taskType, newTask := range newTaskByTaskType {
		if taskType == "dataplane.TransferFromSnapshotToDisk" {
			newTask = func() tasks.Task {
				return &transferFromSnapshotToDiskTask{scheduler: scheduler}
			}
		}

		err := taskRegistry.Register(taskType, newTask)
		if err != nil {
			return err
		}
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

var newTaskByTaskType = map[string]func() tasks.Task{
	"dataplane.CreateSnapshotFromDisk":      func() tasks.Task { return &createSnapshotFromDiskTask{} },
	"dataplane.CreateSnapshotFromSnapshot":  func() tasks.Task { return &createSnapshotFromSnapshotTask{} },
	"dataplane.CreateSnapshotFromURL":       func() tasks.Task { return &createSnapshotFromURLTask{} },
	"dataplane.MigrateSnapshotTask":         func() tasks.Task { return &migrateSnapshotTask{} },
	"dataplane.MigrateSnapshotDatabaseTask": func() tasks.Task { return &migrateSnapshotDatabaseTask{} },
	"dataplane.TransferFromSnapshotToDisk":  func() tasks.Task { return &transferFromSnapshotToDiskTask{} },
	"dataplane.TransferFromBackupToDisk":    func() tasks.Task { return &transferFromBackupToDiskTask{} },
	"dataplane.ComputeSnapshotChecksum":     func() tasks.Task { return &computeSnapshotChecksumTask{} },
	"dataplane.ComputeDstSnapshotChecksum":  func() tasks.Task { return &computeSnapshotChecksumTask{} },
	"dataplane.TransferFromDiskToDisk":      func() tasks.Task { return &transferFromDiskToDiskTask{} },
	"dataplane.ReplicateDisk":               func() tasks.Task { return &replicateDiskTask{} },
	"dataplane.DeleteSnapshot":              func() tasks.Task { return &deleteSnapshotTask{} },
	"dataplane.DeleteSnapshotData":          func() tasks.Task { return &deleteSnapshotDataTask{} },
	"dataplane.DeleteDiskFromIncremental":   func() tasks.Task { return &deleteDiskFromIncrementalTask{} },
	"dataplane.CreateDRBasedDiskCheckpoint": func() tasks.Task { return &createDRBasedDiskCheckpointTask{} },
	"dataplane.BackupSnapshotData":          func() tasks.Task { return &backupSnapshotDataTask{} },
	"dataplane.BackupChunks":                func() tasks.Task { return &backupChunksTask{} },
	"dataplane.ScheduleBackupChunksTasks":   func() tasks.Task { return &scheduleBackupChunksTasks{} },
	"dataplane.DeleteBackupSnapshotData":    func() tasks.Task { return &deleteBackupSnapshotDataTask{} },
	"dataplane.DeleteBackupChunks":          func() tasks.Task { return &deleteBackupChunksTask{} },
}

////////////////////////////////////////////////////////////////////////////////

func validateDeleteBackupChunksConfig(config *config.DataplaneConfig) error {
	batchSize := config.GetDeleteBackupChunksTaskBatchSize()
	if batchSize < 1 || batchSize > persistence.S3MaxDeleteObjectsKeys {
		return errors.NewNonRetriableErrorf(
			"DeleteBackupChunksTaskBatchSize must be between 1 and %v, got %v",
			persistence.S3MaxDeleteObjectsKeys,
			batchSize,
		)
	}

	if config.GetDeleteBackupChunksInflightLimit() == 0 {
		return errors.NewNonRetriableErrorf(
			"DeleteBackupChunksInflightLimit should not be zero",
		)
	}

	if config.GetDeleteBackupChunksTaskBatchesPerRun() == 0 {
		return errors.NewNonRetriableErrorf(
			"DeleteBackupChunksTaskBatchesPerRun should not be zero",
		)
	}

	return nil
}
