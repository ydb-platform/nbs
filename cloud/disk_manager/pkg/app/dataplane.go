package app

import (
	"context"
	"fmt"
	"os"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	dataplane_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	filesystem_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/scrubbing"
	filesystem_snapshot "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/snapshot"
	filesystem_snapshot_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/snapshot/storage"
	nodes_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/snapshot/storage/nodes"
	traversal_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/traversal/storage"
	snapshot_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/auth"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/snapshot"
	"github.com/ydb-platform/nbs/cloud/tasks"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func initDataplane(
	ctx context.Context,
	config *server_config.ServerConfig,
	disabledZones *common.DisabledZones,
	mon *monitoring.Monitoring,
	creds auth.Credentials,
	newSnapshotStorageQuotaReporter snapshot.NewSnapshotStorageQuotaReporterFunc,
	snapshotDB *persistence.YDBClient,
	taskRegistry *tasks.Registry,
	taskScheduler tasks.Scheduler,
	nbsFactory nbs.Factory,
	s3 *persistence.S3Client,
	migrationDstDB *persistence.YDBClient,
	migrationDstS3 *persistence.S3Client,
	backupS3 *backup.S3,
) error {

	dataplaneConfig := config.GetDataplaneConfig()
	snapshotConfig := dataplaneConfig.GetSnapshotConfig()

	performanceConfig := config.PerformanceConfig
	if performanceConfig == nil {
		performanceConfig = &performance_config.PerformanceConfig{}
	}

	snapshotMetricsRegistry := mon.NewRegistry("snapshot_storage")
	urlMetricsRegistry := mon.NewRegistry("url_source")
	snapshotStorageQuotaReporter, err := newSnapshotStorageQuotaReporter(
		snapshotMetricsRegistry,
		snapshotConfig,
		creds,
	)
	if err != nil {
		return err
	}

	snapshotStorage, err := snapshot_storage.NewStorage(
		snapshotConfig,
		snapshotMetricsRegistry,
		snapshotDB,
		s3,
		config.GetSnapshotStorageBackupConfig() != nil, // backupEnabled
	)
	if err != nil {
		return err
	}

	migrationDstSnapshotConfig := dataplaneConfig.GetMigrationDstSnapshotConfig()
	var migrationDstStorage snapshot_storage.Storage
	var useS3InSnapshotMigration bool
	if migrationDstDB != nil {
		migrationDstStorage, err = snapshot_storage.NewStorage(
			migrationDstSnapshotConfig,
			snapshotMetricsRegistry,
			migrationDstDB,
			migrationDstS3,
			config.GetSnapshotStorageBackupConfig() != nil, // backupEnabled
		)
		if migrationDstS3 != nil {
			useS3InSnapshotMigration = true
		}
		if err != nil {
			return err
		}

		// When snapshot is deleting during migration in the source storage,
		// it is marked deleting in the destination storage as well.
		// To prevent conflicts of snapshot collection tasks;
		// (e.g. a snapshot is deleted by collect snapshots in source thus
		// due to the task idempotency is not deleted in dst storage),
		// we disable snapshot collection during the migration.
		logging.Info(
			ctx,
			"Migration is configured: snapshot collection is disabled",
		)
		disableSnapshotCollection(config.GetTasksConfig())
	}

	copyConfig := dataplaneConfig.GetBackupChunksCopyConfig()
	if err := dataplane.RegisterBackupChunksCopy(
		taskRegistry,
		snapshot_storage.NewBackupChunksCopyStorage(
			dataplaneConfig.GetSnapshotConfig(), snapshotDB, s3,
			copyConfig.GetTemporaryTablesFolder(),
		),
		dataplane.NewRecoveryBackupFactory(mon.NewRegistry("copy_backup_s3"), creds),
		taskScheduler,
		int(copyConfig.GetBatchSize()),
		int(copyConfig.GetInflightLimit()),
		int(copyConfig.GetIoDepth()),
		mon.NewRegistry("backup_chunks_copy"),
	); err != nil {
		return err
	}

	if err := initSnapshotRecovery(
		dataplaneConfig,
		mon,
		creds,
		taskRegistry,
		snapshotStorage,
		taskScheduler,
	); err != nil {
		return err
	}

	return dataplane.RegisterForExecution(
		ctx,
		dataplaneConfig,
		performanceConfig,
		disabledZones,
		config.GetProxyOverlayDiskIdPrefix(),
		taskRegistry,
		taskScheduler,
		nbsFactory,
		snapshotStorage,
		snapshotMetricsRegistry,
		snapshotStorageQuotaReporter,
		urlMetricsRegistry,
		migrationDstStorage,
		useS3InSnapshotMigration,
		backupS3,
	)
}

func disableSnapshotCollection(tasksConfig *tasks_config.TasksConfig) {
	if tasksConfig.InflightTaskPerNodeLimits == nil {
		tasksConfig.InflightTaskPerNodeLimits = make(map[string]int64)
	}

	tasksConfig.InflightTaskPerNodeLimits["dataplane.CollectSnapshots"] = 0
}

func initFilesystemDataplane(
	ctx context.Context,
	config *server_config.ServerConfig,
	taskRegistry *tasks.Registry,
	taskScheduler tasks.Scheduler,
	nfsFactory nfs.Factory,
	filesystemDB *persistence.YDBClient,
) error {

	filesystemConfig := config.GetDataplaneConfig().GetFilesystemConfig()
	if filesystemConfig == nil {
		return nil
	}

	err := initFilesystemScrubbing(
		ctx,
		taskRegistry,
		nfsFactory,
		filesystemDB,
		filesystemConfig,
		taskScheduler,
	)
	if err != nil {
		return err
	}

	return initFilesystemSnapshot(
		ctx,
		taskRegistry,
		taskScheduler,
		nfsFactory,
		filesystemDB,
		filesystemConfig,
	)
}

func initFilesystemScrubbing(
	ctx context.Context,
	taskRegistry *tasks.Registry,
	nfsFactory nfs.Factory,
	filesystemDB *persistence.YDBClient,
	filesystemConfig *filesystem_config.FilesystemDataplaneConfig,
	taskScheduler tasks.Scheduler,
) error {

	scrubbingConfig := filesystemConfig.GetScrubbingConfig()
	if scrubbingConfig == nil {
		return nil
	}

	traversalConfig := scrubbingConfig.GetTraversalConfig()
	if traversalConfig == nil {
		return nil
	}

	traversalStorage := traversal_storage.NewStorage(
		filesystemDB,
		traversalConfig.GetStorageFolder(),
		traversalConfig.GetTraversalQueueDeletionLimit(),
	)

	err := scrubbing.RegisterForExecution(
		taskRegistry,
		scrubbingConfig,
		nfsFactory,
		traversalStorage,
		taskScheduler,
	)
	if err != nil {
		return err
	}

	return scrubbing.ScheduleRegularScrubFilesystems(
		ctx,
		taskScheduler,
		scrubbingConfig,
	)
}

func initFilesystemSnapshot(
	ctx context.Context,
	taskRegistry *tasks.Registry,
	taskScheduler tasks.Scheduler,
	nfsFactory nfs.Factory,
	filesystemDB *persistence.YDBClient,
	filesystemConfig *filesystem_config.FilesystemDataplaneConfig,
) error {

	snapshotConfig := filesystemConfig.GetSnapshotConfig()
	if snapshotConfig == nil {
		return nil
	}

	traversalConfig := snapshotConfig.GetTraversalConfig()
	if traversalConfig == nil {
		return nil
	}

	traversalStorage := traversal_storage.NewStorage(
		filesystemDB,
		traversalConfig.GetStorageFolder(),
		traversalConfig.GetTraversalQueueDeletionLimit(),
	)

	nodesStorage := nodes_storage.NewStorage(
		filesystemDB,
		snapshotConfig.GetNodesStorageFolder(),
		snapshotConfig.GetSnapshotDataDeletionLimit(),
	)

	snapshotStorage := filesystem_snapshot_storage.NewStorage(
		filesystemDB,
		snapshotConfig.GetNodesStorageFolder(),
	)

	return filesystem_snapshot.RegisterForExecution(
		ctx,
		taskRegistry,
		taskScheduler,
		snapshotConfig,
		nfsFactory,
		snapshotStorage,
		traversalStorage,
		nodesStorage,
	)
}

func initSnapshotRecovery(
	config *dataplane_config.DataplaneConfig,
	mon *monitoring.Monitoring,
	creds auth.Credentials,
	registry *tasks.Registry,
	snapshotStorage snapshot_storage.Storage,
	taskScheduler tasks.Scheduler,
) error {

	backupConfig := config.GetRestoreBackupConfig()
	if backupConfig == nil {
		return nil
	}

	client, err := persistence.NewS3ClientFromConfig(
		backupConfig.GetS3Config(),
		mon.NewRegistry("restore_s3_client"),
		nil,
		creds,
	)
	if err != nil {
		return err
	}

	var kek []byte
	if backupConfig.GetKekFile() != "" || backupConfig.GetKekId() != "" {
		if backupConfig.GetKekFile() == "" || backupConfig.GetKekId() == "" {
			return fmt.Errorf("set kek file and kek id together")
		}

		kek, err = os.ReadFile(backupConfig.GetKekFile())
		if err != nil {
			return err
		}
	}

	backupStore, err := backup.NewS3(
		client,
		backupConfig.GetS3Bucket(),
		backupConfig.GetS3KeyPrefix(),
		backupConfig.GetKekId(),
		kek,
		0, // Recovery only reads the backup.
		mon.NewRegistry("restore_backup_s3"),
	)
	if err != nil {
		return err
	}

	return dataplane.RegisterSnapshotRecovery(
		registry,
		snapshotStorage,
		backupStore,
		int(config.GetRestoreSnapshotDataBatchSize()),
		taskScheduler,
		int(config.GetRestoreSnapshotsDataplaneDataInflightLimit()),
	)
}
