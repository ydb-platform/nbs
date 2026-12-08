package schema

import (
	"context"

	cells_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/storage"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	pools_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	zones_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

func initControlplane(
	ctx context.Context,
	config *server_config.ServerConfig,
	db *persistence.YDBClient,
	dropUnusedColumns bool,
) error {

	err := tasks_storage.CreateYDBTables(
		ctx,
		config.GetTasksConfig(),
		db,
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	// Tasks on both controlplane and dataplane hosts may defer calls to
	// temporarily unavailable zones.
	err = zones_storage.CreateYDBTables(
		ctx,
		config.GetDisabledZonesConfig(),
		db,
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	err = pools_storage.CreateYDBTables(
		ctx,
		config.GetPoolsConfig(),
		db,
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	if config.GetCellsConfig() != nil {
		err = cells_storage.CreateYDBTables(
			ctx,
			config.GetCellsConfig(),
			db,
			dropUnusedColumns,
		)
		if err != nil {
			return err
		}
	}

	filesystemStorageFolder := ""
	if config.GetFilesystemConfig() != nil {
		filesystemStorageFolder = config.GetFilesystemConfig().GetStorageFolder()
	}

	return resources.CreateYDBTables(
		ctx,
		config.GetDisksConfig().GetStorageFolder(),
		config.GetImagesConfig().GetStorageFolder(),
		config.GetSnapshotsConfig().GetStorageFolder(),
		filesystemStorageFolder,
		config.GetFilesystemSnapshotsConfig().GetStorageFolder(),
		config.GetPlacementGroupConfig().GetStorageFolder(),
		db,
		dropUnusedColumns,
		config.GetSnapshotStorageBackupConfig() != nil, // backupEnabled
	)
}
