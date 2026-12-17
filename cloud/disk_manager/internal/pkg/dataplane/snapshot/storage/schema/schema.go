package schema

import (
	"context"

	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// The backup queue and the follower chunks table are written by every copy
// task and every snapshot copy at once. They are small, so splitting by size
// alone keeps them in one or two partitions; they are split by load instead,
// and not merged back below the minimum between waves of backups.
const (
	backupTablesMinPartitions = 64
	backupTablesMaxPartitions = 1024
)

func Create(
	ctx context.Context,
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
	s3 *persistence.S3Client,
	dropUnusedColumns bool,
	backupEnabled bool,
) error {

	logging.Info(
		ctx,
		"Creating schema for dataplane snapshot storage in %v",
		db.AbsolutePath(config.GetStorageFolder()),
	)

	err := db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"snapshots",
		snapshotStateTableDescription(),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created snapshots table")

	// The singleton has id = 0. A missing row disables backup fallback.
	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"config",
		persistence.NewCreateTableDescription(
			persistence.WithColumn("id", persistence.Optional(persistence.TypeUint64)),
			persistence.WithColumn(
				"use_backup_s3_fallback",
				persistence.Optional(
					persistence.TypeBool,
				),
			),
			persistence.WithPrimaryKeyColumn("id"),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	logging.Info(ctx, "Created config table")

	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"deleting",
		persistence.NewCreateTableDescription(
			persistence.WithColumn("deleting_at", persistence.Optional(persistence.TypeTimestamp)),
			persistence.WithColumn("snapshot_id", persistence.Optional(persistence.TypeUTF8)),
			persistence.WithPrimaryKeyColumn("deleting_at", "snapshot_id"),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created deleting table")

	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"postponed_deleting",
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"snapshot_id",
				persistence.Optional(
					persistence.TypeUTF8,
				),
			),
			persistence.WithColumn(
				"deleting_at",
				persistence.Optional(
					persistence.TypeTimestamp,
				),
			),
			persistence.WithPrimaryKeyColumn("snapshot_id"),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	logging.Info(ctx, "Created postponed_deleting table")

	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"incremental",
		persistence.NewCreateTableDescription(
			persistence.WithColumn("zone_id", persistence.Optional(persistence.TypeUTF8)),
			persistence.WithColumn("disk_id", persistence.Optional(persistence.TypeUTF8)),
			persistence.WithColumn("snapshot_id", persistence.Optional(persistence.TypeUTF8)),
			persistence.WithColumn("checkpoint_id", persistence.Optional(persistence.TypeUTF8)),
			// We use timestamp to make it easier to find the latest snapshot
			// and it is OK to depend on time here because clock discrepancy
			// won't hurt the correctness, it can only increase amount of data
			// to be copied but the probability of such event is very low and
			// can be neglected.
			persistence.WithColumn("created_at", persistence.Optional(persistence.TypeTimestamp)),
			persistence.WithPrimaryKeyColumn("zone_id", "disk_id", "snapshot_id", "created_at"),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created incremental table")

	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		config.GetChunkBlobsTableName(),
		chunkBlobsTableDescription(config, config.GetChunkBlobsStoreExternalBlobs()),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}

	logging.Info(ctx, "Created %v table", config.GetChunkBlobsTableName())

	shadowTableName := config.GetChunkBlobsShadowTableName()
	if len(shadowTableName) != 0 {
		err = db.CreateOrAlterTable(
			ctx,
			config.GetStorageFolder(),
			shadowTableName,
			chunkBlobsTableDescription(
				config,
				config.GetChunkBlobsShadowStoreExternalBlobs(),
			),
			dropUnusedColumns,
		)
		if err != nil {
			return err
		}

		logging.Info(ctx, "Created %v table", shadowTableName)
	}

	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"chunk_map",
		chunkMapTableDescription(config),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created chunk_map table")

	if backupEnabled {
		err = createBackupTables(ctx, config, db, dropUnusedColumns)
		if err != nil {
			return err
		}
	}

	if s3 != nil && len(config.GetS3Bucket()) != 0 {
		exists, err := s3.BucketExists(ctx, config.GetS3Bucket())
		if err != nil {
			return err
		}

		// It is useful to create S3 buckets externally and assign permissions
		// per-bucket. Bucket creation permissions can't be assigned per-bucket,
		// since per-bucket permissions require the bucket to exist.
		if !exists {
			err = s3.CreateBucket(ctx, config.GetS3Bucket())
			if err != nil {
				return err
			}

			logging.Info(ctx, "Created s3 bucket")
		}
	} else {
		logging.Info(ctx, "Skipped s3 bucket creation")
	}

	logging.Info(ctx, "Created schema for dataplane snapshot storage")

	return nil
}

func Drop(
	ctx context.Context,
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
	backupEnabled bool,
) error {

	logging.Info(ctx, "Dropping schema for dataplane snapshot storage in %v", db.AbsolutePath(config.GetStorageFolder()))

	err := db.DropTable(ctx, config.GetStorageFolder(), "snapshots")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped snapshots table")

	err = db.DropTable(ctx, config.GetStorageFolder(), "config")
	if err != nil {
		return err
	}

	logging.Info(ctx, "Dropped config table")

	err = db.DropTable(ctx, config.GetStorageFolder(), "deleting")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped deleting table")

	err = db.DropTable(ctx, config.GetStorageFolder(), "postponed_deleting")
	if err != nil {
		return err
	}

	logging.Info(ctx, "Dropped postponed_deleting table")

	err = db.DropTable(ctx, config.GetStorageFolder(), "incremental")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped incremental table")

	err = db.DropTable(
		ctx,
		config.GetStorageFolder(),
		config.GetChunkBlobsTableName(),
	)
	if err != nil {
		return err
	}

	logging.Info(ctx, "Dropped %v table", config.GetChunkBlobsTableName())

	shadowTableName := config.GetChunkBlobsShadowTableName()
	if len(shadowTableName) != 0 {
		err = db.DropTable(ctx, config.GetStorageFolder(), shadowTableName)
		if err != nil {
			return err
		}

		logging.Info(ctx, "Dropped %v table", shadowTableName)
	}

	err = db.DropTable(ctx, config.GetStorageFolder(), "chunk_map")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped chunk_map table")

	if backupEnabled {
		err = dropBackupTables(ctx, config, db)
		if err != nil {
			return err
		}
	}

	logging.Info(ctx, "Dropped schema for dataplane snapshot storage")

	return nil
}

func chunkBlobsTableDescription(
	config *snapshot_config.SnapshotConfig,
	storeExternalBlobs bool,
) persistence.CreateTableDescription {

	options := []persistence.CreateTableOption{
		persistence.WithColumn(
			"shard_id",
			persistence.Optional(
				persistence.TypeUint64,
			),
		),
		persistence.WithColumn(
			"chunk_id",
			persistence.Optional(
				persistence.TypeUTF8,
			),
		),
		persistence.WithColumn("referer", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("data", persistence.Optional(persistence.TypeString)),
		persistence.WithColumn(
			"refcnt",
			persistence.Optional(
				persistence.TypeUint32,
			),
		),
		persistence.WithColumn(
			"checksum",
			persistence.Optional(
				persistence.TypeUint32,
			),
		),
		persistence.WithColumn(
			"compression",
			persistence.Optional(
				persistence.TypeUTF8,
			),
		),
		persistence.WithPrimaryKeyColumn("shard_id", "chunk_id", "referer"),
		persistence.WithUniformPartitions(config.GetChunkBlobsTableShardCount()),
	}

	if storeExternalBlobs {
		options = append(
			options,
			persistence.WithExternalBlobs(config.GetExternalBlobsMediaKind()),
		)
	}

	return persistence.NewCreateTableDescription(options...)
}

func snapshotStateTableDescription() persistence.CreateTableDescription {
	return persistence.NewCreateTableDescription(
		persistence.WithColumn(
			"block_size", persistence.Optional(persistence.TypeUint32),
		),
		persistence.WithColumn("id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("zone_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("disk_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("checkpoint_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("create_task_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("creating_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("created_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("deleting_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("base_snapshot_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("base_checkpoint_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("size", persistence.Optional(persistence.TypeUint64)),
		persistence.WithColumn("storage_size", persistence.Optional(persistence.TypeUint64)),
		persistence.WithColumn("chunk_count", persistence.Optional(persistence.TypeUint32)),
		persistence.WithColumn("lock_task_id", persistence.Optional(persistence.TypeUTF8)),
		// The backup copy that holds the snapshot; deletion waits for it.
		persistence.WithColumn(
			"backup_task_id",
			persistence.Optional(
				persistence.TypeUTF8,
			),
		),
		persistence.WithColumn("encryption_mode", persistence.Optional(persistence.TypeUint32)),
		persistence.WithColumn("encryption_keyhash", persistence.Optional(persistence.TypeString)),
		persistence.WithColumn("status", persistence.Optional(persistence.TypeInt64)),
		// NULL in the snapshots created before the column was added: they take
		// part in the incremental chains of their disks.
		persistence.WithColumn("excluded_from_incremental_chain", persistence.Optional(persistence.TypeBool)),
		persistence.WithPrimaryKeyColumn("id"),
	)
}

func createBackupTables(
	ctx context.Context,
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
	dropUnusedColumns bool,
) error {

	// Keyed by a hash of the chunk so that copy tasks reading from a random
	// shard_id take disjoint batches. Per-snapshot operations go through the
	// snapshot_id index.
	err := db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"backup_chunk_queue",
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"shard_id",
				persistence.Optional(persistence.TypeUint64),
			),
			persistence.WithColumn(
				"snapshot_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"chunk_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"stored_in_s3",
				persistence.Optional(persistence.TypeBool),
			),
			persistence.WithColumn(
				"encrypted_dek",
				persistence.Optional(persistence.TypeString),
			),
			persistence.WithPrimaryKeyColumn("shard_id", "snapshot_id", "chunk_id"),
			persistence.WithSecondaryKeyColumn("snapshot_id"),
			persistence.WithPartitioningByLoad(
				backupTablesMinPartitions,
				backupTablesMaxPartitions,
			),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created backup_chunk_queue table")

	// Chunks queued for the follower or already copied there, whichever
	// snapshot queued them. A row lives while the chunk lives in chunk_blobs:
	// the last unref moves it to backup_chunk_delete_queue.
	// Its name comes from FollowerChunksTableName: one table per follower bucket.
	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		config.GetFollowerChunksTableName(),
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"chunk_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn("copied", persistence.Optional(persistence.TypeBool)),
			persistence.WithPrimaryKeyColumn("chunk_id"),
			persistence.WithPartitioningByLoad(
				backupTablesMinPartitions,
				backupTablesMaxPartitions,
			),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created %v table", config.GetFollowerChunksTableName())

	// Chunks deleted from chunk_blobs whose follower objects are to be
	// deleted.
	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"backup_chunk_delete_queue",
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"chunk_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithPrimaryKeyColumn("chunk_id"),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created backup_chunk_delete_queue table")

	// Chunks that could not be copied to the follower: missing or corrupt
	// data. The backup of their snapshot fails.
	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"backup_chunk_failures",
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"snapshot_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"chunk_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn("error", persistence.Optional(persistence.TypeUTF8)),
			persistence.WithPrimaryKeyColumn("snapshot_id", "chunk_id"),
		),
		dropUnusedColumns,
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Created backup_chunk_failures table")

	return nil
}

func dropBackupTables(
	ctx context.Context,
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
) error {

	err := db.DropTable(ctx, config.GetStorageFolder(), "backup_chunk_queue")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped backup_chunk_queue table")

	err = db.DropTable(
		ctx,
		config.GetStorageFolder(),
		config.GetFollowerChunksTableName(),
	)
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped %v table", config.GetFollowerChunksTableName())

	err = db.DropTable(ctx, config.GetStorageFolder(), "backup_chunk_delete_queue")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped backup_chunk_delete_queue table")

	err = db.DropTable(ctx, config.GetStorageFolder(), "backup_chunk_failures")
	if err != nil {
		return err
	}
	logging.Info(ctx, "Dropped backup_chunk_failures table")

	return nil
}

func chunkMapTableDescription(
	config *snapshot_config.SnapshotConfig,
) persistence.CreateTableDescription {

	return persistence.NewCreateTableDescription(
		persistence.WithColumn(
			"shard_id",
			persistence.Optional(persistence.TypeUint64),
		),
		persistence.WithColumn(
			"snapshot_id",
			persistence.Optional(persistence.TypeUTF8),
		),
		persistence.WithColumn(
			"chunk_index",
			persistence.Optional(persistence.TypeUint32),
		),
		persistence.WithColumn(
			"chunk_id",
			persistence.Optional(persistence.TypeUTF8),
		),
		persistence.WithColumn(
			"stored_in_s3",
			persistence.Optional(persistence.TypeBool),
		),
		persistence.WithPrimaryKeyColumn("shard_id", "snapshot_id", "chunk_index"),
		persistence.WithUniformPartitions(config.GetChunkMapTableShardCount()),
	)
}
