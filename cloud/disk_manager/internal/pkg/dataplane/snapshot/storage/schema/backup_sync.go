package schema

import (
	"context"

	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

// backup_sync has one row (id=0). recovery_id identifies temporary tables,
// owner identifies the current coordinator, and phase is its durable Sync*
// phase. Reading the row in import transactions
// excludes concurrent recoveries and fences stale work from an earlier phase.
func CreateBackupSyncControl(
	ctx context.Context,
	folder string,
	db *persistence.YDBClient,
) error {

	return db.CreateOrAlterTable(
		ctx,
		folder,
		"backup_sync",
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"id",
				persistence.Optional(persistence.TypeUint64),
			),
			persistence.WithColumn(
				"owner",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"recovery_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"phase",
				persistence.Optional(persistence.TypeUint32),
			),
			persistence.WithPrimaryKeyColumn("id"),
		),
		false,
	)
}

// These tables live in a recovery-specific temporary folder:
// snapshots, chunk_map and chunk_blobs contain the restored snapshot database.
// Chunk-copy operations own separate temporary folders and their own cleanup.
func CreateBackupSyncTables(
	ctx context.Context,
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
) error {

	folder := config.GetStorageFolder()
	tables := map[string]persistence.CreateTableDescription{
		"snapshots": snapshotStateTableDescription(),
		config.GetChunkBlobsTableName(): chunkBlobsTableDescription(
			config,
			false,
		),
		"chunk_map": chunkMapTableDescription(config),
	}

	for name, desc := range tables {
		if err := db.CreateOrAlterTable(
			ctx,
			folder,
			name,
			desc,
			false,
		); err != nil {
			return err
		}
	}

	return nil
}
