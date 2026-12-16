package tests

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	snapshot_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

type snapshotRecovery struct {
	id        string
	store     *snapshot_storage.BackupSyncStorage
	temporary snapshot_storage.Storage
	source    *backup_config.ReadOnlySnapshotStorageBackupConfig
}

func newSnapshotRecovery(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
	s3 *persistence.S3Client,
	config *server_config.ServerConfig,
) *snapshotRecovery {

	// Match the recipe's regular tables and the workers' temporary-table path.
	store := snapshot_storage.NewBackupSyncStorage(
		&snapshot_config.SnapshotConfig{
			ChunkBlobsTableName:          proto.String("chunk_blobs_v2"),
			ChunkBlobsStoreExternalBlobs: proto.Bool(false),
			ChunkBlobsTableShardCount:    proto.Uint64(1),
			ChunkMapTableShardCount:      proto.Uint64(1),
			S3Bucket:                     proto.String("snapshot"),
		},
		metrics.NewEmptyRegistry(),
		db,
		s3,
		"",
	)
	res, err := db.ExecuteRW(
		ctx,
		fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";

		upsert into config (id, use_backup_s3_fallback)
		values (0ul, true);
	`,
			db.AbsolutePath("snapshot"),
		),
	)
	require.NoError(t, err)
	require.NoError(t, res.Close())

	recoveryID := t.Name() + "_recovery"
	store = store.WithOwnerTaskID(recoveryID)
	id, phase, err := store.AcquireRecovery(ctx, recoveryID, false)
	require.NoError(t, err)
	require.Equal(t, recoveryID, id)
	require.Equal(t, snapshot_storage.SyncCreateTables, phase)
	require.NoError(t, store.CreateTemporaryTables(ctx, id))
	for _, phase := range []uint32{
		snapshot_storage.SyncCreateTables,
		snapshot_storage.SyncCopyChunks,
	} {
		// Normal S3 payloads survive the simulated metadata loss.
		require.NoError(t, store.CompleteRecoveryPhase(ctx, id, phase))
	}

	temporary, err := store.TemporaryStorage(id)
	require.NoError(t, err)
	source := config.GetSnapshotStorageBackupConfig()
	require.NotNil(t, source)
	return &snapshotRecovery{
		id: id, store: store, temporary: temporary,
		source: &backup_config.ReadOnlySnapshotStorageBackupConfig{
			S3Config:    source.S3Config,
			S3Bucket:    source.S3Bucket,
			S3KeyPrefix: source.S3KeyPrefix,
			KekFile:     source.KekFile,
			KekId:       source.KekId,
		},
	}
}

func (r *snapshotRecovery) finish(
	t *testing.T,
	ctx context.Context,
	reader backup.ChunkMetadataReader,
) {

	// Close metadata writes before rebuilding counts from temporary references.
	require.NoError(
		t,
		r.store.CompleteRecoveryPhase(
			ctx,
			r.id,
			snapshot_storage.SyncRestoreMetadata,
		),
	)
	restore := r.temporary.(snapshot_storage.SnapshotsRestoreStorage)
	require.NoError(
		t,
		restore.FinalizeRestoreChunkBlobs(
			ctx,
			1,
			reader.GetChunkMetadata,
		),
	)
	require.NoError(
		t,
		r.store.CompleteRecoveryPhase(
			ctx,
			r.id,
			snapshot_storage.SyncFinalizeReferences,
		),
	)

	// Publish chunk references and maps before making snapshots visible.
	for _, phase := range []uint32{
		snapshot_storage.SyncImportChunks,
		snapshot_storage.SyncImportMaps,
		snapshot_storage.SyncImportSnapshots,
	} {
		var cursor *dataplane_protos.BackupSyncImportCursor
		done := false
		for !done {
			var err error
			cursor, done, err = r.store.ImportBatch(ctx, r.id, phase, 1, cursor)
			require.NoError(t, err)
		}

		require.NoError(t, r.store.CompleteRecoveryPhase(ctx, r.id, phase))
	}

	require.NoError(t, r.store.DisableFallback(ctx, r.id))
	require.NoError(
		t,
		r.store.CompleteRecoveryPhase(
			ctx,
			r.id,
			snapshot_storage.SyncDisableFallback,
		),
	)
	done := false
	for !done {
		var err error
		done, err = r.store.ReleaseDeletionBatch(ctx, r.id, 1)
		require.NoError(t, err)
	}

	require.NoError(
		t,
		r.store.CompleteRecoveryPhase(
			ctx,
			r.id,
			snapshot_storage.SyncReleaseDeletions,
		),
	)
	require.NoError(t, r.store.DropTemporaryTables(ctx, r.id))
	require.NoError(
		t,
		r.store.CompleteRecoveryPhase(
			ctx,
			r.id,
			snapshot_storage.SyncDropTables,
		),
	)
	_, phase, err := r.store.AcquireRecovery(ctx, r.id, false)
	require.NoError(t, err)
	require.Equal(t, snapshot_storage.SyncDone, phase)
}
