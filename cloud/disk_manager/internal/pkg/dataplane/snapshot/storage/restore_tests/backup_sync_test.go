package restoretests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
)

func enableSyncFallback(t *testing.T, f *restoreFixture) {
	res, err := f.db.ExecuteRW(
		f.ctx,
		fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";

			upsert into config (id, use_backup_s3_fallback)
			values (0ul, true);
		`,
			f.db.AbsolutePath(f.config.GetStorageFolder()),
		),
	)
	require.NoError(t, err)
	require.NoError(t, res.Close())
}

func TestBackupSyncImportPreservesDeletionAndResumes(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	enableSyncFallback(t, f)
	sync := storage.NewBackupSyncStorage(
		f.config,
		metrics.NewEmptyRegistry(),
		f.db,
		nil,
		f.config.GetStorageFolder()+"/custom_temporary_root",
	)
	_, phase, err := sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
	require.Equal(t, storage.SyncCreateTables, phase)
	_, _, err = sync.AcquireRecovery(f.ctx, "other", false)
	require.Error(t, err)
	require.NoError(t, sync.CreateTemporaryTables(f.ctx, "owner"))
	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncCreateTables,
	))
	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncCopyChunks,
	))
	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncCopyChunks,
	))
	temporary, err := sync.TemporaryStorage("owner")
	require.NoError(t, err)
	restore := temporary.(storage.RestoreStorage)
	for _, id := range []string{"a-deleted", "b-live", "c-late-deleted"} {
		meta := storage.SnapshotMeta{ID: id, Size: 12, ChunkCount: 3}
		_, err = restore.RestoreSnapshot(
			f.ctx,
			id,
			"restore",
			func(context.Context) (
				storage.SnapshotMeta,
				time.Time,
				error,
			) {
				return meta, time.Unix(1, 0), nil
			},
		)
		require.NoError(t, err)
		require.NoError(
			t,
			restore.WriteRestoreChunkMap(
				f.ctx,
				id,
				"restore",
				[]string{"shared", "", "shared"},
				1,
			),
		)
		require.NoError(t, restore.SnapshotRestored(f.ctx, id, "restore"))
	}

	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncRestoreMetadata,
	))
	masterStorage := temporary.(storage.SnapshotsRestoreStorage)
	require.NoError(t, masterStorage.FinalizeRestoreChunkBlobs(
		f.ctx,
		1,
		func(
			context.Context,
			string,
		) (chunks.ChunkBlob, error) {

			return chunks.ChunkBlob{Checksum: 42}, nil
		},
	))
	_, err = f.storage.DeletingSnapshotOrPostpone(f.ctx, "a-deleted", "delete")
	require.NoError(t, err)
	_, err = f.storage.CreateSnapshot(
		f.ctx,
		storage.SnapshotMeta{ID: "new-live"},
	)
	require.NoError(t, err)
	require.NoError(
		t,
		f.storage.SnapshotCreated(f.ctx, "new-live", 0, 0, 0, nil),
	)
	require.NoError(
		t,
		sync.CompleteRecoveryPhase(f.ctx, "owner", storage.SyncFinalizeReferences),
	)
	for _, phase := range []uint32{
		storage.SyncImportChunks,
		storage.SyncImportMaps,
		storage.SyncImportSnapshots,
	} {
		// Recreate storage between batches, as after a runner restart.
		done := false
		var cursor *protos.BackupSyncImportCursor
		for !done {
			sync = storage.NewBackupSyncStorage(
				f.config,
				metrics.NewEmptyRegistry(),
				f.db,
				nil,
				f.config.GetStorageFolder()+"/custom_temporary_root",
			)
			before := cursor
			cursor, done, err = sync.ImportBatch(f.ctx, "owner", phase, 1, cursor)
			require.NoError(t, err)
			if phase != storage.SyncImportSnapshots {
				// Replay after a lost task-state save is safe.
				replayed, replayDone, replayErr := sync.ImportBatch(
					f.ctx, "owner", phase, 1, before,
				)
				require.NoError(t, replayErr)
				require.Equal(t, cursor, replayed)
				require.Equal(t, done, replayDone)
			}

			require.NoError(t, err)
			if phase == storage.SyncImportSnapshots {
				// A deletion may arrive during snapshot publication.
				_, err = f.storage.DeletingSnapshotOrPostpone(
					f.ctx,
					"c-late-deleted",
					"late-delete",
				)
				require.NoError(t, err)
			}
		}

		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	require.Equal(
		t,
		[]chunkBlob{{chunkID: "shared", refcnt: 3}},
		readChunkBlobsFromYDB(f, "shared"),
	)
	for _, id := range []string{"b-live", "new-live"} {
		_, err = f.storage.CheckSnapshotReady(f.ctx, id)
		require.NoError(t, err)
	}

	for _, id := range []string{"a-deleted", "c-late-deleted"} {
		_, err = f.storage.CheckSnapshotReady(f.ctx, id)
		require.Error(t, err)
	}

	// Neither a retry nor a stale runner may rewrite live reference counts.
	_, _, err = sync.ImportBatch(
		f.ctx, "owner", storage.SyncImportChunks, 1, nil,
	)
	require.Error(t, err)
	require.NoError(t, sync.DisableFallback(f.ctx, "owner"))
	require.NoError(t, sync.DisableFallback(f.ctx, "owner"))
	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncDisableFallback,
	))
	done := false
	for !done {
		done, err = sync.ReleaseDeletionBatch(f.ctx, "owner", 1)
		require.NoError(t, err)
	}

	keys, err := f.storage.GetSnapshotsToDelete(
		f.ctx,
		time.Now().Add(time.Hour),
		10,
	)
	require.NoError(t, err)
	require.Len(t, keys, 2)
	_, err = f.storage.CheckSnapshotReadyOrBackedUp(f.ctx, "absent")
	require.Error(t, err)
	require.NoError(
		t,
		sync.CompleteRecoveryPhase(
			f.ctx, "owner", storage.SyncReleaseDeletions,
		),
	)
	require.NoError(t, sync.DropTemporaryTables(f.ctx, "owner"))
	require.NoError(t, sync.DropTemporaryTables(f.ctx, "owner"))
	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncDropTables,
	))
	_, phase, err = sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
	require.Equal(t, storage.SyncDone, phase)

	// A later recovery requires fallback to be explicitly enabled again.
	_, _, err = sync.AcquireRecovery(f.ctx, "next-owner", false)
	require.Error(t, err)
	enableSyncFallback(t, f)
	_, phase, err = sync.AcquireRecovery(f.ctx, "next-owner", false)
	require.NoError(t, err)
	require.Equal(t, storage.SyncCreateTables, phase)
}

func TestBackupSyncRequiresFallback(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	sync := storage.NewBackupSyncStorage(
		f.config,
		metrics.NewEmptyRegistry(),
		f.db,
		nil,
		f.config.GetStorageFolder()+"/custom_temporary_root",
	)
	_, _, err := sync.AcquireRecovery(f.ctx, "owner", false)
	require.Error(t, err)
	enableSyncFallback(t, f)
	_, _, err = sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
}

func TestBackupSyncSnapshotReplayAfterDeletion(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	enableSyncFallback(t, f)
	sync := storage.NewBackupSyncStorage(
		f.config, metrics.NewEmptyRegistry(), f.db, nil, "",
	)
	_, _, err := sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
	require.NoError(t, sync.CreateTemporaryTables(f.ctx, "owner"))
	temporary, err := sync.TemporaryStorage("owner")
	require.NoError(t, err)
	for _, phase := range []uint32{
		storage.SyncCreateTables, storage.SyncCopyChunks,
	} {
		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	restore := temporary.(storage.RestoreStorage)
	_, err = restore.RestoreSnapshot(
		f.ctx, "snapshot", "restore",
		func(context.Context) (storage.SnapshotMeta, time.Time, error) {
			return storage.SnapshotMeta{ID: "snapshot"}, time.Unix(1, 0), nil
		},
	)
	require.NoError(t, err)
	require.NoError(t, restore.SnapshotRestored(f.ctx, "snapshot", "restore"))
	for _, phase := range []uint32{
		storage.SyncRestoreMetadata,
		storage.SyncFinalizeReferences,
		storage.SyncImportChunks,
		storage.SyncImportMaps,
	} {
		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	_, done, err := sync.ImportBatch(
		f.ctx, "owner", storage.SyncImportSnapshots, 1, nil,
	)
	require.NoError(t, err)
	require.False(t, done)
	_, err = f.storage.DeletingSnapshotOrPostpone(f.ctx, "snapshot", "delete")
	require.NoError(t, err)
	keys, err := f.storage.GetSnapshotsToDelete(
		f.ctx, time.Now().Add(time.Hour), 10,
	)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.NoError(t, f.storage.DeleteSnapshotData(f.ctx, "snapshot"))
	require.NoError(t, f.storage.ClearDeletingSnapshots(f.ctx, keys))

	// The old task-state cursor must not republish a deleted snapshot.
	_, done, err = sync.ImportBatch(
		f.ctx, "owner", storage.SyncImportSnapshots, 1, nil,
	)
	require.NoError(t, err)
	require.True(t, done)
	_, err = f.storage.CheckSnapshotReady(f.ctx, "snapshot")
	require.Error(t, err)
}

func TestBackupSyncContinuationAndWriteFencing(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	enableSyncFallback(t, f)
	sync := storage.NewBackupSyncStorage(
		f.config, metrics.NewEmptyRegistry(), f.db, nil, "",
	)
	_, _, err := sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
	require.NoError(t, sync.CreateTemporaryTables(f.ctx, "owner"))
	for _, phase := range []uint32{
		storage.SyncCreateTables, storage.SyncCopyChunks,
	} {
		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	temporary, err := sync.TemporaryStorage("owner")
	require.NoError(t, err)
	restore := temporary.(storage.RestoreStorage)
	metadata := func(context.Context) (storage.SnapshotMeta, time.Time, error) {
		return storage.SnapshotMeta{
			ID: "snapshot", Size: 1, ChunkCount: 1,
		}, time.Unix(1, 0), nil
	}
	_, err = restore.RestoreSnapshot(f.ctx, "snapshot", "child", metadata)
	require.NoError(t, err)
	require.NoError(t, sync.CompleteRecoveryPhase(
		f.ctx, "owner", storage.SyncRestoreMetadata,
	))
	// Metadata transactions are closed before finalization starts.
	_, err = restore.RestoreSnapshot(f.ctx, "snapshot", "child", metadata)
	require.Error(t, err)
	require.Error(t, restore.WriteRestoreChunkMap(
		f.ctx, "snapshot", "child", []string{"chunk"}, 1,
	))
	require.Error(t, restore.SnapshotRestored(f.ctx, "snapshot", "child"))
	for _, phase := range []uint32{
		storage.SyncFinalizeReferences,
		storage.SyncImportChunks,
		storage.SyncImportMaps,
	} {
		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	// Old import executions cannot overwrite counts after publication begins.
	for _, phase := range []uint32{
		storage.SyncImportChunks, storage.SyncImportMaps,
	} {
		_, _, err = sync.ImportBatch(f.ctx, "owner", phase, 1, nil)
		require.Error(t, err)
	}

	// Starting a different recovery still requires manual cleanup.
	_, _, err = sync.AcquireRecovery(f.ctx, "next", false)
	require.Error(t, err)
	recoveryID, phase, err := sync.AcquireRecovery(f.ctx, "next", true)
	require.NoError(t, err)
	require.Equal(t, "owner", recoveryID)
	require.Equal(t, storage.SyncImportSnapshots, phase)
	// Coordinator writes from the previous owner are fenced.
	oldOwner := sync.WithOwnerTaskID("owner")
	_, _, err = oldOwner.ImportBatch(
		f.ctx,
		recoveryID,
		storage.SyncImportSnapshots,
		1,
		nil,
	)
	require.Error(t, err)
	_, _, err = sync.AcquireRecovery(f.ctx, "third", false)
	require.Error(t, err)
	_, err = restore.RestoreSnapshot(f.ctx, "snapshot", "child", metadata)
	require.Error(t, err)
}

func TestBackupSyncFencesPausedMetadataAndFinalization(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	enableSyncFallback(t, f)
	sync := storage.NewBackupSyncStorage(
		f.config, metrics.NewEmptyRegistry(), f.db, nil, "",
	)
	_, _, err := sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
	require.NoError(t, sync.CreateTemporaryTables(f.ctx, "owner"))
	for _, phase := range []uint32{
		storage.SyncCreateTables, storage.SyncCopyChunks,
	} {
		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	temporary, err := sync.TemporaryStorage("owner")
	require.NoError(t, err)
	restore := temporary.(storage.RestoreStorage)
	meta := storage.SnapshotMeta{ID: "snapshot", Size: 1, ChunkCount: 1}
	_, err = restore.RestoreSnapshot(
		f.ctx, "snapshot", "child",
		func(context.Context) (storage.SnapshotMeta, time.Time, error) {
			return meta, time.Unix(1, 0), nil
		},
	)
	require.NoError(t, err)
	require.NoError(t, restore.WriteRestoreChunkMap(
		f.ctx, "snapshot", "child", []string{"chunk"}, 1,
	))
	require.NoError(t, restore.SnapshotRestored(f.ctx, "snapshot", "child"))
	// Move the phase while an obsolete metadata child is reading S3.
	_, err = restore.RestoreSnapshot(
		f.ctx, "late-snapshot", "late-child",
		func(context.Context) (storage.SnapshotMeta, time.Time, error) {
			require.NoError(t, sync.CompleteRecoveryPhase(
				f.ctx, "owner", storage.SyncRestoreMetadata,
			))
			return storage.SnapshotMeta{ID: "late-snapshot"}, time.Unix(1, 0), nil
		},
	)
	require.Error(t, err)
	// Move the phase while an obsolete finalizer is reading chunk metadata.
	err = temporary.(storage.SnapshotsRestoreStorage).FinalizeRestoreChunkBlobs(
		f.ctx, 1,
		func(context.Context, string) (chunks.ChunkBlob, error) {
			require.NoError(t, sync.CompleteRecoveryPhase(
				f.ctx, "owner", storage.SyncFinalizeReferences,
			))
			return chunks.ChunkBlob{Checksum: 42}, nil
		},
	)
	require.Error(t, err)
}

func TestBackupSyncContinueRequiresUnfinishedRecovery(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	sync := storage.NewBackupSyncStorage(
		f.config, metrics.NewEmptyRegistry(), f.db, nil, "",
	)
	_, _, err := sync.AcquireRecovery(f.ctx, "owner", true)
	require.Error(t, err)
	enableSyncFallback(t, f)
	_, _, err = sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)
	for phase := storage.SyncCreateTables; phase < storage.SyncDone; phase++ {
		require.NoError(t, sync.CompleteRecoveryPhase(f.ctx, "owner", phase))
	}

	_, _, err = sync.AcquireRecovery(f.ctx, "next", true)
	require.Error(t, err)
}

func TestBackupSyncContinuationRequiresImportPhase(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	enableSyncFallback(t, f)
	sync := storage.NewBackupSyncStorage(
		f.config,
		metrics.NewEmptyRegistry(),
		f.db,
		nil,
		"",
	)
	_, _, err := sync.AcquireRecovery(f.ctx, "owner", false)
	require.NoError(t, err)

	// Reject every early phase without transferring recovery ownership.
	for _, phase := range []uint32{
		storage.SyncCreateTables,
		storage.SyncCopyChunks,
		storage.SyncRestoreMetadata,
		storage.SyncFinalizeReferences,
	} {
		_, _, err = sync.AcquireRecovery(f.ctx, "next", true)
		require.ErrorContains(t, err, "SyncImportChunks")
		recoveryID, currentPhase, err := sync.AcquireRecovery(
			f.ctx,
			"owner",
			false,
		)
		require.NoError(t, err)
		require.Equal(t, "owner", recoveryID)
		require.Equal(t, phase, currentPhase)
		require.NoError(t, sync.WithOwnerTaskID("owner").CompleteRecoveryPhase(
			f.ctx,
			"owner",
			phase,
		))
	}

	// The first import phase permits continuation and fences the old owner.
	recoveryID, phase, err := sync.AcquireRecovery(f.ctx, "next", true)
	require.NoError(t, err)
	require.Equal(t, "owner", recoveryID)
	require.Equal(t, storage.SyncImportChunks, phase)
	require.Error(t, sync.WithOwnerTaskID("owner").CompleteRecoveryPhase(
		f.ctx,
		recoveryID,
		phase,
	))
	require.NoError(t, sync.WithOwnerTaskID("next").CompleteRecoveryPhase(
		f.ctx,
		recoveryID,
		phase,
	))
}
