package restoretests

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

func runPostponedQuery(f *restoreFixture, query string) {
	res, err := f.db.ExecuteRW(f.ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		%s
	`, f.db.AbsolutePath(f.config.GetStorageFolder()), query,
	),
	)
	require.NoError(f.t, err)
	require.NoError(f.t, res.Close())
}

func readDeletingKey(
	f *restoreFixture,
	snapshotID string,
) *storage_protos.DeletingSnapshotKey {

	res, err := f.db.ExecuteRO(f.ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $id as Utf8;
		select deleting_at from deleting where snapshot_id = $id;
	`, f.db.AbsolutePath(f.config.GetStorageFolder()),
	),
		persistence.ValueParam("$id", persistence.UTF8Value(snapshotID)),
	)
	require.NoError(f.t, err)
	defer res.Close()

	var keys []*storage_protos.DeletingSnapshotKey
	for res.NextResultSet(f.ctx) {
		for res.NextRow() {
			var at time.Time
			require.NoError(f.t, res.ScanNamed(
				persistence.OptionalWithDefault("deleting_at", &at),
			),
			)
			keys = append(keys, &storage_protos.DeletingSnapshotKey{
				SnapshotId: snapshotID,
				DeletingAt: timestamppb.New(at),
			},
			)
		}
	}

	require.NoError(f.t, res.Err())
	require.Len(f.t, keys, 1)
	return keys[0]
}

func TestDeletingSnapshotOrPostpone(t *testing.T) {
	for _, configuration := range []string{
		"missing", "disabled", "enabled", "null", "other row",
	} {
		t.Run(configuration, func(t *testing.T) {
			f := createRestoreFixture(t)
			defer f.teardown()
			if configuration != "missing" {
				value, id := "false", "0ul"
				switch configuration {
				case "enabled":
					value = "true"
				case "null":
					value = "NULL"
				case "other row":
					value, id = "true", "1ul"
				}

				runPostponedQuery(f, fmt.Sprintf(`upsert into config
					(id, use_backup_s3_fallback) values (%s, %s);`, id, value,
				),
				)
			}

			meta, err := f.storage.DeletingSnapshotOrPostpone(
				f.ctx, "snapshot", "delete",
			)
			require.NoError(t, err)
			require.NotNil(t, meta)
			require.Equal(t, "snapshot", meta.ID)
			require.False(t, meta.Ready)
			key := readDeletingKey(f, "snapshot")
			require.False(t, key.DeletingAt.AsTime().IsZero())
			_, err = f.storage.CheckSnapshotReady(f.ctx, "snapshot")
			require.ErrorContains(t, err, "not ready")
			keys, err := f.storage.GetSnapshotsToDelete(
				f.ctx, time.Now().Add(time.Hour), 10,
			)
			require.NoError(t, err)
			if configuration == "enabled" {
				require.Empty(t, keys)
			} else {
				require.Len(t, keys, 1)
			}
		},
		)
	}
}

func TestPostponedDeletionIsNotCollectedUntilReleased(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	runPostponedQuery(f, `upsert into config
		(id, use_backup_s3_fallback) values (0ul, true);`,
	)
	_, err := f.storage.DeletingSnapshotOrPostpone(
		f.ctx, "postponed", "delete",
	)
	require.NoError(t, err)
	key := readDeletingKey(f, "postponed")
	for i := 0; i < 2; i++ {
		meta, err := f.storage.DeletingSnapshotOrPostpone(
			f.ctx, "postponed", "retry",
		)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, key, readDeletingKey(f, "postponed"))
		chunkCount, err := f.storage.GetDataChunkCount(f.ctx, "postponed")
		require.NoError(t, err)
		require.Zero(t, chunkCount)
	}

	// An older postponed row must not starve ordinary collection at limit 1.
	_, err = f.storage.DeletingSnapshot(f.ctx, "ordinary", "delete")
	require.NoError(t, err)
	keys, err := f.storage.GetSnapshotsToDelete(
		f.ctx, time.Now().Add(time.Hour), 1,
	)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Equal(t, "ordinary", keys[0].SnapshotId)
	require.NoError(t, f.storage.DeleteSnapshotData(f.ctx, "ordinary"))
	require.NoError(t, f.storage.ClearDeletingSnapshots(f.ctx, keys))
	meta, err := f.storage.GetSnapshotMeta(f.ctx, "postponed")
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Equal(t, key, readDeletingKey(f, "postponed"))
	keys, err = f.storage.GetSnapshotsToDelete(
		f.ctx, time.Now().Add(time.Hour), 10,
	)
	require.NoError(t, err)
	require.Empty(t, keys)

	// The future worker releases collection at the recovery cutover.
	runPostponedQuery(f, `delete from postponed_deleting
		where snapshot_id = "postponed";
		upsert into config (id, use_backup_s3_fallback) values (0ul, false);`,
	)
	keys, err = f.storage.GetSnapshotsToDelete(
		f.ctx, time.Now().Add(time.Hour), 1,
	)
	require.NoError(t, err)
	require.Equal(t, []*storage_protos.DeletingSnapshotKey{key}, keys)
	require.NoError(t, f.storage.DeleteSnapshotData(f.ctx, "postponed"))
	require.NoError(t, f.storage.ClearDeletingSnapshots(f.ctx, keys))
	meta, err = f.storage.GetSnapshotMeta(f.ctx, "postponed")
	require.NoError(t, err)
	require.Nil(t, meta)
}

func TestOrdinaryDeletionStillRemovesChunkReferences(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	runPostponedQuery(f, `upsert into config
		(id, use_backup_s3_fallback) values (0ul, true);`,
	)
	_, err := f.storage.CreateSnapshot(
		f.ctx, storage.SnapshotMeta{ID: "ordinary"},
	)
	require.NoError(t, err)
	chunkID, err := f.storage.WriteChunk(
		f.ctx, "create", "ordinary", common.Chunk{Data: []byte("payload")},
		false,
	)
	require.NoError(t, err)
	require.Len(t, readChunkBlobsFromYDB(f, chunkID), 1)
	_, err = f.storage.DeletingSnapshotOrPostpone(f.ctx, "ordinary", "delete")
	require.NoError(t, err)
	keys, err := f.storage.GetSnapshotsToDelete(
		f.ctx, time.Now().Add(time.Hour), 10,
	)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.NoError(t, f.storage.DeleteSnapshotData(f.ctx, "ordinary"))
	require.Empty(t, readChunkBlobsFromYDB(f, chunkID))
	require.NoError(t, f.storage.ClearDeletingSnapshots(f.ctx, keys))
}

func TestDeletingSnapshotOrPostponeExistingSnapshot(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	runPostponedQuery(f, `upsert into config
		(id, use_backup_s3_fallback) values (0ul, true);`,
	)
	_, err := f.storage.CreateSnapshot(f.ctx, storage.SnapshotMeta{ID: "snapshot"})
	require.NoError(t, err)
	meta, err := f.storage.DeletingSnapshotOrPostpone(
		f.ctx, "snapshot", "delete",
	)
	require.NoError(t, err)
	require.NotNil(t, meta)
	keys, err := f.storage.GetSnapshotsToDelete(
		f.ctx, time.Now().Add(time.Hour), 10,
	)
	require.NoError(t, err)
	require.Len(t, keys, 1)
}

func TestDeletingSnapshotOrPostponeDatabaseError(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	require.NoError(t, f.db.DropTable(
		f.ctx, f.config.GetStorageFolder(), "config",
	),
	)
	meta, err := f.storage.DeletingSnapshotOrPostpone(
		f.ctx, "snapshot", "delete",
	)
	require.Error(t, err)
	require.Nil(t, meta)
	stored, err := f.storage.GetSnapshotMeta(f.ctx, "snapshot")
	require.NoError(t, err)
	require.Nil(t, stored)
}

func TestPostponedDeletionRollsBackOnQueueFailure(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	runPostponedQuery(f, `upsert into config
		(id, use_backup_s3_fallback) values (0ul, true);`,
	)
	require.NoError(t, f.db.DropTable(
		f.ctx, f.config.GetStorageFolder(), "deleting",
	),
	)
	_, err := f.storage.DeletingSnapshotOrPostpone(
		f.ctx, "snapshot", "delete",
	)
	require.Error(t, err)
	meta, err := f.storage.GetSnapshotMeta(f.ctx, "snapshot")
	require.NoError(t, err)
	require.Nil(t, meta)
	res, err := f.db.ExecuteRO(f.ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		select snapshot_id from postponed_deleting;
	`, f.db.AbsolutePath(f.config.GetStorageFolder()),
	),
	)
	require.NoError(t, err)
	defer res.Close()
	require.True(t, res.NextResultSet(f.ctx))
	require.False(t, res.NextRow())
	require.NoError(t, res.Err())
}
