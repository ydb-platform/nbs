package resources

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func restoredSnapshotTestMeta() SnapshotMeta {
	return SnapshotMeta{
		BlockSize:         4096,
		ID:                "snapshot",
		FolderID:          "backed",
		Disk:              &types.Disk{DiskId: "disk", ZoneId: "zone"},
		CheckpointID:      "checkpoint",
		CreateTaskID:      "create",
		CreatingAt:        time.Unix(100, 0).UTC(),
		CreatedBy:         "user",
		UseDataplaneTasks: true,
		Ready:             true,
		BackupCompleted:   true,
		Size:              123,
		StorageSize:       42,
		Encryption: &types.EncryptionDesc{
			Mode: types.EncryptionMode(1),
			Key:  &types.EncryptionDesc_KeyHash{KeyHash: []byte("hash")},
		},
	}
}

func TestRestoreSnapshotsMetadataBatchAndIdempotency(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	first := restoredSnapshotTestMeta()
	second := restoredSnapshotTestMeta()
	second.ID = "other"
	second.Encryption = nil
	metadata := []SnapshotMeta{first, second}

	require.NoError(t, storage.RestoreSnapshotsMetadata(ctx, metadata))
	require.NoError(t, storage.RestoreSnapshotsMetadata(ctx, metadata))
	for _, expected := range metadata {
		actual, err := storage.GetSnapshotMeta(ctx, expected.ID)
		require.NoError(t, err)
		require.NotNil(t, actual)
		actual.CreatingAt = actual.CreatingAt.UTC()
		// Storage always represents no encryption with an empty descriptor.
		if expected.Encryption == nil {
			expected.Encryption = actual.Encryption
			require.Equal(
				t,
				types.EncryptionMode_NO_ENCRYPTION,
				actual.Encryption.Mode,
			)
		}

		require.Equal(t, &expected, actual)
	}

	ids, err := storage.ListSnapshotIDs(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{first.ID, second.ID}, ids)
	queued, err := storage.ListSnapshotsToBackup(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, queued)
}

func TestRestoreSnapshotsMetadataUpsertsWithoutComparison(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	meta := restoredSnapshotTestMeta()
	require.NoError(
		t,
		storage.RestoreSnapshotsMetadata(
			ctx,
			[]SnapshotMeta{meta},
		),
	)
	meta.FolderID = "changed"
	meta.Size++
	require.NoError(
		t,
		storage.RestoreSnapshotsMetadata(
			ctx,
			[]SnapshotMeta{meta},
		),
	)
	actual, err := storage.GetSnapshotMeta(ctx, meta.ID)
	require.NoError(t, err)
	require.NotNil(t, actual)
	actual.CreatingAt = actual.CreatingAt.UTC()
	require.Equal(t, &meta, actual)
}

func TestListSnapshotIDsIncludesFutureAndDeletingRows(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	meta := restoredSnapshotTestMeta()
	future := meta
	future.ID = "future"
	future.CreatingAt = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	noTime := meta
	noTime.ID = "no-time"
	noTime.CreatingAt = time.Time{}
	require.NoError(
		t,
		storage.RestoreSnapshotsMetadata(
			ctx,
			[]SnapshotMeta{meta, future, noTime},
		),
	)
	_, err = storage.DeleteSnapshot(ctx, meta.ID, "delete", time.Now())
	require.NoError(t, err)
	ids, err := storage.ListSnapshotIDs(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{meta.ID, future.ID, noTime.ID}, ids)
}

func TestRestoreSnapshotsMetadataRejectsInvalidBatchBeforeWrite(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	require.NoError(t, storage.RestoreSnapshotsMetadata(ctx, nil))
	valid := restoredSnapshotTestMeta()
	invalid := valid
	invalid.ID = ""
	require.Error(
		t,
		storage.RestoreSnapshotsMetadata(
			ctx,
			[]SnapshotMeta{valid, invalid},
		),
	)
	ids, err := storage.ListSnapshotIDs(ctx)
	require.NoError(t, err)
	require.Empty(t, ids)
}
