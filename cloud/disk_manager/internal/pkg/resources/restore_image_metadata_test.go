package resources

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func restoredImageTestMeta() ImageMeta {
	return ImageMeta{
		ID:                "image",
		FolderID:          "backed",
		SrcDiskID:         "disk",
		SrcImageID:        "image",
		SrcSnapshotID:     "snapshot",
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

func TestRestoreImagesMetadataBatchAndIdempotency(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	first := restoredImageTestMeta()
	second := restoredImageTestMeta()
	second.ID = "other"
	second.Encryption = nil
	metadata := []ImageMeta{first, second}

	require.NoError(t, storage.RestoreImagesMetadata(ctx, metadata))
	require.NoError(t, storage.RestoreImagesMetadata(ctx, metadata))
	for _, expected := range metadata {
		actual, err := storage.GetImageMeta(ctx, expected.ID)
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

	ids, err := storage.ListImageIDs(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{first.ID, second.ID}, ids)
	queued, err := storage.ListImagesToBackup(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, queued)
}

func TestRestoreImagesMetadataUpsertsWithoutComparison(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	meta := restoredImageTestMeta()
	require.NoError(
		t,
		storage.RestoreImagesMetadata(
			ctx,
			[]ImageMeta{meta},
		),
	)
	meta.FolderID = "changed"
	meta.Size++
	require.NoError(
		t,
		storage.RestoreImagesMetadata(
			ctx,
			[]ImageMeta{meta},
		),
	)
	actual, err := storage.GetImageMeta(ctx, meta.ID)
	require.NoError(t, err)
	require.NotNil(t, actual)
	actual.CreatingAt = actual.CreatingAt.UTC()
	require.Equal(t, &meta, actual)
}

func TestListImageIDsIncludesFutureAndDeletingRows(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	meta := restoredImageTestMeta()
	future := meta
	future.ID = "future"
	future.CreatingAt = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	noTime := meta
	noTime.ID = "no-time"
	noTime.CreatingAt = time.Time{}
	require.NoError(
		t,
		storage.RestoreImagesMetadata(
			ctx,
			[]ImageMeta{meta, future, noTime},
		),
	)
	_, err = storage.DeleteImage(ctx, meta.ID, "delete", time.Now())
	require.NoError(t, err)
	ids, err := storage.ListImageIDs(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{meta.ID, future.ID, noTime.ID}, ids)
}

func TestRestoreImagesMetadataRejectsInvalidBatchBeforeWrite(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	require.NoError(t, storage.RestoreImagesMetadata(ctx, nil))
	valid := restoredImageTestMeta()
	invalid := valid
	invalid.ID = ""
	require.Error(
		t,
		storage.RestoreImagesMetadata(
			ctx,
			[]ImageMeta{valid, invalid},
		),
	)
	ids, err := storage.ListImageIDs(ctx)
	require.NoError(t, err)
	require.Empty(t, ids)
}
