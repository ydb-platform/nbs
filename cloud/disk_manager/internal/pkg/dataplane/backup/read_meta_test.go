package backup

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func TestReadImageMeta(t *testing.T) {
	ctx := context.Background()
	reader := newFakeObjectReader()
	expected := ImageMeta{
		ID:                "image",
		FolderID:          "folder",
		SrcDiskID:         "disk",
		CheckpointID:      "checkpoint",
		SrcImageID:        "source-image",
		SrcSnapshotID:     "source-snapshot",
		CreateTaskID:      "create",
		CreatingAt:        time.Unix(100, 0).UTC(),
		CreatedBy:         "user",
		Size:              123,
		StorageSize:       42,
		EncryptionMode:    1,
		EncryptionKeyHash: []byte("hash"),
	}

	putLoadTestJSON(t, reader, ImageMetaKey("image"), expected)
	actual, err := ReadImageMeta(ctx, reader, "image")
	require.NoError(t, err)
	require.Equal(t, expected, actual)
	require.Equal(t, []string{ImageMetaKey("image")}, reader.requestedKeys)
}

func TestReadSnapshotMeta(t *testing.T) {
	ctx := context.Background()
	reader := newFakeObjectReader()
	expected := SnapshotMeta{
		ID:                "snapshot",
		FolderID:          "folder",
		ZoneID:            "zone",
		DiskID:            "disk",
		CheckpointID:      "checkpoint",
		CreateTaskID:      "create",
		CreatingAt:        time.Unix(100, 0).UTC(),
		CreatedBy:         "user",
		Size:              123,
		StorageSize:       42,
		EncryptionMode:    1,
		EncryptionKeyHash: []byte("hash"),
	}

	key := SnapshotMetaKey("disk", "snapshot")
	putLoadTestJSON(t, reader, key, expected)
	actual, err := ReadSnapshotMeta(ctx, reader, "disk", "snapshot")
	require.NoError(t, err)
	require.Equal(t, expected, actual)
	require.Equal(t, []string{key}, reader.requestedKeys)
}

func TestReadMetadataRejectsInvalidBackup(t *testing.T) {
	for _, tc := range []struct {
		name string
		data string
	}{
		{"malformed", "{"},
		{"empty", "{}"},
		{"null", "null"},
		{"wrong-id", `{"id":"other","disk_id":"disk"}`},
		{"wrong-disk", `{"id":"snapshot","disk_id":"other"}`},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				reader := newFakeObjectReader()
				reader.objects[SnapshotMetaKey("disk", "snapshot")] =
					persistence.S3Object{Data: []byte(tc.data)}
				_, err := ReadSnapshotMeta(
					context.Background(),
					reader,
					"disk",
					"snapshot",
				)
				require.Error(t, err)
				require.True(
					t,
					errors.Is(
						err,
						errors.NewEmptyNonRetriableError(),
					),
				)
			},
		)
	}
}

func TestReadImageMetadataRejectsInvalidBackup(t *testing.T) {
	for _, data := range []string{"{", "{}", "null", `{"id":"other"}`} {
		reader := newFakeObjectReader()
		reader.objects[ImageMetaKey("image")] = persistence.S3Object{
			Data: []byte(data),
		}

		_, err := ReadImageMeta(context.Background(), reader, "image")
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	}
}

func TestReadMetadataPropagatesS3Errors(t *testing.T) {
	for _, expected := range []error{
		errors.NewRetriableErrorf("unavailable"),
		errors.NewSilentNonRetriableErrorf("missing"),
	} {
		reader := newFakeObjectReader()
		reader.errors[ImageMetaKey("image")] = expected
		_, err := ReadImageMeta(context.Background(), reader, "image")
		require.Same(t, expected, err)
		reader.errors[SnapshotMetaKey("disk", "snapshot")] = expected
		_, err = ReadSnapshotMeta(
			context.Background(),
			reader,
			"disk",
			"snapshot",
		)
		require.Same(t, expected, err)
	}
}

func TestReadMetadataRejectsEmptyIDs(t *testing.T) {
	ctx := context.Background()
	reader := newFakeObjectReader()
	_, err := ReadImageMeta(ctx, reader, "")
	require.Error(t, err)
	_, err = ReadSnapshotMeta(ctx, reader, "", "snapshot")
	require.Error(t, err)
	_, err = ReadSnapshotMeta(ctx, reader, "disk", "")
	require.Error(t, err)
	require.Empty(t, reader.requestedKeys)
}
