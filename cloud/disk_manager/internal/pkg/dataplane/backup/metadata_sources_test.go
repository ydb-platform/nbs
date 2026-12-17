package backup

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type metadataTestReader struct {
	*fakeObjectReader
}

func (r *metadataTestReader) ListImageMetadata(
	context.Context,
) ([]string, error) {

	return nil, nil
}

func (r *metadataTestReader) ListSnapshotMetadata(
	context.Context,
) ([]resources.SnapshotBackupID, error) {

	return nil, nil
}

func TestReadImageMetaFromBackups(t *testing.T) {
	ctx := restoreMetadataTestContext()
	first := &metadataTestReader{fakeObjectReader: newFakeObjectReader()}
	second := &metadataTestReader{fakeObjectReader: newFakeObjectReader()}
	// Prefer the first configured backup when both copies can be read.
	putLoadTestJSON(
		t,
		first.fakeObjectReader,
		ImageMetaKey("duplicate"),
		ImageMeta{ID: "duplicate", FolderID: "first"},
	)
	putLoadTestJSON(
		t,
		second.fakeObjectReader,
		ImageMetaKey("duplicate"),
		ImageMeta{ID: "duplicate", FolderID: "second"},
	)
	meta, err := ReadImageMetaFromBackups(
		ctx,
		[]ImageMetadataReader{
			first,
			second,
		},
		"duplicate",
	)
	require.NoError(t, err)
	require.Equal(t, "first", meta.FolderID)
	require.Empty(t, second.requestedKeys)
	first.errors[ImageMetaKey("duplicate")] =
		errors.NewRetriableErrorf("unavailable")
	meta, err = ReadImageMetaFromBackups(
		ctx,
		[]ImageMetadataReader{
			first,
			second,
		},
		"duplicate",
	)
	require.NoError(t, err)
	require.Equal(t, "second", meta.FolderID)
	require.Equal(t, []string{ImageMetaKey("duplicate")}, second.requestedKeys)
	second.errors[ImageMetaKey("duplicate")] = errors.NewRetriableErrorf(
		"unavailable",
	)
	_, err = ReadImageMetaFromBackups(
		ctx,
		[]ImageMetadataReader{first, second},
		"duplicate",
	)
	require.Error(t, err)
	require.True(t, errors.CanRetry(err))
}

func TestReadSnapshotMetaFromBackups(t *testing.T) {
	ctx := restoreMetadataTestContext()
	first := &metadataTestReader{fakeObjectReader: newFakeObjectReader()}
	second := &metadataTestReader{fakeObjectReader: newFakeObjectReader()}
	key := SnapshotMetaKey("disk", "snapshot")
	putLoadTestJSON(
		t,
		first.fakeObjectReader,
		key,
		SnapshotMeta{ID: "snapshot", DiskID: "disk", FolderID: "first"},
	)
	putLoadTestJSON(
		t,
		second.fakeObjectReader,
		key,
		SnapshotMeta{ID: "snapshot", DiskID: "disk", FolderID: "second"},
	)
	readers := []SnapshotMetadataReader{first, second}
	meta, err := ReadSnapshotMetaFromBackups(ctx, readers, "disk", "snapshot")
	require.NoError(t, err)
	require.Equal(t, "first", meta.FolderID)
	require.Empty(t, second.requestedKeys)
	first.errors[key] = errors.NewRetriableErrorf("unavailable")
	meta, err = ReadSnapshotMetaFromBackups(ctx, readers, "disk", "snapshot")
	require.NoError(t, err)
	require.Equal(t, "second", meta.FolderID)
	require.Equal(t, []string{key}, second.requestedKeys)
	second.errors[key] = errors.NewRetriableErrorf("unavailable")
	_, err = ReadSnapshotMetaFromBackups(ctx, readers, "disk", "snapshot")
	require.Error(t, err)
	require.True(t, errors.CanRetry(err))
}
