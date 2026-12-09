package backup

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

func putLoadTestJSON(t *testing.T, r *fakeObjectReader, key string, meta any) {
	data, err := json.Marshal(meta)
	require.NoError(t, err)
	r.objects[key] = persistence.S3Object{Data: data}
}

// Puts the chunk map of "snapshot", which names the key of its meta.
func putLoadTestMap(
	t *testing.T,
	r *fakeObjectReader,
	metaKey string,
	ids []string,
) {

	data, err := proto.Marshal(&protos.BackupChunkMap{ChunkIds: ids})
	require.NoError(t, err)
	r.objects[ChunkMapKey("snapshot")] = persistence.S3Object{
		Data:     data,
		Metadata: map[string]*string{MetaKeyMetadataKey: &metaKey},
	}
}

func TestLoadBackupPreservesMetadataAndOriginalBytes(t *testing.T) {
	for _, kind := range []protos.BackupSourceKind{
		protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE,
	} {
		t.Run(
			kind.String(),
			func(t *testing.T) {
				r := newFakeObjectReader()
				key := SnapshotMetaKey("disk", "snapshot")
				meta := SnapshotMeta{
					ID:          "snapshot",
					DiskID:      "disk",
					FolderID:    "folder",
					Size:        3 * ChunkSize,
					StorageSize: ChunkSize,
					EncryptionMode: uint32(
						types.EncryptionMode_ENCRYPTION_AES_XTS,
					),
					EncryptionKeyHash: []byte{1, 2, 3},
				}

				if kind == protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE {
					key = ImageMetaKey("snapshot")
				}

				// The common JSON fields have the same encoding for images.
				putLoadTestJSON(t, r, key, meta)
				ids := []string{"base-chunk", "", "incremental-chunk"}
				putLoadTestMap(t, r, key, ids)
				loaded, err := Load(
					newTestContext(),
					r,
					LoadOptions{
						Kind:             kind,
						ID:               "snapshot",
						DiskID:           "disk",
						ExpectedFolderID: "folder",
					},
				)

				require.NoError(t, err)
				require.Equal(t, ids, loaded.ChunkIDs)
				require.Equal(t, meta.Size, loaded.Meta.Size)
				require.Equal(t, meta.StorageSize, loaded.Meta.StorageSize)
				require.Equal(
					t,
					meta.EncryptionMode,
					loaded.Meta.EncryptionMode,
				)
				require.Equal(
					t,
					meta.EncryptionKeyHash,
					loaded.Meta.EncryptionKeyHash,
				)
				require.Equal(t, r.objects[key].Data, loaded.MetaData)
				require.Equal(
					t,
					r.objects[ChunkMapKey("snapshot")].Data,
					loaded.ChunkMapData,
				)
				require.Equal(
					t,
					[]string{ChunkMapKey("snapshot"), key},
					r.requestedKeys,
				)
			},
		)
	}
}

func TestLoadBackupValidation(t *testing.T) {
	kind := protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT
	for _, tc := range []struct {
		name   string
		change func(*SnapshotMeta, *LoadOptions)
	}{
		{
			"empty id",
			func(m *SnapshotMeta, o *LoadOptions) {
				o.ID = ""
			},
		},

		{
			"other disk expected",
			func(m *SnapshotMeta, o *LoadOptions) {
				o.DiskID = "other"
			},
		},

		{
			"unknown kind",
			func(m *SnapshotMeta, o *LoadOptions) {
				o.Kind = 0
			},
		},

		{
			"wrong id",
			func(m *SnapshotMeta, o *LoadOptions) {
				m.ID = "other"
			},
		},

		{"wrong disk", func(m *SnapshotMeta, o *LoadOptions) {
			m.DiskID = "other"
		}},

		{"wrong folder", func(m *SnapshotMeta, o *LoadOptions) {
			m.FolderID = "other"
		}},

		{
			"zero size",
			func(m *SnapshotMeta, o *LoadOptions) {
				m.Size = 0
			},
		},

		{
			"unaligned size",
			func(m *SnapshotMeta, o *LoadOptions) {
				m.Size++
			},
		},

		{"too many chunks", func(m *SnapshotMeta, o *LoadOptions) {
			m.Size = (math.MaxUint32 + 1) * ChunkSize
		}},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				meta := SnapshotMeta{
					ID: "snapshot", DiskID: "disk",
					FolderID: "folder", Size: ChunkSize,
				}

				options := LoadOptions{
					Kind:             kind,
					ID:               "snapshot",
					DiskID:           "disk",
					ExpectedFolderID: "folder",
				}

				tc.change(&meta, &options)
				r := newFakeObjectReader()
				key := SnapshotMetaKey("disk", "snapshot")
				putLoadTestJSON(t, r, key, meta)
				putLoadTestMap(t, r, key, []string{""})
				_, err := Load(newTestContext(), r, options)
				require.Error(t, err)
				require.True(
					t,
					errors.Is(err, errors.NewEmptyNonRetriableError()),
				)
			},
		)
	}
}

func TestLoadBackupMissingAndInvalidObjects(t *testing.T) {
	kind := protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT
	metaKey := SnapshotMetaKey("disk", "snapshot")
	mapKey := ChunkMapKey("snapshot")
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *fakeObjectReader)
	}{
		{"missing metadata", func(t *testing.T, r *fakeObjectReader) {
			delete(r.objects, metaKey)
		}},

		{"malformed metadata", func(t *testing.T, r *fakeObjectReader) {
			r.objects[metaKey] = persistence.S3Object{Data: []byte("{")}
		}},

		{"missing map", func(t *testing.T, r *fakeObjectReader) {
			delete(r.objects, mapKey)
		}},

		{"malformed map", func(t *testing.T, r *fakeObjectReader) {
			r.objects[mapKey] = persistence.S3Object{Data: []byte{0xff}}
		}},

		{"short map", func(t *testing.T, r *fakeObjectReader) {
			putLoadTestMap(t, r, metaKey, nil)
		}},

		{"long map", func(t *testing.T, r *fakeObjectReader) {
			putLoadTestMap(t, r, metaKey, []string{"", ""})
		}},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				r := newFakeObjectReader()
				putLoadTestJSON(
					t,
					r,
					metaKey,
					SnapshotMeta{
						ID: "snapshot", DiskID: "disk", Size: ChunkSize,
					},
				)

				putLoadTestMap(t, r, metaKey, []string{""})
				tc.change(t, r)
				_, err := Load(
					newTestContext(),
					r,
					LoadOptions{
						Kind:   kind,
						ID:     "snapshot",
						DiskID: "disk",
					},
				)

				require.Error(t, err)
			},
		)
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestCheckSnapshotMeta(t *testing.T) {
	ctx := context.Background()
	r := newFakeObjectReader()
	key := SnapshotMetaKey("disk", "snapshot")

	// No meta: the backup is not complete.
	err := CheckSnapshotMeta(ctx, r, "disk", "snapshot")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// A meta of another snapshot under the key.
	r.objects[key] = persistence.S3Object{Data: []byte(`{"id": "other"}`)}
	err = CheckSnapshotMeta(ctx, r, "disk", "snapshot")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// Not a meta.
	r.objects[key] = persistence.S3Object{Data: []byte("garbage")}
	err = CheckSnapshotMeta(ctx, r, "disk", "snapshot")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	r.objects[key] = persistence.S3Object{Data: []byte(`{"id": "snapshot"}`)}
	require.NoError(t, CheckSnapshotMeta(ctx, r, "disk", "snapshot"))
}

func TestCheckImageMeta(t *testing.T) {
	ctx := context.Background()
	r := newFakeObjectReader()

	err := CheckImageMeta(ctx, r, "image")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	r.objects[ImageMetaKey("image")] = persistence.S3Object{
		Data: []byte(`{"id": "image"}`),
	}
	require.NoError(t, CheckImageMeta(ctx, r, "image"))
}

func TestLoadBackupFindsMetaByChunkMap(t *testing.T) {
	r := newFakeObjectReader()
	key := SnapshotMetaKey("disk", "snapshot")
	putLoadTestJSON(t, r, key, SnapshotMeta{
		ID: "snapshot", DiskID: "disk", FolderID: "folder",
		Size: ChunkSize, BlockSize: 4096,
	})
	putLoadTestMap(t, r, key, []string{""})
	loaded, err := Load(newTestContext(), r, LoadOptions{
		Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		ID:   "snapshot", ExpectedFolderID: "folder",
	})
	require.NoError(t, err)
	require.Equal(t, "disk", loaded.Meta.DiskID)
	require.Equal(t, []string{ChunkMapKey("snapshot"), key}, r.requestedKeys)
}

// A backup that does not exist or is still being copied has no chunk map.
func TestLoadBackupWithoutChunkMap(t *testing.T) {
	r := newFakeObjectReader()
	_, err := Load(newTestContext(), r, LoadOptions{
		Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		ID:   "snapshot",
	})
	require.ErrorContains(t, err, "is not complete or does not exist")
	require.ErrorContains(t, err, ChunkMapKey("snapshot"))
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.True(t, errors.IsSilent(err))
}

// A chunk map that names no key of the meta is not read further.
func TestLoadBackupRejectsChunkMapWithoutMetaKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metadata map[string]*string
	}{
		{name: "no metadata"},
		{name: "nil value", metadata: map[string]*string{MetaKeyMetadataKey: nil}},
		{name: "empty value", metadata: map[string]*string{
			MetaKeyMetadataKey: proto.String(""),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newFakeObjectReader()
			putLoadTestMap(t, r, "", []string{""})
			key := ChunkMapKey("snapshot")
			object := r.objects[key]
			object.Metadata = tc.metadata
			r.objects[key] = object
			_, err := Load(newTestContext(), r, LoadOptions{
				Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
				ID:   "snapshot",
			})
			require.ErrorContains(t, err, "does not name the key of the meta")
			require.ErrorContains(t, err, key)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
			require.Equal(t, []string{key}, r.requestedKeys)
		})
	}
}

// A snapshot is not read as an image, nor an image as a snapshot.
func TestLoadBackupRejectsBackupOfOtherKind(t *testing.T) {
	r := newFakeObjectReader()
	putLoadTestMap(t, r, SnapshotMetaKey("disk", "snapshot"), []string{""})
	_, err := Load(newTestContext(), r, LoadOptions{
		Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE,
		ID:   "snapshot",
	})
	require.ErrorContains(t, err, "is not a backup of an image")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.Equal(t, []string{ChunkMapKey("snapshot")}, r.requestedKeys)

	r = newFakeObjectReader()
	putLoadTestMap(t, r, ImageMetaKey("snapshot"), []string{""})
	_, err = Load(newTestContext(), r, LoadOptions{
		Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		ID:   "snapshot",
	})
	require.ErrorContains(t, err, "is a backup of an image")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.Equal(t, []string{ChunkMapKey("snapshot")}, r.requestedKeys)
}

// The meta that the chunk map names must be the meta of this very snapshot.
func TestLoadBackupRejectsMetaOfOtherSnapshot(t *testing.T) {
	r := newFakeObjectReader()
	key := SnapshotMetaKey("disk", "other")
	putLoadTestJSON(t, r, key, SnapshotMeta{
		ID: "other", DiskID: "disk", Size: ChunkSize,
	})
	putLoadTestMap(t, r, key, []string{""})
	_, err := Load(newTestContext(), r, LoadOptions{
		Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		ID:   "snapshot",
	})
	require.ErrorContains(t, err, "has disk id")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestLoadBackupMissingDiskIDInCompletionMetadata(t *testing.T) {
	r := newFakeObjectReader()
	key := SnapshotMetaKey("disk", "snapshot")
	putLoadTestJSON(t, r, key, SnapshotMeta{ID: "snapshot", Size: ChunkSize})
	putLoadTestMap(t, r, key, []string{""})
	_, err := Load(newTestContext(), r, LoadOptions{
		Kind: protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		ID:   "snapshot",
	})
	require.ErrorContains(t, err, "disk_id not found in backup metadata")
	require.ErrorContains(t, err, key)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}
