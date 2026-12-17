package backup

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func TestSnapshotMetaJSON(t *testing.T) {
	creatingAt := time.Date(2026, 8, 31, 10, 0, 0, 0, time.UTC)

	meta, err := NewSnapshotMeta(resources.SnapshotMeta{
		ID:           "snap-1",
		FolderID:     "folder-1",
		Disk:         &types.Disk{ZoneId: "zone-a", DiskId: "disk-1"},
		CheckpointID: "cp-1",
		CreateTaskID: "task-42",
		CreatingAt:   creatingAt,
		CreatedBy:    "user-1",
		Size:         8192,
		StorageSize:  4096,
		Encryption: &types.EncryptionDesc{
			Mode: types.EncryptionMode_ENCRYPTION_AES_XTS,
			Key:  &types.EncryptionDesc_KeyHash{KeyHash: []byte("hash")},
		},
	})
	require.NoError(t, err)

	data, err := json.Marshal(meta)
	require.NoError(t, err)

	require.JSONEq(t, `{
		"id": "snap-1",
		"folder_id": "folder-1",
		"zone_id": "zone-a",
		"disk_id": "disk-1",
		"checkpoint_id": "cp-1",
		"create_task_id": "task-42",
		"creating_at": "2026-08-31T10:00:00Z",
		"created_by": "user-1",
		"size": 8192,
		"storage_size": 4096,
		"encryption_mode": 1,
		"encryption_keyhash": "aGFzaA=="
	}`, string(data))

	var parsed SnapshotMeta
	require.NoError(t, json.Unmarshal(data, &parsed))
	require.Equal(t, meta, parsed)
}

func TestImageMetaJSON(t *testing.T) {
	creatingAt := time.Date(2026, 8, 31, 10, 0, 0, 0, time.UTC)

	meta, err := NewImageMeta(resources.ImageMeta{
		ID:            "image-1",
		FolderID:      "folder-1",
		SrcDiskID:     "disk-1",
		CheckpointID:  "cp-1",
		SrcImageID:    "image-0",
		SrcSnapshotID: "snap-1",
		CreateTaskID:  "task-42",
		CreatingAt:    creatingAt,
		CreatedBy:     "user-1",
		Size:          8192,
		StorageSize:   4096,
	})
	require.NoError(t, err)

	data, err := json.Marshal(meta)
	require.NoError(t, err)

	require.JSONEq(t, `{
		"id": "image-1",
		"folder_id": "folder-1",
		"src_disk_id": "disk-1",
		"checkpoint_id": "cp-1",
		"src_image_id": "image-0",
		"src_snapshot_id": "snap-1",
		"create_task_id": "task-42",
		"creating_at": "2026-08-31T10:00:00Z",
		"created_by": "user-1",
		"size": 8192,
		"storage_size": 4096,
		"encryption_mode": 0,
		"encryption_keyhash": null
	}`, string(data))

	var parsed ImageMeta
	require.NoError(t, json.Unmarshal(data, &parsed))
	require.Equal(t, meta, parsed)
}

func TestRestoredMetadataRoundTrip(t *testing.T) {
	for _, mode := range []types.EncryptionMode{
		types.EncryptionMode_NO_ENCRYPTION,
		types.EncryptionMode_ENCRYPTION_AES_XTS,
	} {
		image := ImageMeta{
			ID: "image", FolderID: "folder", SrcDiskID: "disk",
			SrcImageID: "source-image", SrcSnapshotID: "source-snapshot",
			CheckpointID: "checkpoint", CreateTaskID: "create",
			CreatingAt: time.Unix(100, 0).UTC(), CreatedBy: "user",
			Size: 123, StorageSize: 42, EncryptionMode: uint32(mode),
		}
		snapshot := SnapshotMeta{
			BlockSize: 4096,
			ID:        "snapshot", FolderID: "folder", ZoneID: "zone", DiskID: "disk",
			CheckpointID: "checkpoint", CreateTaskID: "create",
			CreatingAt: image.CreatingAt, CreatedBy: "user",
			Size: 123, StorageSize: 42, EncryptionMode: uint32(mode),
		}
		if mode != types.EncryptionMode_NO_ENCRYPTION {
			image.EncryptionKeyHash = []byte("hash")
			snapshot.EncryptionKeyHash = []byte("hash")
		}

		restoredImage := image.ToImageMeta()
		require.True(t, restoredImage.Ready)
		require.True(t, restoredImage.BackupCompleted)
		require.True(t, restoredImage.UseDataplaneTasks)
		require.Nil(t, restoredImage.CreateRequest)
		roundTripImage, err := NewImageMeta(restoredImage)
		require.NoError(t, err)
		require.Equal(t, image, roundTripImage)

		restoredSnapshot := snapshot.ToSnapshotMeta()
		require.True(t, restoredSnapshot.Ready)
		require.True(t, restoredSnapshot.BackupCompleted)
		require.True(t, restoredSnapshot.UseDataplaneTasks)
		require.Nil(t, restoredSnapshot.CreateRequest)
		roundTripSnapshot, err := NewSnapshotMeta(restoredSnapshot)
		require.NoError(t, err)
		require.Equal(t, snapshot, roundTripSnapshot)
	}
}
