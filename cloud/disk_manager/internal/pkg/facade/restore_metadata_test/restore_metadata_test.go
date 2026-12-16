package tests

import (
	"context"
	"fmt"
	"hash/crc32"
	"testing"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	dataplane_test "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
	image_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/protos"
	snapshot_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	sdk_client "github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client"
)

////////////////////////////////////////////////////////////////////////////////

const (
	restoreZoneID   = "zone-a"
	restoreDiskSize = 32 * 1024 * 1024
)

func prepareMetadataBackup(t *testing.T, ctx context.Context) {
	s3, err := dataplane_test.NewS3Client()
	require.NoError(t, err)
	require.NoError(t, s3.CreateBucket(ctx, "metadata-backup"))
	for index := 1; index <= 2; index++ {
		require.NoError(
			t,
			s3.CreateBucket(
				ctx,
				fmt.Sprintf("metadata-read-only-%v", index),
			),
		)
	}
}

// Remove the primary copy so restoration must discover the read-only backups.
func moveMetadataToReadOnlyBackups(
	t *testing.T,
	ctx context.Context,
	key string,
	indexes ...int,
) {

	s3, err := dataplane_test.NewS3Client()
	require.NoError(t, err)
	sourceKey := "restore-metadata-tests/" + key
	object, err := s3.GetObject(ctx, "metadata-backup", sourceKey)
	require.NoError(t, err)
	for _, index := range indexes {
		require.NoError(
			t,
			s3.PutObject(
				ctx,
				fmt.Sprintf("metadata-read-only-%v", index),
				"read-only-metadata/"+key,
				object,
			),
		)
	}

	require.NoError(t, s3.DeleteObject(ctx, "metadata-backup", sourceKey))
}

func createMetadataSourceDisk(
	t *testing.T,
	ctx context.Context,
	client sdk_client.Client,
) string {

	diskID := t.Name() + "-source"
	operation, err := client.CreateDisk(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateDiskRequest{
			Src: &disk_manager.CreateDiskRequest_SrcEmpty{
				SrcEmpty: &empty.Empty{},
			},
			Size: restoreDiskSize,
			Kind: disk_manager.DiskKind_DISK_KIND_SSD,
			DiskId: &disk_manager.DiskId{
				ZoneId: restoreZoneID,
				DiskId: diskID,
			},
		},
	)
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	return diskID
}

func checkRestoredMetadataData(
	t *testing.T,
	ctx context.Context,
	client sdk_client.Client,
	resourceID string,
	image bool,
	content []byte,
) {

	request := &disk_manager.CreateDiskRequest{
		Size: restoreDiskSize,
		Kind: disk_manager.DiskKind_DISK_KIND_SSD,
		DiskId: &disk_manager.DiskId{
			ZoneId: restoreZoneID,
			DiskId: resourceID + "-restored-disk",
		},
	}

	if image {
		request.Src = &disk_manager.CreateDiskRequest_SrcImageId{
			SrcImageId: resourceID,
		}
	} else {
		request.Src = &disk_manager.CreateDiskRequest_SrcSnapshotId{
			SrcSnapshotId: resourceID,
		}
	}

	operation, err := client.CreateDisk(
		testcommon.GetRequestContext(t, ctx),
		request,
	)
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	nbsClient := testcommon.NewNbsTestingClient(t, ctx, restoreZoneID)
	require.NoError(
		t,
		nbsClient.ValidateCrc32(
			ctx,
			request.DiskId.DiskId,
			nbs.DiskContentInfo{
				ContentSize: uint64(len(content)),
				Crc32:       crc32.ChecksumIEEE(content),
			},
		),
	)
}

func TestRestoreSnapshotMetadata(t *testing.T) {
	ctx := testcommon.NewContext()
	prepareMetadataBackup(t, ctx)
	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()
	diskID := createMetadataSourceDisk(t, ctx, client)
	nbsClient := testcommon.NewNbsTestingClient(t, ctx, restoreZoneID)
	storage, closeStorage := testcommon.NewResourceStorage(t, ctx)
	defer closeStorage()

	baseData := make([]byte, 8*1024*1024)
	for i := range baseData {
		baseData[i] = 1
	}

	incrementalData := append([]byte(nil), baseData...)
	for i := 0; i < 4*1024*1024; i++ {
		incrementalData[i] = 2
	}

	ids := []string{t.Name() + "-base", t.Name() + "-incremental"}
	contents := [][]byte{baseData, incrementalData}
	expected := make([]backup.SnapshotMeta, len(ids))
	for i, id := range ids {
		require.NoError(t, nbsClient.Write(diskID, 0, contents[i]))
		operation, err := client.CreateSnapshot(
			testcommon.GetRequestContext(t, ctx),
			&disk_manager.CreateSnapshotRequest{
				Src: &disk_manager.DiskId{
					ZoneId: restoreZoneID,
					DiskId: diskID,
				},
				SnapshotId: id,
				FolderId:   "folder",
			},
		)
		require.NoError(t, err)
		require.NoError(
			t,
			internal_client.WaitOperation(
				ctx,
				client,
				operation.Id,
			),
		)
		testcommon.RunBackupMetadataTaskAndWait(
			t,
			ctx,
			"snapshots.BackupSnapshot",
			&snapshot_protos.BackupSnapshotRequest{
				SnapshotId: id,
				BackupId:   id + "-backup",
			},
		)
		meta, err := storage.GetSnapshotMeta(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.True(t, meta.BackupCompleted)
		expected[i], err = backup.NewSnapshotMeta(*meta)
		require.NoError(t, err)
		moveMetadataToReadOnlyBackups(
			t,
			ctx,
			backup.SnapshotMetaKey(diskID, id),
			i+1,
		)
	}

	testcommon.CheckBaseSnapshot(t, ctx, ids[1], ids[0])

	// Lose only control-plane metadata, preserving data and S3 backups.
	for _, id := range ids {
		testcommon.DeleteResourceMetadata(t, ctx, false, id)
		meta, err := storage.GetSnapshotMeta(ctx, id)
		require.NoError(t, err)
		require.Nil(t, meta)
	}

	for attempt := 0; attempt < 2; attempt++ {
		testcommon.RunBackupMetadataTaskAndWait(
			t,
			ctx,
			"snapshots.RestoreSnapshotMetadata",
			&snapshot_protos.RestoreSnapshotMetadataRequest{},
		)
		for i, id := range ids {
			meta, err := storage.GetSnapshotMeta(ctx, id)
			require.NoError(t, err)
			require.NotNil(t, meta)
			actual, err := backup.NewSnapshotMeta(*meta)
			require.NoError(t, err)
			require.Equal(t, expected[i], actual)
			require.True(t, meta.Ready)
			require.True(t, meta.BackupCompleted)
		}
	}

	for i, id := range ids {
		checkRestoredMetadataData(t, ctx, client, id, false, contents[i])
	}

	testcommon.CheckBaseSnapshot(t, ctx, ids[1], ids[0])
	testcommon.CheckConsistency(t, ctx)
}

func TestRestoreImageMetadata(t *testing.T) {
	ctx := testcommon.NewContext()
	prepareMetadataBackup(t, ctx)
	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()
	diskID := createMetadataSourceDisk(t, ctx, client)
	nbsClient := testcommon.NewNbsTestingClient(t, ctx, restoreZoneID)
	content := make([]byte, 4*1024*1024)
	for i := range content {
		content[i] = 3
	}

	require.NoError(t, nbsClient.Write(diskID, 0, content))
	imageID := t.Name() + "-image"
	operation, err := client.CreateImage(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateImageRequest{
			Src: &disk_manager.CreateImageRequest_SrcDiskId{
				SrcDiskId: &disk_manager.DiskId{
					ZoneId: restoreZoneID,
					DiskId: diskID,
				},
			},
			DstImageId: imageID,
			FolderId:   "folder",
		},
	)
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	testcommon.RunBackupMetadataTaskAndWait(
		t,
		ctx,
		"images.BackupImage",
		&image_protos.BackupImageRequest{
			ImageId:  imageID,
			BackupId: imageID + "-backup",
		},
	)
	storage, closeStorage := testcommon.NewResourceStorage(t, ctx)
	defer closeStorage()
	meta, err := storage.GetImageMeta(ctx, imageID)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.True(t, meta.BackupCompleted)
	expected, err := backup.NewImageMeta(*meta)
	require.NoError(t, err)
	moveMetadataToReadOnlyBackups(t, ctx, backup.ImageMetaKey(imageID), 1, 2)

	testcommon.DeleteResourceMetadata(t, ctx, true, imageID)
	meta, err = storage.GetImageMeta(ctx, imageID)
	require.NoError(t, err)
	require.Nil(t, meta)
	for attempt := 0; attempt < 2; attempt++ {
		testcommon.RunBackupMetadataTaskAndWait(
			t,
			ctx,
			"images.RestoreImageMetadata",
			&image_protos.RestoreImageMetadataRequest{},
		)
		meta, err = storage.GetImageMeta(ctx, imageID)
		require.NoError(t, err)
		require.NotNil(t, meta)
		actual, err := backup.NewImageMeta(*meta)
		require.NoError(t, err)
		require.Equal(t, expected, actual)
		require.True(t, meta.Ready)
		require.True(t, meta.BackupCompleted)
	}

	checkRestoredMetadataData(t, ctx, client, imageID, true, content)
	testcommon.CheckConsistency(t, ctx)
}
