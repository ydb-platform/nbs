package tests

import (
	"context"
	"fmt"
	"hash/crc32"
	"os"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	snapshot_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	dataplane_test "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	snapshots_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	tasks_headers "github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

func TestSnapshotServiceRestoreIncrementalSnapshotsFromBackup(t *testing.T) {
	ctx, cancel := context.WithTimeout(testcommon.NewContext(), 5*time.Minute)
	defer cancel()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	const chunkSize = 4 * 1024 * 1024
	const diskSize = 3 * chunkSize
	const zoneID = "zone-a"
	sourceDiskID := t.Name() + "_source"
	baseSnapshotID := t.Name() + "_base"
	incrementalSnapshotID := t.Name() + "_incremental"
	snapshotIDs := []string{baseSnapshotID, incrementalSnapshotID}
	operation, err := client.CreateDisk(testcommon.GetRequestContext(t, ctx), &disk_manager.CreateDiskRequest{
		Src:  &disk_manager.CreateDiskRequest_SrcEmpty{SrcEmpty: &empty.Empty{}},
		Size: diskSize,
		Kind: disk_manager.DiskKind_DISK_KIND_SSD,
		DiskId: &disk_manager.DiskId{
			ZoneId: zoneID,
			DiskId: sourceDiskID,
		},
	})
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	defer testcommon.DeleteDisk(t, ctx, client, sourceDiskID)

	diskMeta, err := testcommon.GetDiskMeta(t, ctx, sourceDiskID)
	require.NoError(t, err)

	nbsClient := testcommon.NewNbsTestingClient(t, ctx, diskMeta.ZoneID)

	createSnapshot := func(snapshotID string) {
		operation, err := client.CreateSnapshot(testcommon.GetRequestContext(t, ctx), &disk_manager.CreateSnapshotRequest{
			Src: &disk_manager.DiskId{
				ZoneId: zoneID,
				DiskId: sourceDiskID,
			},
			SnapshotId: snapshotID,
			FolderId:   "folder",
		})
		require.NoError(t, err)
		require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	}
	// Keep one shared data chunk and a zero chunk; change only the first chunk.
	data := make([]byte, diskSize)
	for i := 0; i < 2*chunkSize; i++ {
		data[i] = byte(1 + i%251)
	}

	require.NoError(t, nbsClient.Write(sourceDiskID, 0, data[:2*chunkSize]))

	baseContent := nbs.DiskContentInfo{
		ContentSize: diskSize,
		Crc32:       crc32.ChecksumIEEE(data),
	}
	require.NoError(t, nbsClient.ValidateCrc32(ctx, sourceDiskID, baseContent))
	createSnapshot(baseSnapshotID)
	for i := 0; i < chunkSize; i++ {
		data[i] = byte(1 + (i+73)%251)
	}

	require.NoError(t, nbsClient.Write(sourceDiskID, 0, data[:chunkSize]))

	incrementalContent := nbs.DiskContentInfo{
		ContentSize: diskSize,
		Crc32:       crc32.ChecksumIEEE(data),
	}
	require.NotEqual(t, baseContent.Crc32, incrementalContent.Crc32)
	require.NoError(t, nbsClient.ValidateCrc32(ctx, sourceDiskID, incrementalContent))
	createSnapshot(incrementalSnapshotID)

	db := newRestoreTestDB(t, ctx, "")
	storage, err := snapshot_storage.NewStorage(&snapshot_config.SnapshotConfig{
		ChunkBlobsTableName: proto.String("chunk_blobs_v2"),
	}, metrics.NewEmptyRegistry(), db, nil, false)
	require.NoError(t, err)

	originals := make(map[string]snapshot_storage.SnapshotMeta)
	for _, snapshotID := range snapshotIDs {
		meta, err := storage.CheckSnapshotReady(ctx, snapshotID)
		require.NoError(t, err)
		require.EqualValues(t, 3, meta.ChunkCount)
		require.EqualValues(t, diskSize, meta.Size)

		originals[snapshotID] = meta
	}

	require.Empty(t, originals[baseSnapshotID].BaseSnapshotID)
	require.Equal(t, baseSnapshotID, originals[incrementalSnapshotID].BaseSnapshotID)
	require.Equal(
		t,
		originals[baseSnapshotID].CheckpointID,
		originals[incrementalSnapshotID].BaseCheckpointID,
	)

	base, checkpoint, err := storage.GetIncremental(ctx, originals[incrementalSnapshotID].Disk)
	require.NoError(t, err)
	require.Equal(t, incrementalSnapshotID, base)
	require.Equal(t, originals[incrementalSnapshotID].CheckpointID, checkpoint)

	// Further writes ensure neither recovered disk can accidentally read the live disk.
	for i := 0; i < 2*chunkSize; i++ {
		data[i] = byte(1 + (i+149)%251)
	}

	require.NoError(t, nbsClient.Write(sourceDiskID, 0, data[:2*chunkSize]))

	liveContent := nbs.DiskContentInfo{
		ContentSize: diskSize,
		Crc32:       crc32.ChecksumIEEE(data),
	}
	require.NotEqual(t, baseContent.Crc32, liveContent.Crc32)
	require.NotEqual(t, incrementalContent.Crc32, liveContent.Crc32)
	require.NoError(t, nbsClient.ValidateCrc32(ctx, sourceDiskID, liveContent))

	taskDB := newRestoreTestDB(t, ctx, "disk_manager/recipe")
	taskStorage, err := tasks_storage.NewStorage(
		&tasks_config.TasksConfig{},
		metrics.NewEmptyRegistry(),
		taskDB,
	)
	require.NoError(t, err)

	scheduler, err := tasks.NewScheduler(
		ctx,
		tasks.NewRegistry(),
		taskStorage,
		&tasks_config.TasksConfig{},
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	scheduleAndWait := func(taskType, snapshotID string, request proto.Message) string {
		taskID, err := scheduler.ScheduleTask(
			tasks_headers.SetIncomingIdempotencyKey(ctx, t.Name()+"_"+taskType+"_"+snapshotID),
			taskType,
			"",
			request,
		)
		require.NoError(t, err)
		require.NoError(t, scheduler.WaitTaskEndedWithTimeout(ctx, taskID, 2*time.Minute))
		require.NoError(t, scheduler.GetTaskError(ctx, taskID))

		return taskID
	}
	s3, err := dataplane_test.NewS3Client()
	require.NoError(t, err)

	backupS3, err := backup.NewS3(
		s3,
		"snapshot",
		"backup",
		"",
		nil,
		0, // uploadBytesPerSecond
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	backups := make(map[string]backup.SnapshotMetaData)
	for _, snapshotID := range snapshotIDs {
		scheduleAndWait(
			"snapshots.BackupSnapshot",
			snapshotID,
			&snapshots_protos.BackupSnapshotRequest{SnapshotId: snapshotID},
		)

		data, err := backup.ReadSnapshotMetaData(
			ctx,
			backupS3,
			sourceDiskID,
			snapshotID,
			dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		)
		require.NoError(t, err)
		require.Len(t, data.ChunkIDs, 3)
		require.NotEmpty(t, data.ChunkIDs[0])
		require.NotEmpty(t, data.ChunkIDs[1])
		require.Empty(t, data.ChunkIDs[2])

		backups[snapshotID] = data
		for _, chunkID := range data.ChunkIDs[:2] {
			originalObject, err := s3.GetObject(ctx, "snapshot", "snapshot/chunks/"+chunkID)
			require.NoError(t, err)

			backupObject, err := backupS3.GetObject(ctx, backup.ChunkKey(chunkID))
			require.NoError(t, err)
			require.Equal(t, originalObject.Data, backupObject.Data)
			require.Equal(t, originalObject.Metadata, backupObject.Metadata)
		}
	}

	require.NotEqual(
		t,
		backups[baseSnapshotID].ChunkIDs[0],
		backups[incrementalSnapshotID].ChunkIDs[0],
	)
	require.Equal(
		t,
		backups[baseSnapshotID].ChunkIDs[1],
		backups[incrementalSnapshotID].ChunkIDs[1],
	)

	config := &server_config.ServerConfig{}
	require.NoError(
		t,
		proto.UnmarshalText(os.Getenv("DISK_MANAGER_RECIPE_SERVER_CONFIG"), config),
	)

	controlplaneStorage, err := resources.NewStorage(
		config.GetDisksConfig().GetStorageFolder(), config.GetImagesConfig().GetStorageFolder(), config.GetSnapshotsConfig().GetStorageFolder(),
		"filesystems", "filesystem_snapshots", "placement_groups", taskDB, 30*time.Minute, true,
		nil, // backupFolderIDs
	)
	require.NoError(t, err)

	controlplaneBefore := make(map[string]*resources.SnapshotMeta)
	for _, snapshotID := range snapshotIDs {
		meta, err := controlplaneStorage.GetSnapshotMeta(ctx, snapshotID)
		require.NoError(t, err)
		require.NotNil(t, meta)

		controlplaneBefore[snapshotID] = meta
	}

	// Lose both snapshots' metadata and the incremental chain, while retaining
	// normal S3 payloads and both control-plane resource records.
	_, err = db.ExecuteRW(ctx, fmt.Sprintf(`
 --!syntax_v1
 pragma TablePathPrefix = "%s";
 declare $ids as List<Utf8>;
 declare $disk_id as Utf8;
 declare $zone_id as Utf8;

 delete from chunk_map where snapshot_id in $ids;
 delete from chunk_blobs_v2 where referer in $ids;
 delete from incremental where disk_id = $disk_id and zone_id = $zone_id;
 delete from snapshots where id in $ids;
 `, db.AbsolutePath("snapshot")),
		persistence.ValueParam(
			"$ids",
			persistence.ListValue(
				persistence.UTF8Value(baseSnapshotID),
				persistence.UTF8Value(incrementalSnapshotID),
			),
		),
		persistence.ValueParam("$disk_id", persistence.UTF8Value(sourceDiskID)),
		persistence.ValueParam("$zone_id", persistence.UTF8Value(diskMeta.ZoneID)))
	require.NoError(t, err)
	for _, snapshotID := range snapshotIDs {
		missing, err := storage.GetSnapshotMeta(ctx, snapshotID)
		require.NoError(t, err)
		require.Nil(t, missing)

		entries, errors := storage.ReadChunkMap(ctx, snapshotID, 0)
		for range entries {
			t.Fatal("chunk map survived metadata loss")
		}

		require.NoError(t, <-errors)
	}

	recovery := newSnapshotRecovery(t, ctx, db, s3, config)
	restoreTaskIDs := make(map[string]string)

	// Restore the child first while its old base is absent, including from
	// temporary tables. Each backup supplies a complete independent chunk map.
	for _, snapshotID := range []string{incrementalSnapshotID, baseSnapshotID} {
		restoreTaskIDs[snapshotID] = scheduleAndWait(
			"dataplane.RestoreSnapshotDataTask",
			snapshotID,
			&dataplane_protos.RestoreSnapshotDataRequest{
				RecoveryId:   recovery.id,
				BackupSource: recovery.source,
				DiskId:       sourceDiskID,
				SnapshotId:   snapshotID,
				Kind:         dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
			},
		)
		_, err = recovery.temporary.CheckSnapshotReady(ctx, snapshotID)
		require.NoError(t, err)
		missing, err := storage.GetSnapshotMeta(ctx, snapshotID)
		require.NoError(t, err)
		require.Nil(t, missing)
		if snapshotID == incrementalSnapshotID {
			missingBase, err := recovery.temporary.GetSnapshotMeta(
				ctx,
				baseSnapshotID,
			)
			require.NoError(t, err)
			require.Nil(t, missingBase)
		}
	}

	// Finalize and publish both snapshots only after metadata restoration ends.
	recovery.finish(t, ctx, backupS3)
	for _, snapshotID := range snapshotIDs {
		restoreTaskID := restoreTaskIDs[snapshotID]
		restored, err := storage.CheckSnapshotReady(ctx, snapshotID)
		require.NoError(t, err)

		original := originals[snapshotID]
		require.Equal(t, restoreTaskID, restored.CreateTaskID)
		require.NotEqual(t, original.CreateTaskID, restored.CreateTaskID)
		require.Equal(t, original.ID, restored.ID)
		require.True(t, proto.Equal(original.Disk, restored.Disk))
		require.Equal(t, original.CheckpointID, restored.CheckpointID)
		require.Equal(t, original.Size, restored.Size)
		require.Equal(t, original.StorageSize, restored.StorageSize)
		require.Equal(t, original.ChunkCount, restored.ChunkCount)
		require.True(t, proto.Equal(original.Encryption, restored.Encryption))
		require.Empty(t, restored.BaseSnapshotID)
		require.Empty(t, restored.BaseCheckpointID)
		require.Empty(t, restored.LockTaskID)

		entries, errors := storage.ReadChunkMap(ctx, snapshotID, 0)
		indexes := make(map[uint32]bool)
		for entry := range entries {
			require.Less(t, int(entry.ChunkIndex), len(backups[snapshotID].ChunkIDs))
			require.False(t, indexes[entry.ChunkIndex])

			indexes[entry.ChunkIndex] = true
			require.Equal(t, backups[snapshotID].ChunkIDs[entry.ChunkIndex], entry.ChunkID)
			require.True(t, entry.StoredInS3)
		}

		require.NoError(t, <-errors)
		require.Len(t, indexes, 3)
		assertRestoredReferences(t, ctx, db, snapshotID, backups[snapshotID].ChunkIDs[:2])
		assertRestoreTimestamps(t, ctx, db, snapshotID, backups[snapshotID].Meta.CreatingAt)

		base, checkpoint, err := storage.GetIncremental(ctx, original.Disk)
		require.NoError(t, err)
		require.Empty(t, base)
		require.Empty(t, checkpoint)

		controlplaneAfter, err := controlplaneStorage.GetSnapshotMeta(ctx, snapshotID)
		require.NoError(t, err)
		require.Equal(t, controlplaneBefore[snapshotID], controlplaneAfter)

	}

	expectedContents := map[string]nbs.DiskContentInfo{
		baseSnapshotID:        baseContent,
		incrementalSnapshotID: incrementalContent,
	}
	for _, snapshotID := range snapshotIDs {
		restoredDiskID := snapshotID + "_restored"
		operation, err := client.CreateDisk(testcommon.GetRequestContext(t, ctx), &disk_manager.CreateDiskRequest{
			Src:  &disk_manager.CreateDiskRequest_SrcSnapshotId{SrcSnapshotId: snapshotID},
			Size: diskSize,
			Kind: disk_manager.DiskKind_DISK_KIND_SSD,
			DiskId: &disk_manager.DiskId{
				ZoneId: zoneID,
				DiskId: restoredDiskID,
			},
		})
		require.NoError(t, err)
		require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
		defer testcommon.DeleteDisk(t, ctx, client, restoredDiskID)

		require.NoError(
			t,
			nbsClient.ValidateCrc32(ctx, restoredDiskID, expectedContents[snapshotID]),
		)
	}
}
