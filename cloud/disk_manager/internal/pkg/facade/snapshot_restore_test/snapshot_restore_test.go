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
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

func TestSnapshotServiceRestoreSnapshotDataFromBackup(t *testing.T) {
	ctx, cancel := context.WithTimeout(testcommon.NewContext(), 5*time.Minute)
	defer cancel()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	const chunkSize = 4 * 1024 * 1024
	const diskSize = 3 * chunkSize
	sourceDiskID := t.Name() + "_source"
	snapshotID := t.Name() + "_snapshot"
	restoredDiskID := t.Name() + "_restored"
	const zoneID = "zone-a"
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
	// Two deterministic nonzero chunks and one zero chunk exercise the full map.
	data := make([]byte, diskSize)
	for i := 0; i < 2*chunkSize; i++ {
		data[i] = byte(1 + i%251)
	}

	require.NoError(t, nbsClient.Write(sourceDiskID, 0, data[:2*chunkSize]))

	content := nbs.DiskContentInfo{
		ContentSize: diskSize,
		Crc32:       crc32.ChecksumIEEE(data),
	}
	require.NoError(t, nbsClient.ValidateCrc32(ctx, sourceDiskID, content))

	operation, err = client.CreateSnapshot(testcommon.GetRequestContext(t, ctx), &disk_manager.CreateSnapshotRequest{
		Src: &disk_manager.DiskId{
			ZoneId: zoneID,
			DiskId: sourceDiskID,
		},
		SnapshotId: snapshotID,
		FolderId:   "folder",
	})
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))

	db := newRestoreTestDB(t, ctx, "")
	storage, err := snapshot_storage.NewStorage(&snapshot_config.SnapshotConfig{
		ChunkBlobsTableName: proto.String("chunk_blobs_v2"),
	}, metrics.NewEmptyRegistry(), db, nil, false)
	require.NoError(t, err)

	original, err := storage.CheckSnapshotReady(ctx, snapshotID)
	require.NoError(t, err)
	require.EqualValues(t, 3, original.ChunkCount)
	require.EqualValues(t, diskSize, original.Size)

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

	scheduleAndWait := func(taskType string, request proto.Message) string {
		taskID, err := scheduler.ScheduleTask(
			tasks_headers.SetIncomingIdempotencyKey(ctx, t.Name()+"_"+taskType),
			taskType,
			"",
			request,
		)
		require.NoError(t, err)
		require.NoError(t, scheduler.WaitTaskEndedWithTimeout(ctx, taskID, 2*time.Minute))
		require.NoError(t, scheduler.GetTaskError(ctx, taskID))

		return taskID
	}
	scheduleAndWait(
		"snapshots.BackupSnapshot",
		&snapshots_protos.BackupSnapshotRequest{SnapshotId: snapshotID},
	)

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

	backupData, err := backup.ReadSnapshotMetaData(
		ctx,
		backupS3,
		sourceDiskID,
		snapshotID,
		dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
	)
	require.NoError(t, err)
	require.Len(t, backupData.ChunkIDs, 3)
	require.NotEmpty(t, backupData.ChunkIDs[0])
	require.NotEmpty(t, backupData.ChunkIDs[1])
	require.Empty(t, backupData.ChunkIDs[2])
	for _, chunkID := range backupData.ChunkIDs[:2] {
		originalObject, err := s3.GetObject(ctx, "snapshot", "snapshot/chunks/"+chunkID)
		require.NoError(t, err)

		backupObject, err := backupS3.GetObject(ctx, backup.ChunkKey(chunkID))
		require.NoError(t, err)
		require.Equal(t, originalObject.Data, backupObject.Data)
		require.Equal(t, originalObject.Metadata, backupObject.Metadata)
	}

	config := &server_config.ServerConfig{}
	require.NoError(t, proto.UnmarshalText(os.Getenv("DISK_MANAGER_RECIPE_SERVER_CONFIG"), config))
	controlplaneStorage, err := resources.NewStorage(
		config.GetDisksConfig().GetStorageFolder(),
		config.GetImagesConfig().GetStorageFolder(),
		config.GetSnapshotsConfig().GetStorageFolder(),
		"filesystems", "filesystem_snapshots", "placement_groups",
		taskDB, 30*time.Minute, true,
		nil, // backupFolderIDs
	)
	require.NoError(t, err)

	controlplaneBefore, err := controlplaneStorage.GetSnapshotMeta(ctx, snapshotID)
	require.NoError(t, err)
	require.NotNil(t, controlplaneBefore)

	// Simulate loss of this snapshot's dataplane metadata only. Keep the resource
	// record and normal S3 chunk payloads, whose availability is external to restore.
	_, err = db.ExecuteRW(ctx, fmt.Sprintf(`
 --!syntax_v1
 pragma TablePathPrefix = "%s";
 declare $id as Utf8;
 declare $disk_id as Utf8;
 declare $zone_id as Utf8;

 delete from chunk_map where snapshot_id = $id;
 delete from chunk_blobs_v2 where referer = $id;
 delete from incremental where disk_id = $disk_id and zone_id = $zone_id;
 delete from snapshots where id = $id;
 `, db.AbsolutePath("snapshot")),
		persistence.ValueParam("$id", persistence.UTF8Value(snapshotID)),
		persistence.ValueParam("$disk_id", persistence.UTF8Value(sourceDiskID)),
		persistence.ValueParam("$zone_id", persistence.UTF8Value(diskMeta.ZoneID)))
	require.NoError(t, err)

	missing, err := storage.GetSnapshotMeta(ctx, snapshotID)
	require.NoError(t, err)
	require.Nil(t, missing)

	entries, errors := storage.ReadChunkMap(ctx, snapshotID, 0)
	for range entries {
		t.Fatal("chunk map survived metadata loss")
	}

	require.NoError(t, <-errors)

	recovery := newSnapshotRecovery(t, ctx, db, s3, config)
	restoreTaskID := scheduleAndWait("dataplane.RestoreSnapshotDataTask", &dataplane_protos.RestoreSnapshotDataRequest{
		RecoveryId:   recovery.id,
		BackupSource: recovery.source,
		DiskId:       sourceDiskID,
		SnapshotId:   snapshotID,
		Kind:         dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
	})
	// The child publishes only into temporary tables.
	_, err = recovery.temporary.CheckSnapshotReady(ctx, snapshotID)
	require.NoError(t, err)
	missing, err = storage.GetSnapshotMeta(ctx, snapshotID)
	require.NoError(t, err)
	require.Nil(t, missing)
	recovery.finish(t, ctx, backupS3)

	restored, err := storage.CheckSnapshotReady(ctx, snapshotID)
	require.NoError(t, err)
	require.Equal(t, restoreTaskID, restored.CreateTaskID)
	require.NotEqual(t, original.CreateTaskID, restored.CreateTaskID)
	require.Equal(t, original.ID, restored.ID)
	require.Equal(t, original.Disk, restored.Disk)
	require.Equal(t, original.CheckpointID, restored.CheckpointID)
	require.Equal(t, original.Size, restored.Size)
	require.Equal(t, original.StorageSize, restored.StorageSize)
	require.Equal(t, original.ChunkCount, restored.ChunkCount)
	require.Equal(t, original.Encryption, restored.Encryption)
	require.Empty(t, restored.BaseSnapshotID)
	require.Empty(t, restored.BaseCheckpointID)
	require.Empty(t, restored.LockTaskID)

	entries, errors = storage.ReadChunkMap(ctx, snapshotID, 0)
	indexes := make(map[uint32]bool)
	for entry := range entries {
		require.Less(t, int(entry.ChunkIndex), len(backupData.ChunkIDs))
		require.False(t, indexes[entry.ChunkIndex])

		indexes[entry.ChunkIndex] = true
		require.Equal(t, backupData.ChunkIDs[entry.ChunkIndex], entry.ChunkID)
		require.True(t, entry.StoredInS3)
	}

	require.NoError(t, <-errors)
	require.Len(t, indexes, 3)

	base, checkpoint, err := storage.GetIncremental(ctx, original.Disk)
	require.NoError(t, err)
	require.Empty(t, base)
	require.Empty(t, checkpoint)
	assertRestoredReferences(t, ctx, db, snapshotID, backupData.ChunkIDs[:2])

	assertRestoreTimestamps(t, ctx, db, snapshotID, backupData.Meta.CreatingAt)

	controlplaneAfter, err := controlplaneStorage.GetSnapshotMeta(ctx, snapshotID)
	require.NoError(t, err)
	require.Equal(t, controlplaneBefore, controlplaneAfter)

	operation, err = client.CreateDisk(testcommon.GetRequestContext(t, ctx), &disk_manager.CreateDiskRequest{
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

	require.NoError(t, nbsClient.ValidateCrc32(ctx, restoredDiskID, content))
}

func newRestoreTestDB(
	t *testing.T,
	ctx context.Context,
	rootPath string,
) *persistence.YDBClient {

	config := &persistence_config.PersistenceConfig{
		Endpoint: proto.String("localhost:" + os.Getenv("DISK_MANAGER_RECIPE_YDB_PORT")),
		Database: proto.String("/Root"),
	}

	if rootPath != "" {
		config.RootPath = proto.String(rootPath)
	}

	db, err := persistence.NewYDBClient(ctx, config, metrics.NewEmptyRegistry())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close(context.Background())) })

	return db
}

func assertRestoredReferences(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
	snapshotID string,
	chunkIDs []string,
) {

	res, err := db.ExecuteRO(ctx, fmt.Sprintf(`
 --!syntax_v1
 pragma TablePathPrefix = "%s";
 declare $id as Utf8;

 select chunk_id from chunk_blobs_v2 where referer = $id;
 `, db.AbsolutePath("snapshot")), persistence.ValueParam("$id", persistence.UTF8Value(snapshotID)))
	require.NoError(t, err)
	defer res.Close()

	var actual []string
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var chunkID string
			require.NoError(
				t,
				res.ScanNamed(persistence.OptionalWithDefault("chunk_id", &chunkID)),
			)

			actual = append(actual, chunkID)
		}
	}

	require.NoError(t, res.Err())
	require.ElementsMatch(t, chunkIDs, actual)
}

func assertRestoreTimestamps(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
	snapshotID string,
	expected time.Time,
) {

	res, err := db.ExecuteRO(ctx, fmt.Sprintf(`
 --!syntax_v1
 pragma TablePathPrefix = "%s";
 declare $id as Utf8;

 select creating_at, created_at from snapshots where id = $id;
 `, db.AbsolutePath("snapshot")), persistence.ValueParam("$id", persistence.UTF8Value(snapshotID)))
	require.NoError(t, err)
	defer res.Close()

	require.True(t, res.NextResultSet(ctx))
	require.True(t, res.NextRow())

	var creatingAt, createdAt time.Time
	require.NoError(
		t,
		res.ScanNamed(
			persistence.OptionalWithDefault("creating_at", &creatingAt),
			persistence.OptionalWithDefault("created_at", &createdAt),
		),
	)
	require.NoError(t, res.Err())
	require.True(t, expected.Equal(creatingAt))
	require.True(t, expected.Equal(createdAt))
}
