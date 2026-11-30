package scrub

import (
	"context"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

////////////////////////////////////////////////////////////////////////////////

func newTestYDB(ctx context.Context) (*persistence.YDBClient, error) {
	endpoint := fmt.Sprintf(
		"localhost:%v",
		os.Getenv("DISK_MANAGER_RECIPE_YDB_PORT"),
	)
	database := "/Root"
	rootPath := "disk_manager"
	connectionTimeout := "10s"

	return persistence.NewYDBClient(
		ctx,
		&persistence_config.PersistenceConfig{
			Endpoint:          &endpoint,
			Database:          &database,
			RootPath:          &rootPath,
			ConnectionTimeout: &connectionTimeout,
		},
		metrics.NewEmptyRegistry(),
	)
}

// The bucket and the tables of a real S3 and YDB: the listing of the one and
// the read of the other must go in the same chunk ID order.
func TestScrubBackupBucketComparesS3WithYDB(t *testing.T) {
	ctx, cancel := context.WithCancel(test.NewContext())
	defer cancel()

	db, err := newTestYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	s3, err := test.NewS3Client()
	require.NoError(t, err)

	storageFolder := fmt.Sprintf("scrub_test/%v", t.Name())
	s3Bucket := "test"
	chunkBlobsS3KeyPrefix := t.Name() + "/snapshot"
	config := &snapshot_config.SnapshotConfig{
		StorageFolder:         &storageFolder,
		S3Bucket:              &s3Bucket,
		ChunkBlobsS3KeyPrefix: &chunkBlobsS3KeyPrefix,
	}

	err = schema.Create(
		ctx,
		config,
		db,
		s3,
		false, // dropUnusedColumns
		true,  // backupEnabled
	)
	require.NoError(t, err)

	snapshotStorage, err := storage.NewStorage(
		config,
		metrics.NewEmptyRegistry(),
		db,
		s3,
		true, // backupEnabled
	)
	require.NoError(t, err)

	backupS3, err := backup.NewS3(
		s3,
		s3Bucket,
		t.Name()+"/backup", // keyPrefix
		"",                 // kekID
		nil,                // kek
		0,                  // uploadBytesPerSecond
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	tablesPath := db.AbsolutePath(storageFolder)

	// "task.snap.10" goes before "task.snap.9" in chunk ID order.
	inBucket := []string{
		"task.snap.1",
		"task.snap.10",
		"task.snap.9",
		"extra.snap.0",
		"dead.snap.0",
	}
	for _, chunkID := range inBucket {
		err = backupS3.PutObject(
			ctx,
			backup.ChunkKey(chunkID),
			nil, // encryptedDEK
			persistence.S3Object{Data: []byte("0123456789")},
		)
		require.NoError(t, err)
	}

	copied := []string{
		"task.snap.1",
		"task.snap.10",
		"task.snap.9",
		"task.snap.missing",
	}
	for _, chunkID := range copied {
		_, err = db.ExecuteRW(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $chunk_id as Utf8;

			upsert into %v (chunk_id, copied)
			values ($chunk_id, true)
		`, tablesPath, config.GetFollowerChunksTableName()),
			persistence.ValueParam("$chunk_id", persistence.UTF8Value(chunkID)),
		)
		require.NoError(t, err)
	}

	_, err = db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";

		upsert into backup_chunk_delete_queue (chunk_id)
		values ("dead.snap.0")
	`, tablesPath))
	require.NoError(t, err)

	sink := &recordingSink{}
	stats, err := ScrubBackupBucket(
		ctx,
		backupS3,
		snapshotStorage,
		ChunkIDPrefixes(),
		4, // parallelism
		0, // minAge
		// The objects are written just now: judge them as old enough.
		time.Now().Add(time.Hour),
		sink,
		nil, // onPartDone
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{
		OK:                    3,
		OKBytes:               30,
		Missing:               1,
		AwaitingDeletion:      1,
		AwaitingDeletionBytes: 10,
		Extra:                 1,
		ExtraBytes:            10,
	}, stats)

	sort.Strings(sink.missing)
	require.Equal(t, []string{"task.snap.missing"}, sink.missing)
	require.Equal(t, []string{"extra.snap.0"}, sink.extra)
}
