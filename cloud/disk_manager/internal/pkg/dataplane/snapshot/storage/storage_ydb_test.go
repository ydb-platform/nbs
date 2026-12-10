package storage

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"golang.org/x/sync/errgroup"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	dataplane_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

////////////////////////////////////////////////////////////////////////////////

type chunkBlob struct {
	chunkID string
	refcnt  uint32
	data    []byte
}

func sortChunks(chunkBlobs []chunkBlob) []chunkBlob {
	sort.SliceStable(chunkBlobs, func(i, j int) bool {
		return chunkBlobs[i].chunkID < chunkBlobs[j].chunkID
	})

	return chunkBlobs
}

func readChunkBlobs(
	f *fixture,
	useS3 bool,
	chunkIDs ...string,
) []chunkBlob {

	if useS3 {
		return readChunkBlobsFromS3(f, chunkIDs...)
	} else {
		return readChunkBlobsFromYDB(f, chunkIDs...)
	}
}

func readChunkBlobsFromS3(
	f *fixture,
	chunkIDs ...string,
) []chunkBlob {

	chunkBlobs := readChunkBlobsFromYDB(f, chunkIDs...)

	for i := range chunkBlobs {
		obj := getS3Object(f, chunkBlobs[i].chunkID)
		chunkBlobs[i].data = obj.Data
	}

	return chunkBlobs
}

func readChunkBlobsFromYDB(
	f *fixture,
	chunkIDs ...string,
) []chunkBlob {

	var result []chunkBlob

	values := make([]persistence.Value, 0)
	for _, chunkID := range chunkIDs {
		values = append(values, persistence.UTF8Value(chunkID))
	}

	err := f.db.Execute(
		f.ctx,
		func(ctx context.Context, session *persistence.Session) error {
			res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%[1]v";
				declare $chunk_ids as List<Utf8>;

				select *
				from %[2]v
				where chunk_id in $chunk_ids and referer = "";
			`, f.db.AbsolutePath(f.config.GetStorageFolder()), f.config.GetChunkBlobsTableName()),
				persistence.ValueParam("$chunk_ids", persistence.ListValue(values...)),
			)
			if err != nil {
				return err
			}
			defer res.Close()

			for res.NextResultSet(ctx) {
				for res.NextRow() {
					var blob chunkBlob
					err = res.ScanNamed(
						persistence.OptionalWithDefault("chunk_id", &blob.chunkID),
						persistence.OptionalWithDefault("refcnt", &blob.refcnt),
						persistence.OptionalWithDefault("data", &blob.data),
					)
					require.NoError(f.t, err)
					result = append(result, blob)
				}
			}
			return nil
		},
	)
	require.NoError(f.t, err)

	return sortChunks(result)
}

////////////////////////////////////////////////////////////////////////////////

type chunkMapEntry struct {
	shardID    uint64
	snapshotID string
	chunkIndex uint32
	chunkID    string
	storedInS3 bool
}

func sortChunkMapEntries(entries []chunkMapEntry) []chunkMapEntry {
	sort.SliceStable(entries, func(i, j int) bool {
		l := entries[i]
		r := entries[j]
		if l.shardID == r.shardID {
			if l.snapshotID == r.snapshotID {
				return l.chunkIndex < r.chunkIndex
			} else {
				return l.snapshotID < r.snapshotID
			}
		} else {
			return l.shardID < r.shardID
		}
	})

	return entries
}

func readChunkMap(
	f *fixture,
	snapshotID string,
) []chunkMapEntry {

	var result []chunkMapEntry

	err := f.db.Execute(
		f.ctx,
		func(ctx context.Context, session *persistence.Session) error {
			res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%v";
				declare $shard_id as Uint64;
				declare $snapshot_id as Utf8;

				select *
				from chunk_map
				where shard_id = $shard_id and snapshot_id = $snapshot_id
			`, f.db.AbsolutePath(f.config.GetStorageFolder())),
				persistence.ValueParam("$shard_id", persistence.Uint64Value(makeShardID(snapshotID))),
				persistence.ValueParam("$snapshot_id", persistence.UTF8Value(snapshotID)),
			)
			if err != nil {
				return err
			}
			defer res.Close()

			for res.NextResultSet(ctx) {
				for res.NextRow() {
					var entry chunkMapEntry
					err = res.ScanNamed(
						persistence.OptionalWithDefault("shard_id", &entry.shardID),
						persistence.OptionalWithDefault("snapshot_id", &entry.snapshotID),
						persistence.OptionalWithDefault("chunk_index", &entry.chunkIndex),
						persistence.OptionalWithDefault("chunk_id", &entry.chunkID),
						persistence.OptionalWithDefault("stored_in_s3", &entry.storedInS3),
					)
					require.NoError(f.t, err)
					result = append(result, entry)
				}
			}
			return nil
		},
	)
	require.NoError(f.t, err)

	return sortChunkMapEntries(result)
}

func updateBlobChecksum(
	f *fixture,
	chunkID string,
	checksum uint32,
	useS3 bool,
) {

	if useS3 {
		updateS3BlobChecksum(f, chunkID, checksum)
	} else {
		updateYDBBlobChecksum(f, chunkID, checksum)
	}
}

func getS3Object(f *fixture, chunkID string) persistence.S3Object {
	obj, err := f.s3.GetObject(
		f.ctx,
		f.config.GetS3Bucket(),
		test.NewS3Key(f.config, chunkID),
	)
	require.NoError(f.t, err)

	return obj
}

func updateS3BlobChecksum(f *fixture, chunkID string, checksum uint32) {
	obj := getS3Object(f, chunkID)

	checksumStr := strconv.FormatUint(uint64(checksum), 10)
	obj.Metadata["Checksum"] = &checksumStr

	err := f.s3.PutObject(
		f.ctx,
		f.config.GetS3Bucket(),
		test.NewS3Key(f.config, chunkID),
		obj,
	)
	require.NoError(f.t, err)
}

func clearS3BlobMetadata(f *fixture, chunkID string) {
	obj := getS3Object(f, chunkID)

	obj.Metadata = nil

	err := f.s3.PutObject(
		f.ctx,
		f.config.GetS3Bucket(),
		test.NewS3Key(f.config, chunkID),
		obj,
	)
	require.NoError(f.t, err)
}

func updateYDBBlobChecksum(f *fixture, chunkID string, checksum uint32) {
	err := f.db.Execute(
		f.ctx,
		func(ctx context.Context, session *persistence.Session) error {
			_, err := session.ExecuteRW(ctx, fmt.Sprintf(`
					--!syntax_v1
					pragma TablePathPrefix = "%[1]v";
					declare $shard_id as Uint64;
					declare $chunk_id as Utf8;
					declare $checksum as Uint32;
					update %[2]v
					set checksum = $checksum
					where shard_id = $shard_id and chunk_id = $chunk_id
			`, f.db.AbsolutePath(f.config.GetStorageFolder()), f.config.GetChunkBlobsTableName()),
				persistence.ValueParam("$shard_id", persistence.Uint64Value(makeShardID(chunkID))),
				persistence.ValueParam("$checksum", persistence.Uint32Value(checksum)),
				persistence.ValueParam("$chunk_id", persistence.UTF8Value(chunkID)),
			)
			return err
		},
	)
	require.NoError(f.t, err)
}

////////////////////////////////////////////////////////////////////////////////

func newYDB(ctx context.Context) (*persistence.YDBClient, error) {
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

func newStorage(
	t *testing.T,
	ctx context.Context,
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
	s3 *persistence.S3Client,
	registry metrics.Registry,
	backupEnabled bool,
) Storage {

	err := schema.Create(
		ctx,
		config,
		db,
		s3,
		false, // dropUnusedColumns
		backupEnabled,
	)
	require.NoError(t, err)

	storage, err := NewStorage(config, registry, db, s3, backupEnabled)
	require.NoError(t, err)

	return storage
}

////////////////////////////////////////////////////////////////////////////////

type fixture struct {
	t             *testing.T
	ctx           context.Context
	cancel        context.CancelFunc
	db            *persistence.YDBClient
	s3            *persistence.S3Client
	config        *snapshot_config.SnapshotConfig
	storage       Storage
	backupEnabled bool
}

// Reads the whole queue in key order.
func (f *fixture) queuedChunks(limit int) ([]BackupChunkQueueEntry, error) {
	return f.storage.GetQueuedChunksToBackup(
		f.ctx,
		0,
		math.MaxUint64,
		nil, // after
		limit,
	)
}

func (f *fixture) teardown() {
	err := f.db.Close(f.ctx)
	require.NoError(f.t, err)
	f.cancel()
}

// A storage of the same database whose follower is another bucket: it keeps
// the chunks copied to that bucket in a table of its own.
func (f *fixture) storageWithFollowerChunksTable(name string) Storage {
	config := proto.Clone(f.config).(*snapshot_config.SnapshotConfig)
	config.FollowerChunksTableName = &name
	return newStorage(
		f.t,
		f.ctx,
		config,
		f.db,
		f.s3,
		metrics.NewEmptyRegistry(),
		f.backupEnabled,
	)
}

func createFixture(t *testing.T, backupEnabled bool) *fixture {
	ctx, cancel := context.WithCancel(test.NewContext())

	db, err := newYDB(ctx)
	require.NoError(t, err)

	s3, err := test.NewS3Client()
	require.NoError(t, err)

	storageFolder := fmt.Sprintf("storage_ydb_test/%v", t.Name())
	deleteWorkerCount := uint32(10)
	shallowCopyWorkerCount := uint32(10)
	shallowCopyInflightLimit := uint32(100)
	shardCount := uint64(2)
	compression := ""
	s3Bucket := "test"
	chunkBlobsS3KeyPrefix := t.Name()

	config := &snapshot_config.SnapshotConfig{
		StorageFolder:             &storageFolder,
		DeleteWorkerCount:         &deleteWorkerCount,
		ShallowCopyWorkerCount:    &shallowCopyWorkerCount,
		ShallowCopyInflightLimit:  &shallowCopyInflightLimit,
		ChunkBlobsTableShardCount: &shardCount,
		ChunkMapTableShardCount:   &shardCount,
		ChunkCompression:          &compression,
		S3Bucket:                  &s3Bucket,
		ChunkBlobsS3KeyPrefix:     &chunkBlobsS3KeyPrefix,
	}

	storage := newStorage(
		t,
		ctx,
		config,
		db,
		s3,
		metrics.NewEmptyRegistry(),
		backupEnabled,
	)

	return &fixture{
		t:             t,
		ctx:           ctx,
		cancel:        cancel,
		db:            db,
		s3:            s3,
		config:        config,
		storage:       storage,
		backupEnabled: backupEnabled,
	}
}

////////////////////////////////////////////////////////////////////////////////

func makeChunk(chunkIndex uint32, chunkData string) dataplane_common.Chunk {
	return dataplane_common.Chunk{
		Index: chunkIndex,
		Data:  []byte(chunkData),
	}
}

func makeZeroChunk(chunkIndex uint32) dataplane_common.Chunk {
	return dataplane_common.Chunk{
		Index: chunkIndex,
		Zero:  true,
	}
}

////////////////////////////////////////////////////////////////////////////////

type differentChunkStorageTestCase struct {
	name          string
	useS3         bool
	backupEnabled bool
}

func testCases() []differentChunkStorageTestCase {
	return []differentChunkStorageTestCase{
		{name: "ydb without backups"},
		{name: "s3 without backups", useS3: true},
		{name: "ydb with backups", backupEnabled: true},
		{name: "s3 with backups", useS3: true, backupEnabled: true},
	}
}

func testCasesWithBackupsEnabled() []differentChunkStorageTestCase {
	var cases []differentChunkStorageTestCase
	for _, testCase := range testCases() {
		if testCase.backupEnabled {
			cases = append(cases, testCase)
		}
	}
	return cases
}

func testCasesWithBackupsDisabled() []differentChunkStorageTestCase {
	var cases []differentChunkStorageTestCase
	for _, testCase := range testCases() {
		if !testCase.backupEnabled {
			cases = append(cases, testCase)
		}
	}
	return cases
}

////////////////////////////////////////////////////////////////////////////////

func checkIncremental(
	t *testing.T,
	f *fixture,
	disk *types.Disk,
	expectedSnapshotID string,
	expectedCheckpointID string,
) {

	snapshotID, checkpointID, err := f.storage.GetIncremental(f.ctx, disk)
	require.NoError(t, err)
	require.Equal(t, expectedSnapshotID, snapshotID)
	require.Equal(t, expectedCheckpointID, checkpointID)
}

type incrementalEntry struct {
	zoneID       string
	diskID       string
	snapshotID   string
	checkpointID string
}

func readIncremental(f *fixture) []incrementalEntry {
	var result []incrementalEntry

	err := f.db.Execute(
		f.ctx,
		func(ctx context.Context, session *persistence.Session) error {
			result = nil

			res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%v";

				select *
				from incremental
			`, f.db.AbsolutePath(f.config.GetStorageFolder())))
			if err != nil {
				return err
			}
			defer res.Close()

			for res.NextResultSet(ctx) {
				for res.NextRow() {
					var entry incrementalEntry
					err = res.ScanNamed(
						persistence.OptionalWithDefault("zone_id", &entry.zoneID),
						persistence.OptionalWithDefault("disk_id", &entry.diskID),
						persistence.OptionalWithDefault("snapshot_id", &entry.snapshotID),
						persistence.OptionalWithDefault("checkpoint_id", &entry.checkpointID),
					)
					require.NoError(f.t, err)
					result = append(result, entry)
				}
			}
			return nil
		},
	)
	require.NoError(f.t, err)

	return result
}

func checkBaseSnapshot(
	t *testing.T,
	ctx context.Context,
	storage Storage,
	snapshotID string,
	expectedBaseSnapshotID string,
) {

	snapshotMeta, err := storage.GetSnapshotMeta(ctx, snapshotID)
	require.NoError(t, err)
	require.EqualValues(t, expectedBaseSnapshotID, snapshotMeta.BaseSnapshotID)
}

func checkLockTaskID(
	t *testing.T,
	ctx context.Context,
	storage Storage,
	snapshotID string,
	expectedLockTaskID string,
) {

	snapshotMeta, err := storage.GetSnapshotMeta(ctx, snapshotID)
	require.NoError(t, err)
	require.EqualValues(t, expectedLockTaskID, snapshotMeta.LockTaskID)
}

////////////////////////////////////////////////////////////////////////////////

func TestCreateAndDropSchemaWithoutBackups(t *testing.T) {
	ctx := test.NewContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	config := &snapshot_config.SnapshotConfig{
		StorageFolder:                proto.String(t.Name()),
		ChunkBlobsTableShardCount:    proto.Uint64(2),
		ChunkMapTableShardCount:      proto.Uint64(2),
		ChunkBlobsStoreExternalBlobs: proto.Bool(false),
	}

	// Older releases created this table even when backups were disabled.
	err = db.CreateOrAlterTable(
		ctx,
		config.GetStorageFolder(),
		"backup_chunk_queue",
		persistence.NewCreateTableDescription(
			persistence.WithColumn(
				"snapshot_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithColumn(
				"chunk_id",
				persistence.Optional(persistence.TypeUTF8),
			),
			persistence.WithPrimaryKeyColumn("snapshot_id", "chunk_id"),
		),
		false, // dropUnusedColumns
	)
	require.NoError(t, err)

	query := fmt.Sprintf(`
        --!syntax_v1
        pragma TablePathPrefix = "%v";

        upsert into backup_chunk_queue (snapshot_id, chunk_id)
        values ("snapshot", "chunk");
    `, db.AbsolutePath(config.GetStorageFolder()))
	_, err = db.ExecuteRW(ctx, query)
	require.NoError(t, err)

	// Neither schema creation nor deletion may change the old backup table.
	err = schema.Create(
		ctx,
		config,
		db,
		nil,   // s3
		true,  // dropUnusedColumns
		false, // backupEnabled
	)
	require.NoError(t, err)

	err = schema.Drop(ctx, config, db, false /* backupEnabled */)
	require.NoError(t, err)

	query = fmt.Sprintf(`
        --!syntax_v1
        pragma TablePathPrefix = "%v";

        select chunk_id from backup_chunk_queue
        where snapshot_id = "snapshot";
    `, db.AbsolutePath(config.GetStorageFolder()))
	res, err := db.ExecuteRO(ctx, query)
	require.NoError(t, err)
	defer res.Close()

	require.True(t, res.NextResultSet(ctx))
	require.True(t, res.NextRow())

	var chunkID string
	err = res.ScanNamed(persistence.OptionalWithDefault("chunk_id", &chunkID))
	require.NoError(t, err)
	require.Equal(t, "chunk", chunkID)
}

func TestCreateSchemaWithoutBackups(t *testing.T) {
	ctx := test.NewContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	config := &snapshot_config.SnapshotConfig{
		StorageFolder:                proto.String(t.Name()),
		ChunkBlobsTableShardCount:    proto.Uint64(2),
		ChunkMapTableShardCount:      proto.Uint64(2),
		ChunkBlobsStoreExternalBlobs: proto.Bool(false),
	}

	err = schema.Create(
		ctx,
		config,
		db,
		nil,   // s3
		false, // dropUnusedColumns
		false, // backupEnabled
	)
	require.NoError(t, err)

	for _, table := range []string{
		"backup_chunk_queue",
		config.GetFollowerChunksTableName(),
		"backup_chunk_delete_queue",
		"backup_chunk_failures",
	} {
		query := fmt.Sprintf(`
            --!syntax_v1
            pragma TablePathPrefix = "%v";

            select * from %v;
        `, db.AbsolutePath(config.GetStorageFolder()), table)
		res, err := db.ExecuteRO(ctx, query)
		if err == nil {
			require.NoError(t, res.Close())
		}
		require.True(
			t,
			ydb.IsOperationErrorSchemeError(err),
			"expected missing backup table %v, got: %v",
			table,
			err,
		)
	}
}

func TestCreateSnapshot(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			snapshotMeta, err := f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)
			require.False(t, snapshotMeta.Ready)

			// Check idempotency.
			_, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)

			err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
			require.NoError(t, err)

			// Check idempotency.
			err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
			require.NoError(t, err)

			// Check idempotency.
			snapshotMeta, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)
			require.True(t, snapshotMeta.Ready)
		})
	}
}

func TestSnapshotsCreateIncrementalSnapshot(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			disk := types.Disk{
				ZoneId: "zone",
				DiskId: "disk",
			}

			snapshot1 := SnapshotMeta{
				ID:           "snapshot1",
				Disk:         &disk,
				CheckpointID: "checkpoint1",
				CreateTaskID: "create1",
			}

			created, err := f.storage.CreateSnapshot(f.ctx, snapshot1)
			require.NoError(t, err)
			require.NotNil(t, created)
			require.Empty(t, created.BaseSnapshotID)
			require.Empty(t, created.BaseCheckpointID)
			checkIncremental(t, f, &disk, "", "")

			created, err = f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
				ID: "snapshot2",
				Disk: &types.Disk{
					ZoneId: "zone",
					DiskId: "disk",
				},
				CheckpointID: "checkpoint2",
				CreateTaskID: "create2",
			})
			require.NoError(t, err)
			require.NotNil(t, created)
			require.Empty(t, created.BaseSnapshotID)
			require.Empty(t, created.BaseCheckpointID)

			err = f.storage.SnapshotCreated(f.ctx, snapshot1.ID, 0, 0, 0, nil)
			require.NoError(t, err)
			checkIncremental(t, f, &disk, "snapshot1", "checkpoint1")

			snapshot3 := SnapshotMeta{
				ID: "snapshot3",
				Disk: &types.Disk{
					ZoneId: "zone",
					DiskId: "disk",
				},
				CheckpointID: "checkpoint3",
				CreateTaskID: "create3",
			}

			created, err = f.storage.CreateSnapshot(f.ctx, snapshot3)
			require.NoError(t, err)
			require.NotNil(t, created)
			require.Equal(t, snapshot1.ID, created.BaseSnapshotID)
			require.Equal(t, snapshot1.CheckpointID, created.BaseCheckpointID)
			checkBaseSnapshot(t, f.ctx, f.storage, snapshot3.ID, snapshot1.ID)

			err = f.storage.SnapshotCreated(f.ctx, snapshot3.ID, 0, 0, 0, nil)
			require.NoError(t, err)
			checkIncremental(t, f, &disk, "snapshot3", "checkpoint3")

			snapshot4 := SnapshotMeta{
				ID: "snapshot4",
				Disk: &types.Disk{
					ZoneId: "zone",
					DiskId: "disk",
				},
				CheckpointID: "checkpoint4",
				CreateTaskID: "create4",
			}

			created, err = f.storage.CreateSnapshot(f.ctx, snapshot4)
			require.NoError(t, err)
			require.NotNil(t, created)
			require.Equal(t, snapshot3.ID, created.BaseSnapshotID)
			require.Equal(t, snapshot3.CheckpointID, created.BaseCheckpointID)
			checkBaseSnapshot(t, f.ctx, f.storage, snapshot4.ID, snapshot3.ID)

			err = f.storage.SnapshotCreated(f.ctx, snapshot4.ID, 0, 0, 0, nil)
			require.NoError(t, err)
			checkIncremental(t, f, &disk, "snapshot4", "checkpoint4")

			_, err = f.storage.DeletingSnapshot(f.ctx, snapshot1.ID, "delete1")
			require.NoError(t, err)

			_, err = f.storage.DeletingSnapshot(f.ctx, snapshot3.ID, "delete3")
			require.NoError(t, err)

			_, err = f.storage.DeletingSnapshot(f.ctx, snapshot4.ID, "delete4")
			require.NoError(t, err)
		})
	}
}

func TestSnapshotWithoutDiskIsNotWrittenToIncremental(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	_, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID:           "snapshot_without_disk",
		CreateTaskID: "create1",
	})
	require.NoError(t, err)

	err = f.storage.SnapshotCreated(f.ctx, "snapshot_without_disk", 0, 0, 0, nil)
	require.NoError(t, err)
	require.Empty(t, readIncremental(f))

	_, err = f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID: "snapshot_with_disk",
		Disk: &types.Disk{
			ZoneId: "zone",
			DiskId: "disk",
		},
		CheckpointID: "checkpoint",
		CreateTaskID: "create2",
	})
	require.NoError(t, err)

	err = f.storage.SnapshotCreated(f.ctx, "snapshot_with_disk", 0, 0, 0, nil)
	require.NoError(t, err)
	require.Equal(
		t,
		[]incrementalEntry{
			{
				zoneID:       "zone",
				diskID:       "disk",
				snapshotID:   "snapshot_with_disk",
				checkpointID: "checkpoint",
			},
		},
		readIncremental(f),
	)
}

func TestSnapshotExcludedFromIncrementalChain(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	disk := types.Disk{
		ZoneId: "zone",
		DiskId: "disk",
	}

	// A snapshot that keeps its disk and checkpoint, but stays out of the
	// incremental chain of the disk, e.g. a snapshot copied from another
	// database.
	created, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID:           "copied1",
		Disk:         &disk,
		CheckpointID: "checkpoint1",
		CreateTaskID: "create1",

		ExcludedFromIncrementalChain: true,
	})
	require.NoError(t, err)
	require.Empty(t, created.BaseSnapshotID)
	require.Empty(t, created.BaseCheckpointID)

	err = f.storage.SnapshotCreated(f.ctx, "copied1", 0, 0, 0, nil)
	require.NoError(t, err)
	require.Empty(t, readIncremental(f))

	meta, err := f.storage.GetSnapshotMeta(f.ctx, "copied1")
	require.NoError(t, err)
	require.True(t, meta.Ready)
	require.True(t, meta.ExcludedFromIncrementalChain)
	require.Equal(t, disk.ZoneId, meta.Disk.ZoneId)
	require.Equal(t, disk.DiskId, meta.Disk.DiskId)
	require.Equal(t, "checkpoint1", meta.CheckpointID)

	// It is not a base for the next snapshot of the disk.
	created, err = f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID:           "snapshot2",
		Disk:         &disk,
		CheckpointID: "checkpoint2",
		CreateTaskID: "create2",
	})
	require.NoError(t, err)
	require.Empty(t, created.BaseSnapshotID)
	require.Empty(t, created.BaseCheckpointID)

	err = f.storage.SnapshotCreated(f.ctx, "snapshot2", 0, 0, 0, nil)
	require.NoError(t, err)

	base := []incrementalEntry{
		{
			zoneID:       "zone",
			diskID:       "disk",
			snapshotID:   "snapshot2",
			checkpointID: "checkpoint2",
		},
	}
	require.Equal(t, base, readIncremental(f))

	// It gets no base, and neither replaces the base of the disk nor removes
	// it.
	created, err = f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID:           "copied3",
		Disk:         &disk,
		CheckpointID: "checkpoint3",
		CreateTaskID: "create3",

		ExcludedFromIncrementalChain: true,
	})
	require.NoError(t, err)
	require.Empty(t, created.BaseSnapshotID)
	require.Empty(t, created.BaseCheckpointID)

	err = f.storage.SnapshotCreated(f.ctx, "copied3", 0, 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, base, readIncremental(f))
}

func TestSnapshotsLocks(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			snapshot1 := SnapshotMeta{
				ID: "snapshot1",
				Disk: &types.Disk{
					ZoneId: "zone",
					DiskId: "disk",
				},
				CheckpointID: "checkpoint1",
				CreateTaskID: "create1",
			}

			created, err := f.storage.CreateSnapshot(f.ctx, snapshot1)
			require.NoError(t, err)
			require.NotNil(t, created)

			err = f.storage.SnapshotCreated(f.ctx, snapshot1.ID, 0, 0, 0, nil)
			require.NoError(t, err)

			snapshot2 := SnapshotMeta{
				ID: "snapshot2",
				Disk: &types.Disk{
					ZoneId: "zone",
					DiskId: "disk",
				},
				CheckpointID: "checkpoint2",
				CreateTaskID: "create2",
			}

			created, err = f.storage.CreateSnapshot(f.ctx, snapshot2)
			require.NoError(t, err)
			require.NotNil(t, created)

			locked, err := f.storage.LockSnapshot(f.ctx, snapshot1.ID, created.CreateTaskID)
			require.NoError(t, err)
			require.True(t, locked)
			checkLockTaskID(t, f.ctx, f.storage, snapshot1.ID, created.CreateTaskID)

			err = f.storage.SnapshotCreated(f.ctx, snapshot2.ID, 0, 0, 0, nil)
			require.NoError(t, err)

			err = f.storage.UnlockSnapshot(f.ctx, snapshot1.ID, created.CreateTaskID)
			require.NoError(t, err)
			checkLockTaskID(t, f.ctx, f.storage, snapshot1.ID, "")

			_, err = f.storage.DeletingSnapshot(f.ctx, snapshot2.ID, created.CreateTaskID)
			require.NoError(t, err)

			snapshot3 := SnapshotMeta{
				ID: "snapshot3",
				Disk: &types.Disk{
					ZoneId: "zone",
					DiskId: "disk",
				},
				CheckpointID: "checkpoint3",
				CreateTaskID: "create3",
			}

			created, err = f.storage.CreateSnapshot(f.ctx, snapshot3)
			require.NoError(t, err)
			require.NotNil(t, created)

			locked, err = f.storage.LockSnapshot(f.ctx, snapshot2.ID, created.CreateTaskID)
			require.NoError(t, err)
			require.False(t, locked)
			checkLockTaskID(t, f.ctx, f.storage, snapshot2.ID, "")

			err = f.storage.SnapshotCreated(f.ctx, snapshot3.ID, 0, 0, 0, nil)
			require.NoError(t, err)

			err = f.storage.UnlockSnapshot(f.ctx, snapshot2.ID, created.CreateTaskID)
			require.NoError(t, err)
			checkLockTaskID(t, f.ctx, f.storage, snapshot2.ID, "")

			_, err = f.storage.DeletingSnapshot(f.ctx, snapshot3.ID, "delete3")
			require.NoError(t, err)

			_, err = f.storage.DeletingSnapshot(f.ctx, snapshot1.ID, "delete1")
			require.NoError(t, err)
		})
	}
}

func requireHeldForBackup(
	t *testing.T,
	f *fixture,
	snapshotID string,
	taskID string,
) {

	held, err := f.storage.HoldSnapshotForBackup(f.ctx, snapshotID, taskID)
	require.NoError(t, err)
	require.True(t, held)
}

func requireNotHeldForBackup(
	t *testing.T,
	f *fixture,
	snapshotID string,
	taskID string,
) {

	held, err := f.storage.HoldSnapshotForBackup(f.ctx, snapshotID, taskID)
	require.NoError(t, err)
	require.False(t, held)
}

func TestSnapshotBackupHoldIsIdempotentAndOwnedByOneCopy(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	_, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{ID: "snapshot", CreateTaskID: "create"})
	require.NoError(t, err)
	require.NoError(t, f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil))

	// The backup hold is independent of the lock of incremental snapshots.
	locked, err := f.storage.LockSnapshot(f.ctx, "snapshot", "incremental")
	require.NoError(t, err)
	require.True(t, locked)
	for i := 0; i != 2; i++ {
		requireHeldForBackup(t, f, "snapshot", "copy")
	}
	require.NoError(t, f.storage.UnlockSnapshot(f.ctx, "snapshot", "incremental"))

	// Another copy waits for the current one.
	_, err = f.storage.HoldSnapshotForBackup(f.ctx, "snapshot", "next")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	require.NoError(t, f.storage.ReleaseSnapshotForBackup(f.ctx, "snapshot", "next"))

	_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	for i := 0; i != 2; i++ {
		require.NoError(t, f.storage.ReleaseSnapshotForBackup(f.ctx, "snapshot", "copy"))
	}
	_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
	require.NoError(t, err)
	requireNotHeldForBackup(t, f, "snapshot", "next")
}

func TestSnapshotBackupHoldPreservesInheritedChunks(t *testing.T) {
	for _, testCase := range testCasesWithBackupsEnabled() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunkID, err := f.storage.WriteChunk(
				f.ctx, "", "source", makeChunk(0, "abc"), testCase.useS3,
			)
			require.NoError(t, err)
			_, err = f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
				ID:           "copy",
				CreateTaskID: "create",
			})
			require.NoError(t, err)
			err = f.storage.ShallowCopySnapshot(f.ctx, "source", "copy", 0, nil)
			require.NoError(t, err)
			err = f.storage.SnapshotCreated(f.ctx, "copy", 3, 3, 1, nil)
			require.NoError(t, err)
			requireHeldForBackup(t, f, "copy", "backup")

			_, err = f.storage.DeletingSnapshot(f.ctx, "source", "delete")
			require.NoError(t, err)
			err = f.storage.DeleteSnapshotData(f.ctx, "source")
			require.NoError(t, err)
			_, err = f.storage.DeletingSnapshot(f.ctx, "copy", "delete")
			require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

			blob, err := f.storage.ReadChunkBlob(f.ctx, chunkID, testCase.useS3)
			require.NoError(t, err)
			require.Equal(t, []byte("abc"), blob.Data)
			err = f.storage.ReleaseSnapshotForBackup(f.ctx, "copy", "backup")
			require.NoError(t, err)
			_, err = f.storage.DeletingSnapshot(f.ctx, "copy", "delete")
			require.NoError(t, err)
			require.NoError(t, f.storage.DeleteSnapshotData(f.ctx, "copy"))
			_, err = f.storage.ReadChunkBlob(f.ctx, chunkID, testCase.useS3)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
		})
	}
}

func TestSnapshotBackupHoldRejectsUnavailableSnapshot(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	requireNotHeldForBackup(t, f, "missing", "backup")

	_, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID:           "snapshot",
		CreateTaskID: "create",
	})
	require.NoError(t, err)
	requireNotHeldForBackup(t, f, "snapshot", "backup")

	err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
	require.NoError(t, err)
	_, err = f.storage.HoldSnapshotForBackup(f.ctx, "snapshot", "")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
	require.NoError(t, err)
	requireNotHeldForBackup(t, f, "snapshot", "backup")
}

func TestSnapshotBackupHoldRacesWithDeletion(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	for i := 0; i != 10; i++ {
		snapshotID := fmt.Sprintf("snapshot%v", i)
		_, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
			ID:           snapshotID,
			CreateTaskID: "create",
		})
		require.NoError(t, err)
		err = f.storage.SnapshotCreated(f.ctx, snapshotID, 0, 0, 0, nil)
		require.NoError(t, err)

		start := make(chan struct{})
		type holdResult struct {
			held bool
			err  error
		}
		hold := make(chan holdResult, 1)
		deleted := make(chan error, 1)
		go func() {
			<-start
			held, err := f.storage.HoldSnapshotForBackup(f.ctx, snapshotID, "backup")
			hold <- holdResult{held, err}
		}()
		go func() {
			<-start
			_, err := f.storage.DeletingSnapshot(f.ctx, snapshotID, "delete")
			deleted <- err
		}()
		close(start)

		result, deleteErr := <-hold, <-deleted
		require.NoError(t, result.err)
		if result.held {
			require.True(
				t,
				errors.Is(deleteErr, errors.NewInterruptExecutionError()),
			)
			err = f.storage.ReleaseSnapshotForBackup(
				f.ctx,
				snapshotID,
				"backup",
			)
			require.NoError(t, err)
			_, err = f.storage.DeletingSnapshot(f.ctx, snapshotID, "delete")
			require.NoError(t, err)
		} else {
			require.NoError(t, deleteErr)
		}
	}
}

func requireNotHeldForExport(
	t *testing.T,
	f *fixture,
	snapshotID string,
	taskID string,
	reason string,
) {

	err := f.storage.HoldSnapshotForExport(f.ctx, snapshotID, taskID)
	var notReady *SnapshotNotReadyError
	require.ErrorAs(t, err, &notReady)
	require.Equal(t, reason, notReady.Reason)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestSnapshotExportHoldIsIdempotentAndOwnedByOneExport(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	requireNotHeldForExport(t, f, "missing", "export", "not found")
	_, err := f.storage.CreateSnapshot(
		f.ctx,
		SnapshotMeta{ID: "snapshot", CreateTaskID: "create"},
	)
	require.NoError(t, err)
	requireNotHeldForExport(t, f, "snapshot", "export", "not ready")
	err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
	require.NoError(t, err)

	err = f.storage.HoldSnapshotForExport(f.ctx, "snapshot", "")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// The export hold is independent of the lock of incremental snapshots.
	locked, err := f.storage.LockSnapshot(f.ctx, "snapshot", "incremental")
	require.NoError(t, err)
	require.True(t, locked)
	for i := 0; i != 2; i++ {
		err = f.storage.HoldSnapshotForExport(f.ctx, "snapshot", "export")
		require.NoError(t, err)
	}
	require.NoError(t, f.storage.UnlockSnapshot(f.ctx, "snapshot", "incremental"))

	// Another export fails and cannot release the hold of the current one.
	requireExportInProgress := func() {
		err := f.storage.HoldSnapshotForExport(f.ctx, "snapshot", "next")
		var inProgress *SnapshotExportInProgressError
		require.ErrorAs(t, err, &inProgress)
		require.Equal(t, "export", inProgress.TaskID)
		require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	}
	requireExportInProgress()
	err = f.storage.ReleaseSnapshotForExport(f.ctx, "snapshot", "next")
	require.NoError(t, err)
	requireExportInProgress()

	for i := 0; i != 2; i++ {
		err = f.storage.ReleaseSnapshotForExport(f.ctx, "snapshot", "export")
		require.NoError(t, err)
	}
	require.NoError(t, f.storage.HoldSnapshotForExport(f.ctx, "snapshot", "next"))
}

// Deletion marks the snapshot at once, so that the export stops, and ends only
// after the export releases the snapshot.
func TestSnapshotDeletionWaitsUntilExportStops(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	_, err := f.storage.CreateSnapshot(
		f.ctx,
		SnapshotMeta{ID: "snapshot", CreateTaskID: "create"},
	)
	require.NoError(t, err)
	require.NoError(t, f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil))
	err = f.storage.HoldSnapshotForExport(f.ctx, "snapshot", "export")
	require.NoError(t, err)

	for i := 0; i != 2; i++ {
		_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
		require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	}

	// The export sees the mark, and no export holds the snapshot again.
	_, err = f.storage.CheckSnapshotReady(f.ctx, "snapshot")
	var notReady *SnapshotNotReadyError
	require.ErrorAs(t, err, &notReady)
	requireNotHeldForExport(t, f, "snapshot", "export", "not ready")
	requireNotHeldForExport(t, f, "snapshot", "next", "not ready")

	// The data is queued for collection once.
	toDelete, err := f.storage.GetSnapshotsToDelete(
		f.ctx,
		time.Now().Add(time.Minute),
		100,
	)
	require.NoError(t, err)
	require.Len(t, toDelete, 1)
	require.Equal(t, "snapshot", toDelete[0].SnapshotId)

	err = f.storage.ReleaseSnapshotForExport(f.ctx, "snapshot", "export")
	require.NoError(t, err)
	deleting, err := f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
	require.NoError(t, err)
	require.Equal(t, "snapshot", deleting.ID)
}

func TestDeletingSnapshot(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			_, err := f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)

			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

			// Check idempotency.
			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			_, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

			// Check idempotency.
			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			_, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

			err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
		})
	}
}

func TestDeleteSnapshotWithoutBackups(t *testing.T) {
	for _, testCase := range testCasesWithBackupsDisabled() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunkID := createSnapshotWithChunk(f, "snapshot", testCase.useS3)
			deleteSnapshot(f, "snapshot")

			require.Empty(t, readChunkBlobsFromYDB(f, chunkID))
		})
	}
}

func TestDeletingSnapshotWithoutBackups(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	_, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{
		ID:           "snapshot",
		CreateTaskID: "create",
	})
	require.NoError(t, err)

	err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
	require.NoError(t, err)
	requireHeldForBackup(t, f, "snapshot", "copy")

	// An unfinished backup blocks deletion while backups are enabled.
	_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	storage, err := NewStorage(
		f.config,
		metrics.NewEmptyRegistry(),
		f.db,
		f.s3,
		false, // backupEnabled
	)
	require.NoError(t, err)

	// After disabling backups, the saved backup task must not block deletion.
	_, err = storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
	require.NoError(t, err)
}

func TestDeleteNonexistentSnapshot(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			_, err := f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			err = f.storage.SnapshotCreated(f.ctx, "snapshot", 0, 0, 0, nil)
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			// Check idempotency.
			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			_, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
		})
	}
}

func TestClearDeletingSnapshots(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			_, err := f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)

			deletingAt := time.Now() // not exactly precise
			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "task")
			require.NoError(t, err)

			deletingBefore := deletingAt.Add(-time.Microsecond)

			toDelete, err := f.storage.GetSnapshotsToDelete(f.ctx, deletingBefore, 100500)
			require.NoError(t, err)
			require.Empty(t, toDelete)

			deletingBefore = time.Now()

			toDelete, err = f.storage.GetSnapshotsToDelete(f.ctx, deletingBefore, 100500)
			require.NoError(t, err)
			require.Equal(t, 1, len(toDelete))
			require.Equal(t, "snapshot", toDelete[0].SnapshotId)

			// Check idempotency.
			toDelete, err = f.storage.GetSnapshotsToDelete(f.ctx, deletingBefore, 100500)
			require.NoError(t, err)
			require.Equal(t, 1, len(toDelete))
			require.Equal(t, "snapshot", toDelete[0].SnapshotId)

			err = f.storage.ClearDeletingSnapshots(f.ctx, toDelete)
			require.NoError(t, err)

			// Check idempotency.
			err = f.storage.ClearDeletingSnapshots(f.ctx, toDelete)
			require.NoError(t, err)

			deletingBefore = time.Now()

			toDelete, err = f.storage.GetSnapshotsToDelete(f.ctx, deletingBefore, 100500)
			require.NoError(t, err)
			require.Empty(t, toDelete)

			_, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)
		})
	}
}

func TestDeleteSnapshotData(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			dataChunk := makeChunk(0, "abc")
			dataChunkID, err := f.storage.WriteChunk(f.ctx, "", "snapshot", dataChunk, testCase.useS3)
			require.NoError(t, err)

			zeroChunk := makeZeroChunk(1)
			zeroChunkID, err := f.storage.WriteChunk(f.ctx, "", "snapshot", zeroChunk, testCase.useS3)
			require.NoError(t, err)

			err = f.storage.DeleteSnapshotData(f.ctx, "snapshot")
			require.NoError(t, err)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, dataChunkID, zeroChunkID)
			require.Equal(t, 0, len(chunkBlobs))

			chunkMapEntries := readChunkMap(f, "snapshot")
			require.Equal(t, 0, len(chunkMapEntries))
		})
	}
}

func TestShallowCopySnapshot(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk1 := makeChunk(0, "abc")
			chunkID1, err := f.storage.WriteChunk(f.ctx, "", "src", chunk1, testCase.useS3)
			require.NoError(t, err)
			chunk2 := makeChunk(1, "qwe")
			chunkID2, err := f.storage.WriteChunk(f.ctx, "", "src", chunk2, testCase.useS3)
			require.NoError(t, err)
			chunk3 := makeChunk(10, "aaa")
			chunkID3, err := f.storage.WriteChunk(f.ctx, "", "src", chunk3, testCase.useS3)
			require.NoError(t, err)
			chunk4 := dataplane_common.Chunk{
				Index: 11,
				Zero:  true,
			}
			chunkID4, err := f.storage.WriteChunk(f.ctx, "", "src", chunk4, testCase.useS3)
			require.NoError(t, err)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID1, chunkID2, chunkID3, chunkID4)
			require.Equal(t, sortChunks([]chunkBlob{
				{chunkID1, 1, []byte("abc")},
				{chunkID2, 1, []byte("qwe")},
				{chunkID3, 1, []byte("aaa")},
			}), chunkBlobs)

			chunkMapEntries := readChunkMap(f, "src")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("src"), "src", 0, chunkID1, testCase.useS3},
				{makeShardID("src"), "src", 1, chunkID2, testCase.useS3},
				{makeShardID("src"), "src", 10, chunkID3, testCase.useS3},
				{makeShardID("src"), "src", 11, chunkID4, false},
			}), chunkMapEntries)

			err = f.storage.ShallowCopySnapshot(f.ctx, "src", "dst", 0, nil)
			require.NoError(t, err)

			chunkBlobs = readChunkBlobs(f, testCase.useS3, chunkID1, chunkID2, chunkID3, chunkID4)
			require.Equal(t, sortChunks([]chunkBlob{
				{chunkID1, 2, []byte("abc")},
				{chunkID2, 2, []byte("qwe")},
				{chunkID3, 2, []byte("aaa")},
			}), chunkBlobs)

			chunkMapEntries = readChunkMap(f, "dst")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("dst"), "dst", 0, chunkID1, testCase.useS3},
				{makeShardID("dst"), "dst", 1, chunkID2, testCase.useS3},
				{makeShardID("dst"), "dst", 10, chunkID3, testCase.useS3},
				{makeShardID("dst"), "dst", 11, chunkID4, false},
			}), chunkMapEntries)

			// Check idempotency.
			err = f.storage.ShallowCopySnapshot(f.ctx, "src", "dst", 0, nil)
			require.NoError(t, err)

			chunkBlobs = readChunkBlobs(f, testCase.useS3, chunkID1, chunkID2, chunkID3, chunkID4)
			require.Equal(t, sortChunks([]chunkBlob{
				{chunkID1, 2, []byte("abc")},
				{chunkID2, 2, []byte("qwe")},
				{chunkID3, 2, []byte("aaa")},
			}), chunkBlobs)

			chunkMapEntries = readChunkMap(f, "dst")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("dst"), "dst", 0, chunkID1, testCase.useS3},
				{makeShardID("dst"), "dst", 1, chunkID2, testCase.useS3},
				{makeShardID("dst"), "dst", 10, chunkID3, testCase.useS3},
				{makeShardID("dst"), "dst", 11, chunkID4, false},
			}), chunkMapEntries)
		})
	}
}

func TestDeleteCopiedSnapshot(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeChunk(0, "abc")
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "src", chunk, testCase.useS3)
			require.NoError(t, err)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, chunkBlobs, []chunkBlob{
				{chunkID, 1, []byte("abc")},
			})

			chunkMapEntries := readChunkMap(f, "src")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("src"), "src", 0, chunkID, testCase.useS3},
			}), chunkMapEntries)

			err = f.storage.ShallowCopySnapshot(f.ctx, "src", "dst", 0, nil)
			require.NoError(t, err)

			chunkBlobs = readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, chunkBlobs, []chunkBlob{
				{chunkID, 2, []byte("abc")},
			})

			chunkMapEntries = readChunkMap(f, "dst")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("dst"), "dst", 0, chunkID, testCase.useS3},
			}), chunkMapEntries)

			err = f.storage.DeleteSnapshotData(f.ctx, "dst")
			require.NoError(t, err)

			chunkBlobs = readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, chunkBlobs, []chunkBlob{
				{chunkID, 1, []byte("abc")},
			})

			chunkMapEntries = readChunkMap(f, "dst")
			require.Equal(t, 0, len(chunkMapEntries))
		})
	}
}

func TestDeleteCopiedSnapshotSource(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeChunk(0, "abc")
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "src", chunk, testCase.useS3)
			require.NoError(t, err)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, chunkBlobs, []chunkBlob{
				{chunkID, 1, []byte("abc")},
			})

			chunkMapEntries := readChunkMap(f, "src")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("src"), "src", 0, chunkID, testCase.useS3},
			}), chunkMapEntries)

			err = f.storage.ShallowCopySnapshot(f.ctx, "src", "dst", 0, nil)
			require.NoError(t, err)

			chunkBlobs = readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, chunkBlobs, []chunkBlob{
				{chunkID, 2, []byte("abc")},
			})

			chunkMapEntries = readChunkMap(f, "dst")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("dst"), "dst", 0, chunkID, testCase.useS3},
			}), chunkMapEntries)

			err = f.storage.DeleteSnapshotData(f.ctx, "src")
			require.NoError(t, err)

			chunkBlobs = readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, []chunkBlob{
				{chunkID, 1, []byte("abc")},
			}, chunkBlobs)

			chunkMapEntries = readChunkMap(f, "src")
			require.Equal(t, 0, len(chunkMapEntries))
		})
	}
}

func TestShallowCopySnapshotWithRandomFailure(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunkCount := uint32(1000)

			rand.Seed(time.Now().UnixNano())

			chunks := make([]string, 0)
			expectedChunkBlobs := make([]chunkBlob, 0)
			expectedChunkMapEntries := make([]chunkMapEntry, 0)

			workerCount := uint32(10)
			chunksPerWorker := chunkCount / workerCount

			var workerMutex sync.Mutex
			var wg sync.WaitGroup

			for i := uint32(0); i < workerCount; i++ {
				wg.Add(1)
				i := i

				go func() {
					defer wg.Done()

					for j := i * chunksPerWorker; j < (i+1)*chunksPerWorker; j++ {
						var chunk dataplane_common.Chunk

						data := []byte(fmt.Sprintf("chunk-%v", j))
						chunk = dataplane_common.Chunk{Index: j, Data: data}

						chunkID, err := f.storage.WriteChunk(f.ctx, "", "src", chunk, testCase.useS3)
						require.NoError(t, err)

						workerMutex.Lock()

						chunks = append(chunks, chunkID)

						expectedChunkBlobs = append(expectedChunkBlobs, chunkBlob{
							chunkID: chunkID,
							refcnt:  2,
							data:    data,
						})

						expectedChunkMapEntries = append(expectedChunkMapEntries, chunkMapEntry{
							shardID:    makeShardID("dst"),
							snapshotID: "dst",
							chunkIndex: j,
							chunkID:    chunkID,
							storedInS3: testCase.useS3,
						})

						workerMutex.Unlock()
					}
				}()
			}

			wg.Wait()

			milestoneChunkIndex := uint32(0)
			attemptIndex := 0

			attempt := func() error {
				logging.Info(
					f.ctx,
					"Attempt #%v, milestoneChunkIndex=%v",
					attemptIndex,
					milestoneChunkIndex,
				)

				copyCtx, cancelCopyCtx := context.WithCancel(f.ctx)
				defer cancelCopyCtx()

				rand.Seed(time.Now().UnixNano())

				go func() {
					for {
						select {
						case <-copyCtx.Done():
							return
						case <-time.After(time.Second):
							if rand.Intn(5) == 0 {
								logging.Info(f.ctx, "Cancelling copy context...")
								cancelCopyCtx()
							}
						}
					}
				}()

				err := f.storage.ShallowCopySnapshot(
					copyCtx,
					"src",
					"dst",
					milestoneChunkIndex,
					func(ctx context.Context, milestoneIndex uint32) error {
						milestoneChunkIndex = milestoneIndex

						logging.Info(
							ctx,
							"Updating progress, milestoneChunkIndex=%v",
							milestoneChunkIndex,
						)

						if rand.Intn(2) == 0 {
							return errors.NewRetriableErrorf(
								"emulated saveProgress error",
							)
						}

						return nil
					},
				)

				return err
			}

			for {
				err := attempt()
				if err == nil {
					break
				}

				if errors.CanRetry(err) {
					logging.Warn(f.ctx, "Attempt #%v failed: %v", attemptIndex, err)
					attemptIndex++
					continue
				}

				require.NoError(t, err)
			}

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunks...)
			require.Equal(t, sortChunks(expectedChunkBlobs), chunkBlobs)

			chunkMapEntries := readChunkMap(f, "dst")
			require.Equal(t, sortChunkMapEntries(expectedChunkMapEntries), chunkMapEntries)
		})
	}
}

func TestWriteChunk(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeChunk(0, "data")
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "snapshot", chunk, testCase.useS3)
			require.NoError(t, err)

			entries, errors := f.storage.ReadChunkMap(f.ctx, "snapshot", 0)

			actual := make([]ChunkMapEntry, 0)
			for a := range entries {
				actual = append(actual, a)
			}
			require.NoError(t, <-errors)

			require.Equal(t, []ChunkMapEntry{{0, chunkID, testCase.useS3}}, actual)
		})
	}
}

func TestReadChunkMapRange(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()
	var expected []ChunkMapEntry
	for _, index := range []uint32{0, 1, 2, 4} {
		chunkID, err := f.storage.WriteChunk(
			f.ctx, "", "snapshot", makeChunk(index, "data"), false,
		)
		require.NoError(t, err)
		if index >= 1 && index < 4 {
			expected = append(expected, ChunkMapEntry{index, chunkID, false})
		}
	}

	reader := f.storage.(ChunkMapRangeReader)
	entries, errors := reader.ReadChunkMapRange(f.ctx, "snapshot", 1, 4)
	var actual []ChunkMapEntry
	for entry := range entries {
		actual = append(actual, entry)
	}

	require.NoError(t, <-errors)
	require.Equal(t, expected, actual)
}

func TestReadChunkMapEmptyAndInvalidRangesDoNotQueryYDB(t *testing.T) {
	reader := &storageYDB{} // No DB: empty and invalid ranges must not query it.
	for _, tc := range []struct {
		start   uint32
		end     uint32
		invalid bool
	}{
		{0, 0, false},
		{math.MaxUint32, math.MaxUint32, false},
		{2, 1, true},
	} {
		entries, errors := reader.ReadChunkMapRange(
			context.Background(), "snapshot", tc.start, tc.end,
		)
		for entry := range entries {
			t.Fatalf("unexpected entry %v", entry)
		}

		err := <-errors
		if tc.invalid {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestWriteChunkIdempotency(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeChunk(0, "data")
			chunkID1, err := f.storage.WriteChunk(f.ctx, "", "snapshot", chunk, testCase.useS3)
			require.NoError(t, err)

			chunkID2, err := f.storage.WriteChunk(f.ctx, "", "snapshot", chunk, testCase.useS3)
			require.NoError(t, err)

			require.Equal(t, chunkID1, chunkID2)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID1, chunkID2)
			require.Equal(t, sortChunks([]chunkBlob{
				{chunkID1, 1, []byte("data")},
			}), chunkBlobs)

			chunkMapEntries := readChunkMap(f, "snapshot")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("snapshot"), "snapshot", 0, chunkID1, testCase.useS3},
			}), chunkMapEntries)
		})
	}
}

func TestFlattenChunkData(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := dataplane_common.Chunk{
				Index: 0,
				Data:  []byte("abcdef"),
			}

			chunkID, err := f.storage.WriteChunk(f.ctx, "", "test", chunk, testCase.useS3)
			require.NoError(t, err)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, chunkBlobs, []chunkBlob{
				{chunkID, 1, []byte("abcdef")},
			})
		})
	}
}

func TestReadChunk(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			snapshotID := "test"
			chunk := makeChunk(0, "abc")
			chunkID, err := f.storage.WriteChunk(f.ctx, "", snapshotID, chunk, testCase.useS3)
			require.NoError(t, err)

			chunkMapEntries := readChunkMap(f, snapshotID)
			require.Len(t, chunkMapEntries, 1)

			readChunk := dataplane_common.Chunk{
				ID:         chunkID,
				Data:       make([]byte, len(chunk.Data)),
				StoredInS3: chunkMapEntries[0].storedInS3,
			}
			err = f.storage.ReadChunk(f.ctx, &readChunk)
			require.NoError(t, err)
			require.Equal(t, chunk.Data, readChunk.Data)
		})
	}
}

func TestReadNonExistentChunk(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			readChunk := dataplane_common.Chunk{
				ID:         "nonexistent",
				Data:       make([]byte, 10000),
				StoredInS3: testCase.useS3,
			}
			err := f.storage.ReadChunk(f.ctx, &readChunk)
			require.Error(t, err)
			require.ErrorContains(t, err, "not found")
		})
	}
}

func TestWriteZeroChunk(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeZeroChunk(0)
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "snapshot", chunk, testCase.useS3)
			require.NoError(t, err)
			require.Equal(t, "", chunkID)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, 0, len(chunkBlobs))

			chunkMapEntries := readChunkMap(f, "snapshot")
			require.Equal(t, []chunkMapEntry{
				{makeShardID("snapshot"), "snapshot", 0, "", false},
			}, chunkMapEntries)
		})
	}
}

func TestShallowCopyZeroChunk(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeZeroChunk(0)
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "src", chunk, testCase.useS3)
			require.NoError(t, err)

			err = f.storage.ShallowCopySnapshot(f.ctx, "src", "dst", 0, nil)
			require.NoError(t, err)

			chunkBlobs := readChunkBlobs(f, testCase.useS3, chunkID)
			require.Equal(t, 0, len(chunkBlobs))

			chunkMapEntries := readChunkMap(f, "dst")
			require.Equal(t, sortChunkMapEntries([]chunkMapEntry{
				{makeShardID("dst"), "dst", 0, "", false},
			}), chunkMapEntries)
		})
	}
}

func TestCheckSnapshotReady(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			var notReady *SnapshotNotReadyError
			_, err := f.storage.CheckSnapshotReady(f.ctx, "snapshot")
			require.ErrorAs(t, err, &notReady)
			require.Equal(t, "not found", notReady.Reason)
			require.False(t, errors.CanRetry(err))

			_, err = f.storage.CreateSnapshot(
				f.ctx,
				SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)

			_, err = f.storage.CheckSnapshotReady(f.ctx, "snapshot")
			require.ErrorAs(t, err, &notReady)
			require.Equal(t, "not ready", notReady.Reason)

			diskSize := uint64(2 * 1024 * 1024)
			chunkCount := uint32(2)

			err = f.storage.SnapshotCreated(f.ctx, "snapshot", diskSize, diskSize, chunkCount, nil)
			require.NoError(t, err)

			resource, err := f.storage.CheckSnapshotReady(f.ctx, "snapshot")
			require.NoError(t, err)
			require.Equal(t, diskSize, resource.Size)
			require.Equal(t, diskSize, resource.StorageSize)
			require.Equal(t, chunkCount, resource.ChunkCount)
		})
	}
}

func TestChunkChecksumMismatch(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunk := makeChunk(0, "abc")
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "test", chunk, testCase.useS3)
			require.NoError(t, err)

			updateBlobChecksum(f, chunkID, 1111111111, testCase.useS3)

			readChunk := dataplane_common.Chunk{
				ID:         chunkID,
				Data:       make([]byte, len(chunk.Data)),
				StoredInS3: testCase.useS3,
			}
			err = f.storage.ReadChunk(f.ctx, &readChunk)
			require.Error(t, err)
			require.Contains(t, err.Error(), "chunk checksum mismatch")
		})
	}
}

func TestS3BlobMetadataMissing(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	chunk := makeChunk(0, "abc")
	chunkID, err := f.storage.WriteChunk(f.ctx, "", "test", chunk, true /* useS3 */)
	require.NoError(t, err)

	clearS3BlobMetadata(f, chunkID)

	readChunk := dataplane_common.Chunk{
		ID:         chunkID,
		Data:       make([]byte, len(chunk.Data)),
		StoredInS3: true,
	}
	err = f.storage.ReadChunk(f.ctx, &readChunk)
	require.Error(t, err)
	require.Contains(t, err.Error(), "s3 object metadata is missing")
}

func TestChunkCompression(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			comp := "lz4"
			f.config.ChunkCompression = &comp
			f.storage = newStorage(
				t,
				f.ctx,
				f.config,
				f.db,
				f.s3,
				metrics.NewEmptyRegistry(),
				f.backupEnabled,
			)

			chunk := makeChunk(0, "abc")
			chunkID, err := f.storage.WriteChunk(f.ctx, "", "test", chunk, testCase.useS3)
			require.NoError(t, err)

			readChunk := dataplane_common.Chunk{
				ID:         chunkID,
				Data:       make([]byte, len(chunk.Data)),
				StoredInS3: testCase.useS3,
			}
			err = f.storage.ReadChunk(f.ctx, &readChunk)
			require.NoError(t, err)
			require.Equal(t, chunk.Data, readChunk.Data)
		})
	}
}

func TestReadChunkMapReturnsErrorWhenContextIsAlreadyCancelled(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			ctx, cancel := context.WithCancel(f.ctx)
			cancel()

			entries, errors := f.storage.ReadChunkMap(ctx, "snapshot", 0)
			require.NotNil(t, entries, errors)

			err := <-errors
			require.Error(t, err)
			require.Contains(t, err.Error(), "context canceled")
		})
	}
}

func TestGetDataChunkCount(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			chunks := []string{
				"qwe", "", "abc", "aaa", "", "asd",
			}

			for i, data := range chunks {
				var chunk dataplane_common.Chunk

				if len(data) != 0 {
					chunk = makeChunk(uint32(i), data)
				} else {
					chunk = makeZeroChunk(uint32(i))
				}
				_, err := f.storage.WriteChunk(f.ctx, "", "snapshot", chunk, testCase.useS3)
				require.NoError(t, err)
			}

			chunkCount, err := f.storage.GetDataChunkCount(f.ctx, "snapshot")
			require.NoError(t, err)
			require.Equal(t, uint64(4), chunkCount)
		})
	}
}

func TestCompressionMetricsCollection(t *testing.T) {
	for _, testCase := range testCases() {
		t.Run(
			testCase.name, func(t *testing.T) {
				f := createFixture(t, testCase.backupEnabled)
				defer f.teardown()

				comp := "lz4"
				f.config.ChunkCompression = &comp
				f.config.ProbeCompressionPercentage = map[string]uint32{
					"gzip":      100,
					"zstd":      100,
					"zstd_cgo":  100,
					"lz4_block": 100,
				}
				registry := mocks.NewIgnoreUnknownCallsRegistryMock()
				histogramName := "chunkCompressionRatio"
				for compression := range f.config.ProbeCompressionPercentage {
					expectHistogramCalledOnce(
						registry,
						histogramName,
						map[string]string{"compression": compression},
					)
				}

				f.storage = newStorage(
					t,
					f.ctx,
					f.config,
					f.db,
					f.s3,
					registry,
					f.backupEnabled,
				)
				chunk := makeChunk(0, "abc")
				chunkID, err := f.storage.WriteChunk(
					f.ctx,
					"",
					"test",
					chunk,
					testCase.useS3,
				)
				require.NoError(t, err)

				readChunk := dataplane_common.Chunk{
					ID:         chunkID,
					Data:       make([]byte, len(chunk.Data)),
					StoredInS3: testCase.useS3,
				}
				err = f.storage.ReadChunk(f.ctx, &readChunk)
				require.NoError(t, err)
				require.Equal(t, chunk.Data, readChunk.Data)
			},
		)
	}
}

func expectHistogramCalledOnce(registry *mocks.RegistryMock, name string, compressionTags map[string]string) *mock.Call {
	return registry.GetHistogram(
		name,
		compressionTags,
		metrics.NewExponentialBuckets(1, 1.5, 10),
	).On(
		"RecordValue",
		mock.MatchedBy(
			func(i float64) bool {
				return true
			},
		),
	).Return(nil).Once()
}

////////////////////////////////////////////////////////////////////////////////

type ydbTestFixture struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	db     *persistence.YDBClient
	folder string
}

func newYdbTestFixture(t *testing.T) *ydbTestFixture {
	ctx, cancel := context.WithCancel(test.NewContext())
	db, err := newYDB(ctx)
	require.NoError(t, err)
	folder := fmt.Sprintf("ydb_test/%v", t.Name())
	return &ydbTestFixture{
		t:      t,
		ctx:    ctx,
		cancel: cancel,
		db:     db,
		folder: folder,
	}
}

func tableDescription() persistence.CreateTableDescription {
	optional := persistence.Optional
	return persistence.NewCreateTableDescription(
		persistence.WithColumn("shard_id", optional(persistence.TypeUint64)),
		persistence.WithColumn("chunk_id", optional(persistence.TypeUTF8)),
		persistence.WithColumn("data", optional(persistence.TypeString)),
		persistence.WithPrimaryKeyColumn("shard_id", "chunk_id"),
		persistence.WithUniformPartitions(5),
		persistence.WithExternalBlobs("rotencrypted"),
	)
}

func setupTestYdbRequestDoesNotHang(t *testing.T) {
	f := newYdbTestFixture(t)
	err := f.db.CreateOrAlterTable(
		f.ctx,
		f.folder,
		"table",
		tableDescription(),
		false, // dropUnusedColumns
	)
	require.NoError(f.t, err)
}

func (f *ydbTestFixture) teardown() {
	require.NoError(f.t, f.db.Close(f.ctx))
	f.cancel()
}

func (f *ydbTestFixture) writeChunkData(
	ctx context.Context,
	chunkIndex int,
) error {

	dataToWrite := make([]byte, 4096*1024)
	_, err := f.db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $shard_id as Uint64;
		declare $chunk_id as Utf8;
		declare $data as String;

		upsert into %v (shard_id, chunk_id, data)
		values ($shard_id, $chunk_id, $data)
	`, f.db.AbsolutePath(f.folder), "table"),
		persistence.ValueParam(
			"$shard_id", persistence.Uint64Value(uint64(chunkIndex))),
		persistence.ValueParam(
			"$chunk_id",
			persistence.UTF8Value(fmt.Sprintf("chunk_%d", chunkIndex)),
		),
		persistence.ValueParam(
			"$data",
			persistence.StringValue(dataToWrite),
		),
	)
	return err
}

////////////////////////////////////////////////////////////////////////////////

func TestYDBRequestDoesNotHang(t *testing.T) {
	// Test that reproduces the issue with hanging transactions in ydb after
	// parallel requests that write external blobs are cancelled.
	// See: https://github.com/ydb-platform/ydb-go-sdk/issues/1025
	// See: https://github.com/ydb-platform/nbs/issues/501
	// We need 50 iteration to guarantee for the bug to reproduce,
	// usually it takes less iterations.
	setupTestYdbRequestDoesNotHang(t)
	for i := 0; i < 50; i++ {
		func() {
			f := newYdbTestFixture(t)
			defer f.teardown()
			var errGrp errgroup.Group
			ctx, cancel := context.WithCancel(f.ctx)
			logging.Info(
				ctx,
				"Writing 100 chunks in parallel and cancelling the context",
			)
			for chunkIdex := 0; chunkIdex < 100; chunkIdex++ {
				chunkIndex := chunkIdex
				errGrp.Go(
					func() error {
						err := f.writeChunkData(ctx, chunkIndex)
						if err == nil {
							return nil
						}
						if strings.Contains(err.Error(), "context canceled") {
							return nil
						}

						return err
					},
				)
			}

			time.Sleep(
				common.RandomDuration(
					10*time.Millisecond,
					500*time.Millisecond,
				),
			)
			cancel()
			require.NoError(f.t, errGrp.Wait())

			logging.Info(
				f.ctx,
				"Write 100 more chunks to ensure that transactions do not hang",
			)
			transactionTimeout := time.Minute * 3
			ctx, cancel = context.WithTimeout(
				f.ctx,
				transactionTimeout,
			)
			defer cancel()

			for chunkIdex := 100; chunkIdex < 200; chunkIdex++ {
				chunkIndex := chunkIdex
				errGrp.Go(
					func() error {
						err := f.writeChunkData(ctx, chunkIndex)
						if err == nil {
							return nil
						}

						errorIsTimeout := strings.Contains(
							err.Error(),
							"context deadline exceeded",
						)
						if errorIsTimeout {
							return fmt.Errorf(
								"request to ydb took more than %v",
								transactionTimeout,
							)
						}

						return err
					},
				)
			}
			require.NoError(f.t, errGrp.Wait())
		}()
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestBackupChunkQueue(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	entries := []BackupChunkQueueEntry{
		{
			SnapshotID:   "snap1",
			ChunkID:      "t.snap1.0",
			EncryptedDEK: []byte("dek"),
		},
		{
			SnapshotID:   "snap1",
			ChunkID:      "t.snap1.1",
			EncryptedDEK: []byte("dek"),
		},
		{
			SnapshotID:   "snap2",
			ChunkID:      "t.snap2.0",
			EncryptedDEK: []byte("dek"),
		},
	}
	err := f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries[:2])
	require.NoError(t, err)

	err = f.storage.EnqueueBackupChunks(f.ctx, "snap2", entries[2:])
	require.NoError(t, err)

	err = f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries[:1])
	require.NoError(t, err)

	length, err := f.storage.GetBackupChunkQueueLength(f.ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, length)

	got, err := f.queuedChunks(2)
	require.NoError(t, err)
	require.Len(t, got, 2)

	err = f.storage.CheckBackupChunksCompleted(f.ctx, "snap1")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	err = f.storage.ChunksBackupCompleted(f.ctx, entries[:2])
	require.NoError(t, err)

	require.NoError(t, f.storage.CheckBackupChunksCompleted(f.ctx, "snap1"))
	err = f.storage.CheckBackupChunksCompleted(f.ctx, "snap2")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	err = f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries[:2])
	require.NoError(t, err)

	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Equal(t, entries[2:], got)

	err = f.storage.ChunksBackupCompleted(f.ctx, entries[2:])
	require.NoError(t, err)

	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Empty(t, got)

	length, err = f.storage.GetBackupChunkQueueLength(f.ctx)
	require.NoError(t, err)
	require.EqualValues(t, 0, length)
}

func TestBackupChunkInFollowerIsNotEnqueuedForAnotherSnapshot(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	first := BackupChunkQueueEntry{
		SnapshotID:   "snap1",
		ChunkID:      "t.creator.0",
		EncryptedDEK: []byte("dek"),
	}
	err := f.storage.EnqueueBackupChunks(
		f.ctx,
		"snap1",
		[]BackupChunkQueueEntry{first},
	)
	require.NoError(t, err)

	// Not copied yet: another snapshot enqueues the chunk too.
	second := BackupChunkQueueEntry{
		SnapshotID:   "snap2",
		ChunkID:      "t.creator.0",
		EncryptedDEK: []byte("dek"),
	}
	err = f.storage.EnqueueBackupChunks(
		f.ctx,
		"snap2",
		[]BackupChunkQueueEntry{second},
	)
	require.NoError(t, err)
	got, err := f.queuedChunks(10)
	require.NoError(t, err)
	require.ElementsMatch(t, []BackupChunkQueueEntry{first, second}, got)

	// One batch may complete the same chunk for both snapshots.
	err = f.storage.ChunksBackupCompleted(
		f.ctx,
		[]BackupChunkQueueEntry{first, second},
	)
	require.NoError(t, err)

	third := BackupChunkQueueEntry{
		SnapshotID:   "snap3",
		ChunkID:      "t.creator.0",
		EncryptedDEK: []byte("dek"),
	}
	err = f.storage.EnqueueBackupChunks(
		f.ctx,
		"snap3",
		[]BackupChunkQueueEntry{third},
	)
	require.NoError(t, err)
	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, f.storage.CheckBackupChunksCompleted(f.ctx, "snap3"))
}

// A chunk copied to one follower is unknown to the table of another: a backup
// to the other follower queues the chunk again, and marks it in its own table.
func TestBackupChunkCopiedToAnotherFollowerIsEnqueuedAgain(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	second := f.storageWithFollowerChunksTable("follower_chunks_second")

	entry := func(snapshotID string) BackupChunkQueueEntry {
		return BackupChunkQueueEntry{
			SnapshotID:   snapshotID,
			ChunkID:      "t.creator.0",
			EncryptedDEK: []byte("dek"),
		}
	}

	// Copied to the first follower.
	err := f.storage.EnqueueBackupChunks(f.ctx, "snap1", []BackupChunkQueueEntry{entry("snap1")})
	require.NoError(t, err)
	err = f.storage.ChunksBackupCompleted(f.ctx, []BackupChunkQueueEntry{entry("snap1")})
	require.NoError(t, err)

	// The first follower skips it.
	err = f.storage.EnqueueBackupChunks(f.ctx, "snap2", []BackupChunkQueueEntry{entry("snap2")})
	require.NoError(t, err)
	got, err := f.queuedChunks(10)
	require.NoError(t, err)
	require.Empty(t, got)

	// The second follower queues it.
	err = second.EnqueueBackupChunks(f.ctx, "snap2", []BackupChunkQueueEntry{entry("snap2")})
	require.NoError(t, err)
	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Equal(t, []BackupChunkQueueEntry{entry("snap2")}, got)

	// Copied to the second follower: from now on the second skips it too.
	err = second.ChunksBackupCompleted(f.ctx, []BackupChunkQueueEntry{entry("snap2")})
	require.NoError(t, err)
	err = second.EnqueueBackupChunks(f.ctx, "snap3", []BackupChunkQueueEntry{entry("snap3")})
	require.NoError(t, err)
	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestClearBackupChunks(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	entries := []BackupChunkQueueEntry{
		{
			SnapshotID:   "snap1",
			ChunkID:      "t.snap1.0",
			EncryptedDEK: []byte("dek"),
		},
		{
			SnapshotID:   "snap1",
			ChunkID:      "t.snap1.1",
			EncryptedDEK: []byte("dek"),
		},
		{
			SnapshotID:   "snap1",
			ChunkID:      "t.snap1.2",
			EncryptedDEK: []byte("dek"),
		},
		{
			SnapshotID:   "snap2",
			ChunkID:      "t.snap2.0",
			EncryptedDEK: []byte("dek"),
		},
	}
	err := f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries[:3])
	require.NoError(t, err)

	err = f.storage.EnqueueBackupChunks(f.ctx, "snap2", entries[3:])
	require.NoError(t, err)

	err = f.storage.ChunksBackupCompleted(f.ctx, entries[:2])
	require.NoError(t, err)

	err = f.storage.ChunksBackupCompleted(f.ctx, entries[3:])
	require.NoError(t, err)

	got, err := f.queuedChunks(10)
	require.NoError(t, err)
	require.Equal(t, entries[2:3], got)

	length, err := f.storage.GetBackupChunkQueueLength(f.ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, length)

	// Only the chunk still queued is cleared; the copied ones left the queue.
	for _, expected := range []int{1, 0} {
		cleared, err := f.storage.ClearBackupChunks(
			f.ctx,
			"snap1",
			1, // limit
		)
		require.NoError(t, err)
		require.Equal(t, expected, cleared)
	}

	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Empty(t, got)
	require.NoError(t, f.storage.CheckBackupChunksCompleted(f.ctx, "snap1"))

	// The next attempt enqueues the cleared chunk that was not copied; the
	// copied ones are already in the follower.
	err = f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries[:3])
	require.NoError(t, err)
	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Equal(t, entries[2:3], got)

	cleared, err := f.storage.ClearBackupChunks(
		f.ctx,
		"snap2",
		10, // limit
	)
	require.NoError(t, err)
	require.Zero(t, cleared)
}

func TestBackupChunkQueueKeysChunksByShard(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	var entries []BackupChunkQueueEntry
	for i := 0; i < 20; i++ {
		entries = append(entries, BackupChunkQueueEntry{
			SnapshotID:   "snap1",
			ChunkID:      fmt.Sprintf("t.snap1.%v", i),
			EncryptedDEK: []byte("dek"),
		})
	}
	err := f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries)
	require.NoError(t, err)

	// Rows of one snapshot are spread over the key space, so a read from the
	// start of the table does not return them in chunk order.
	got, err := f.queuedChunks(20)
	require.NoError(t, err)
	require.Len(t, got, 20)
	require.ElementsMatch(t, entries, got)
	require.NotEqual(t, entries, got)

	err = f.storage.ChunksBackupCompleted(f.ctx, entries[:19])
	require.NoError(t, err)

	err = f.storage.CheckBackupChunksCompleted(f.ctx, "snap1")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	cleared, err := f.storage.ClearBackupChunks(f.ctx, "snap1", 10)
	require.NoError(t, err)
	require.Equal(t, 1, cleared)

	require.NoError(t, f.storage.CheckBackupChunksCompleted(f.ctx, "snap1"))
}

func TestReadChunkBlob(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	chunk := makeChunk(0, "abc")
	chunkID, err := f.storage.WriteChunk(
		f.ctx,
		"",
		"snapshot",
		chunk,
		true, // useS3
	)
	require.NoError(t, err)

	chunkBlob, err := f.storage.ReadChunkBlob(
		f.ctx,
		chunkID,
		true, // storedInS3
	)
	require.NoError(t, err)
	stored := getS3Object(f, chunkID)
	require.Equal(t, stored.Data, chunkBlob.Data)
	require.Equal(
		t,
		*stored.Metadata["Checksum"],
		strconv.FormatUint(uint64(chunkBlob.Checksum), 10),
	)
	require.Empty(t, chunkBlob.Compression)

	_, err = f.storage.ReadChunkBlob(
		f.ctx,
		"missing",
		true, // storedInS3
	)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestReadChunkBlobStoredInYDB(t *testing.T) {
	f := createFixture(t, false /* backupEnabled */)
	defer f.teardown()

	chunk := makeChunk(0, "abc")
	chunkID, err := f.storage.WriteChunk(
		f.ctx,
		"",
		"snapshot",
		chunk,
		false, // useS3
	)
	require.NoError(t, err)

	chunkBlob, err := f.storage.ReadChunkBlob(
		f.ctx,
		chunkID,
		false, // storedInS3
	)
	require.NoError(t, err)
	require.Equal(t, chunk.Data, chunkBlob.Data)
	require.Equal(t, chunk.Checksum(), chunkBlob.Checksum)
	require.Empty(t, chunkBlob.Compression)

	_, err = f.storage.ReadChunkBlob(
		f.ctx,
		"missing",
		false, // storedInS3
	)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

////////////////////////////////////////////////////////////////////////////////

func createSnapshotWithChunk(
	f *fixture,
	snapshotID string,
	useS3 bool,
) string {

	_, err := f.storage.CreateSnapshot(f.ctx, SnapshotMeta{ID: snapshotID})
	require.NoError(f.t, err)

	chunkID, err := f.storage.WriteChunk(
		f.ctx,
		"task",
		snapshotID,
		dataplane_common.Chunk{Index: 0, Data: []byte("abc")},
		useS3,
	)
	require.NoError(f.t, err)

	err = f.storage.SnapshotCreated(
		f.ctx,
		snapshotID,
		4096, // size
		4096, // storageSize
		1,    // chunkCount
		nil,  // encryption
	)
	require.NoError(f.t, err)

	return chunkID
}

func deleteSnapshot(f *fixture, snapshotID string) {
	_, err := f.storage.DeletingSnapshot(f.ctx, snapshotID, "delete")
	require.NoError(f.t, err)

	err = f.storage.DeleteSnapshotData(f.ctx, snapshotID)
	require.NoError(f.t, err)
}

func TestBackupChunkDeleteQueue(t *testing.T) {
	for _, testCase := range testCasesWithBackupsEnabled() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			useS3 := testCase.useS3

			queued := createSnapshotWithChunk(f, "snap1", useS3)
			createSnapshotWithChunk(f, "snap2", useS3)

			entry := BackupChunkQueueEntry{
				SnapshotID:   "snap1",
				ChunkID:      queued,
				StoredInS3:   useS3,
				EncryptedDEK: []byte("dek"),
			}
			err := f.storage.EnqueueBackupChunks(
				f.ctx,
				"snap1",
				[]BackupChunkQueueEntry{entry},
			)
			require.NoError(t, err)

			// Only the chunk known to the follower is queued for deletion.
			deleteSnapshot(f, "snap1")
			deleteSnapshot(f, "snap2")

			got, err := f.storage.GetBackupChunksToDelete(f.ctx, "", 10)
			require.NoError(t, err)
			require.Equal(t, []string{queued}, got)

			length, err := f.storage.GetBackupChunkDeleteQueueLength(f.ctx)
			require.NoError(t, err)
			require.EqualValues(t, 1, length)

			// Unref is idempotent: a repeated deletion queues nothing new.
			err = f.storage.DeleteSnapshotData(f.ctx, "snap1")
			require.NoError(t, err)
			length, err = f.storage.GetBackupChunkDeleteQueueLength(f.ctx)
			require.NoError(t, err)
			require.EqualValues(t, 1, length)

			err = f.storage.BackupChunksDeleted(f.ctx, got)
			require.NoError(t, err)

			got, err = f.storage.GetBackupChunksToDelete(f.ctx, "", 10)
			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
}

// Batches read after the last chunk of the previous batch cover the queue in
// order, without gaps or repeats.
func TestBackupChunkDeleteQueueReadsInBatches(t *testing.T) {
	for _, testCase := range testCasesWithBackupsEnabled() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			useS3 := testCase.useS3

			var queued []string
			for i := 0; i < 5; i++ {
				snapshotID := fmt.Sprintf("snap%v", i)
				chunkID := createSnapshotWithChunk(f, snapshotID, useS3)
				err := f.storage.EnqueueBackupChunks(
					f.ctx,
					snapshotID,
					[]BackupChunkQueueEntry{{
						SnapshotID:   snapshotID,
						ChunkID:      chunkID,
						StoredInS3:   useS3,
						EncryptedDEK: []byte("dek"),
					}},
				)
				require.NoError(t, err)
				deleteSnapshot(f, snapshotID)
				queued = append(queued, chunkID)
			}

			sort.Strings(queued)

			var got []string
			var batchSizes []int
			after := ""
			for {
				batch, err := f.storage.GetBackupChunksToDelete(f.ctx, after, 2)
				require.NoError(t, err)
				if len(batch) == 0 {
					break
				}

				got = append(got, batch...)
				batchSizes = append(batchSizes, len(batch))
				after = batch[len(batch)-1]
			}

			require.Equal(t, []int{2, 2, 1}, batchSizes)
			require.Equal(t, queued, got)
		})
	}
}

// The last unref queues for deletion only the chunks known to the follower
// chunks table of the storage: a chunk of the old follower is left alone.
func TestBackupChunkDeleteQueueTakesFollowerChunksTableOfConfig(t *testing.T) {
	for _, testCase := range testCasesWithBackupsEnabled() {
		t.Run(testCase.name, func(t *testing.T) {
			f := createFixture(t, testCase.backupEnabled)
			defer f.teardown()

			useS3 := testCase.useS3
			second := f.storageWithFollowerChunksTable("follower_chunks_second")

			ofFirst := createSnapshotWithChunk(f, "snap1", useS3)
			ofSecond := createSnapshotWithChunk(f, "snap2", useS3)

			err := f.storage.EnqueueBackupChunks(f.ctx, "snap1", []BackupChunkQueueEntry{{
				SnapshotID:   "snap1",
				ChunkID:      ofFirst,
				StoredInS3:   useS3,
				EncryptedDEK: []byte("dek"),
			}})
			require.NoError(t, err)
			err = second.EnqueueBackupChunks(f.ctx, "snap2", []BackupChunkQueueEntry{{
				SnapshotID:   "snap2",
				ChunkID:      ofSecond,
				StoredInS3:   useS3,
				EncryptedDEK: []byte("dek"),
			}})
			require.NoError(t, err)

			// Both snapshots are deleted by the storage of the second follower.
			for _, snapshotID := range []string{"snap1", "snap2"} {
				_, err = second.DeletingSnapshot(f.ctx, snapshotID, "delete")
				require.NoError(t, err)
				err = second.DeleteSnapshotData(f.ctx, snapshotID)
				require.NoError(t, err)
			}

			got, err := second.GetBackupChunksToDelete(f.ctx, "", 10)
			require.NoError(t, err)
			require.Equal(t, []string{ofSecond}, got)
		})
	}
}

// A worker that copied a chunk after the chunk was deleted does not mark it
// as copied: the follower object is queued for deletion already.
func TestBackupChunkCompletedAfterDeletionIsNotMarkedCopied(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	chunkID := createSnapshotWithChunk(f, "snap1", false /* useS3 */)
	entry := BackupChunkQueueEntry{
		SnapshotID:   "snap1",
		ChunkID:      chunkID,
		EncryptedDEK: []byte("dek"),
	}
	err := f.storage.EnqueueBackupChunks(
		f.ctx,
		"snap1",
		[]BackupChunkQueueEntry{entry},
	)
	require.NoError(t, err)

	_, err = f.storage.ClearBackupChunks(f.ctx, "snap1", 10)
	require.NoError(t, err)
	deleteSnapshot(f, "snap1")

	err = f.storage.ChunksBackupCompleted(
		f.ctx,
		[]BackupChunkQueueEntry{entry},
	)
	require.NoError(t, err)

	// Had the chunk been marked as copied, the copy would skip it.
	other := BackupChunkQueueEntry{
		SnapshotID:   "snap2",
		ChunkID:      chunkID,
		EncryptedDEK: []byte("dek"),
	}
	err = f.storage.EnqueueBackupChunks(
		f.ctx,
		"snap2",
		[]BackupChunkQueueEntry{other},
	)
	require.NoError(t, err)

	got, err := f.queuedChunks(10)
	require.NoError(t, err)
	require.Equal(t, []BackupChunkQueueEntry{other}, got)
}

func TestBackupChunkFailed(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	// Snapshots A and B share chunk a.
	entries := []BackupChunkQueueEntry{
		{SnapshotID: "A", ChunkID: "t.a", EncryptedDEK: []byte("dek")},
		{SnapshotID: "A", ChunkID: "t.c", EncryptedDEK: []byte("dek")},
		{SnapshotID: "B", ChunkID: "t.a", EncryptedDEK: []byte("dek")},
	}
	err := f.storage.EnqueueBackupChunks(f.ctx, "A", entries[:2])
	require.NoError(t, err)
	err = f.storage.EnqueueBackupChunks(f.ctx, "B", entries[2:])
	require.NoError(t, err)

	err = f.storage.BackupChunkFailed(f.ctx, entries[1], "corrupt")
	require.NoError(t, err)

	// The failed chunk leaves the queue; the others stay.
	got, err := f.queuedChunks(10)
	require.NoError(t, err)
	require.ElementsMatch(t, []BackupChunkQueueEntry{entries[0], entries[2]}, got)

	// The backup of A fails; B only waits for its chunk.
	err = f.storage.CheckBackupChunksCompleted(f.ctx, "A")
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.Contains(t, err.Error(), "t.c")
	err = f.storage.CheckBackupChunksCompleted(f.ctx, "B")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	// Clearing A removes its queued and failed chunks, not those of B.
	cleared, err := f.storage.ClearBackupChunks(f.ctx, "A", 10)
	require.NoError(t, err)
	require.Equal(t, 1, cleared)
	require.NoError(t, f.storage.CheckBackupChunksCompleted(f.ctx, "A"))

	got, err = f.queuedChunks(10)
	require.NoError(t, err)
	require.Equal(t, entries[2:], got)
}

func TestGetQueuedChunksToBackupReadsShardRangeAfterCursor(t *testing.T) {
	f := createFixture(t, true /* backupEnabled */)
	defer f.teardown()

	var entries []BackupChunkQueueEntry
	for i := 0; i < 10; i++ {
		entries = append(entries, BackupChunkQueueEntry{
			SnapshotID:   "snap1",
			ChunkID:      fmt.Sprintf("t.snap1.%v", i),
			EncryptedDEK: []byte("dek"),
		})
	}
	err := f.storage.EnqueueBackupChunks(f.ctx, "snap1", entries)
	require.NoError(t, err)

	// The same chunk queued by another snapshot has the same shard_id.
	shared := BackupChunkQueueEntry{
		SnapshotID:   "snap2",
		ChunkID:      entries[6].ChunkID,
		EncryptedDEK: []byte("dek"),
	}
	err = f.storage.EnqueueBackupChunks(
		f.ctx,
		"snap2",
		[]BackupChunkQueueEntry{shared},
	)
	require.NoError(t, err)

	all, err := f.queuedChunks(100)
	require.NoError(t, err)
	require.Len(t, all, 11)

	// Rows come in key order: shard_id, then snapshot_id.
	sixth := -1
	for i, entry := range all {
		if entry.SnapshotID == "snap1" && entry.ChunkID == entries[6].ChunkID {
			sixth = i
		}
	}
	require.NotEqual(t, -1, sixth)
	require.Equal(t, shared, all[sixth+1])

	end := min(sixth+4, len(all))
	first := makeShardID(all[sixth].ChunkID)
	last := makeShardID(all[end-1].ChunkID)

	// A range starts at its first shard, rows of other shards are not read.
	got, err := f.storage.GetQueuedChunksToBackup(f.ctx, first, last, nil, 100)
	require.NoError(t, err)
	require.Equal(t, all[sixth:end], got)

	// Reading goes on after the last entry read, also inside one shard.
	got, err = f.storage.GetQueuedChunksToBackup(
		f.ctx,
		first,
		last,
		&all[sixth],
		1,
	)
	require.NoError(t, err)
	require.Equal(t, all[sixth+1:sixth+2], got)

	got, err = f.storage.GetQueuedChunksToBackup(
		f.ctx,
		first,
		last,
		&all[end-1],
		100,
	)
	require.NoError(t, err)
	require.Empty(t, got)
}
