package restoretests

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

func TestRestoreSnapshotOwnershipAndCleanup(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()

	st := f.storage.(storage.RestoreStorage)
	at := time.Unix(10, 0)
	meta := storage.SnapshotMeta{
		ID: "snapshot",
		Disk: &types.Disk{
			DiskId: "disk",
			ZoneId: "zone",
		},
		CheckpointID: "checkpoint",
		Size:         12,
		StorageSize:  8,
		ChunkCount:   3,
	}
	shouldProceedRestoring, err := restoreSnapshotForTest(st, f.ctx, meta, at, "owner")
	require.NoError(t, err)
	require.True(t, shouldProceedRestoring)

	shouldProceedRestoring, err = restoreSnapshotForTest(st, f.ctx, meta, at, "owner")
	require.NoError(t, err)
	require.True(t, shouldProceedRestoring)

	_, err = restoreSnapshotForTest(st, f.ctx, meta, at, "other")
	require.Error(t, err)
	require.Error(
		t,
		st.WriteRestoreChunkMap(f.ctx, meta.ID, "other", []string{"chunk"}, 1),
	)
	require.Error(
		t,
		st.WriteRestoreChunkMap(
			f.ctx,
			meta.ID,
			"owner",
			[]string{"out", "of", "bounds", "batch"},
			1,
		),
	)
	require.Error(t, st.SnapshotRestored(f.ctx, meta.ID, "owner"))
	for i := 0; i < 2; i++ {
		require.NoError(
			t,
			st.WriteRestoreChunkMap(f.ctx, meta.ID, "owner", []string{"shared", "", "shared"}, 1),
		)
	}

	require.NoError(t, st.CancelRestore(f.ctx, meta.ID, "other", 1))
	require.NoError(t, st.SnapshotRestored(f.ctx, meta.ID, "owner"))

	shouldProceedRestoring, err = st.RestoreSnapshot(f.ctx, meta.ID, "another", func(context.Context) (storage.SnapshotMeta, time.Time, error) {
		t.Fatal("Ready snapshot must not read backup metadata")

		return storage.SnapshotMeta{}, time.Time{}, nil
	})
	require.NoError(t, err)
	require.False(t, shouldProceedRestoring)

	conflict := meta
	conflict.Size++
	shouldProceedRestoring, err = restoreSnapshotForTest(st, f.ctx, conflict, at, "another")
	require.NoError(t, err)
	require.False(t, shouldProceedRestoring)

	readyMeta, err := f.storage.CheckSnapshotReady(f.ctx, meta.ID)
	require.NoError(t, err)
	require.Equal(t, "owner", readyMeta.CreateTaskID)
	require.Empty(t, readyMeta.BaseSnapshotID)
	require.Empty(t, readyMeta.BaseCheckpointID)
	require.Equal(t, meta.Size, readyMeta.Size)

	base, checkpoint, err := f.storage.GetIncremental(f.ctx, meta.Disk)
	require.NoError(t, err)
	require.Empty(t, base)
	require.Empty(t, checkpoint)

	entries, errs := f.storage.ReadChunkMap(f.ctx, meta.ID, 0)
	count := 0
	for entry := range entries {
		require.True(t, entry.StoredInS3)
		count++
	}

	require.NoError(t, <-errs)
	require.Equal(t, 3, count)
	for _, table := range []string{"chunk_blobs_v2"} {
		f.config.ChunkBlobsTableName = proto.String(table)
		require.Empty(t, readChunkBlobsFromYDB(f, "shared"))
		require.EqualValues(t, 1, referenceCount(f, table, "snapshot"))
	}

	// Cancel may also follow the final metadata write before task completion.
	require.NoError(t, st.CancelRestore(f.ctx, meta.ID, "owner", 1))
	require.NoError(t, st.CancelRestore(f.ctx, meta.ID, "owner", 1))

	actual, err := f.storage.GetSnapshotMeta(f.ctx, meta.ID)
	require.NoError(t, err)
	require.Nil(t, actual)
	for _, table := range []string{"chunk_blobs_v2"} {
		require.Zero(t, referenceCount(f, table, "snapshot"))
	}

	entries, errs = f.storage.ReadChunkMap(f.ctx, meta.ID, 0)
	for range entries {
		t.Fatal("cancelled map still exists")
	}

	require.NoError(t, <-errs)

	_, err = restoreSnapshotForTest(st, f.ctx, meta, at, "replacement")
	require.NoError(t, err)
	require.NoError(t, st.CancelRestore(f.ctx, meta.ID, "owner", 1))

	actual, err = f.storage.GetSnapshotMeta(f.ctx, meta.ID)
	require.NoError(t, err)
	require.Equal(t, "replacement", actual.CreateTaskID)
}

func TestRestoreRejectsDeletingSnapshot(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()

	st := f.storage.(storage.RestoreStorage)
	meta := storage.SnapshotMeta{ID: "deleting"}
	_, err := restoreSnapshotForTest(st, f.ctx, meta, time.Unix(10, 0), "owner")
	require.NoError(t, err)

	_, err = f.storage.DeletingSnapshot(f.ctx, meta.ID, "delete")
	require.NoError(t, err)

	_, err = restoreSnapshotForTest(st, f.ctx, meta, time.Unix(10, 0), "owner")
	require.Error(t, err)
}

func referenceCount(f *restoreFixture, table, snapshotID string) uint64 {
	res, err := f.db.ExecuteRO(
		f.ctx,
		fmt.Sprintf(
			`--!syntax_v1
 pragma TablePathPrefix = "%s";
 declare $id as Utf8;
 select count(*) from %s where referer=$id;`,
			f.db.AbsolutePath(f.config.GetStorageFolder()),
			table,
		),
		persistence.ValueParam("$id", persistence.UTF8Value(snapshotID)),
	)
	require.NoError(f.t, err)
	defer res.Close()

	require.True(f.t, res.NextResultSet(f.ctx))
	require.True(f.t, res.NextRow())

	var count uint64
	require.NoError(f.t, res.Scan(&count))
	require.NoError(f.t, res.Err())

	return count
}

type restoreFixture struct {
	t       *testing.T
	ctx     context.Context
	cancel  context.CancelFunc
	db      *persistence.YDBClient
	config  *snapshot_config.SnapshotConfig
	storage storage.Storage
}

func (f *restoreFixture) teardown() {
	require.NoError(f.t, f.db.Close(f.ctx))
	f.cancel()
}

func createRestoreFixture(t *testing.T) *restoreFixture {
	ctx, cancel := context.WithCancel(
		logging.SetLogger(context.Background(), logging.NewStderrLogger(logging.InfoLevel)),
	)
	endpoint, database := os.Getenv("YDB_ENDPOINT"), os.Getenv("YDB_DATABASE")
	require.NotEmpty(t, endpoint)
	require.NotEmpty(t, database)

	db, err := persistence.NewYDBClient(
		ctx,
		&persistence_config.PersistenceConfig{
			Endpoint: &endpoint,
			Database: &database,
			RootPath: proto.String("disk_manager"),
		},
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	config := &snapshot_config.SnapshotConfig{
		StorageFolder:                proto.String("restore_test/" + t.Name()),
		ChunkBlobsTableName:          proto.String("chunk_blobs_v2"),
		ChunkBlobsStoreExternalBlobs: proto.Bool(false),
		ChunkBlobsTableShardCount:    proto.Uint64(2),
		ChunkMapTableShardCount:      proto.Uint64(2),
	}
	require.NoError(t, schema.Create(ctx, config, db, nil, false, false))

	st, err := storage.NewStorage(config, metrics.NewEmptyRegistry(), db, nil, false)
	require.NoError(t, err)

	return &restoreFixture{
		t:       t,
		ctx:     ctx,
		cancel:  cancel,
		db:      db,
		config:  config,
		storage: st,
	}
}

type chunkBlob struct {
	chunkID string
	refcnt  uint32
}

func readChunkBlobsFromYDB(f *restoreFixture, ids ...string) []chunkBlob {
	values := make([]persistence.Value, 0, len(ids))
	for _, id := range ids {
		values = append(values, persistence.UTF8Value(id))
	}

	res, err := f.db.ExecuteRO(
		f.ctx,
		fmt.Sprintf(
			`--!syntax_v1
 pragma TablePathPrefix = "%s";
 declare $ids as List<Utf8>;
 select chunk_id, refcnt from %s where referer = "" and chunk_id in $ids;`,
			f.db.AbsolutePath(f.config.GetStorageFolder()),
			f.config.GetChunkBlobsTableName(),
		),
		persistence.ValueParam("$ids", persistence.ListValue(values...)),
	)
	require.NoError(f.t, err)
	defer res.Close()

	var chunks []chunkBlob
	for res.NextResultSet(f.ctx) {
		for res.NextRow() {
			var chunk chunkBlob
			require.NoError(
				f.t,
				res.ScanNamed(
					persistence.OptionalWithDefault("chunk_id", &chunk.chunkID),
					persistence.OptionalWithDefault("refcnt", &chunk.refcnt),
				),
			)

			chunks = append(chunks, chunk)
		}
	}

	require.NoError(f.t, res.Err())

	return chunks
}

func TestCancelPartialRestoreKeepsOtherSnapshotReferences(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()

	st := f.storage.(storage.RestoreStorage)
	for _, id := range []string{"keep", "cancel"} {
		_, err := restoreSnapshotForTest(st,
			f.ctx,
			storage.SnapshotMeta{
				ID:         id,
				ChunkCount: 3,
			},
			time.Unix(10, 0),
			id,
		)
		require.NoError(t, err)
		require.NoError(
			t,
			st.WriteRestoreChunkMap(f.ctx, id, id, []string{"shared", "shared"}, 1),
		)
	}

	// Cleanup is based on referer, rather than depending on a complete chunk map.
	_, err := f.db.ExecuteRW(
		f.ctx,
		fmt.Sprintf(
			`--!syntax_v1
 pragma TablePathPrefix = "%s";
 delete from chunk_map where snapshot_id = "cancel";`,
			f.db.AbsolutePath(f.config.GetStorageFolder()),
		),
	)
	require.NoError(t, err)
	require.NoError(t, st.CancelRestore(f.ctx, "cancel", "cancel", 1))
	for _, table := range []string{"chunk_blobs_v2"} {
		require.Zero(t, referenceCount(f, table, "cancel"))
		require.EqualValues(t, 1, referenceCount(f, table, "keep"))
	}

	meta, err := f.storage.GetSnapshotMeta(f.ctx, "keep")
	require.NoError(t, err)
	require.NotNil(t, meta)
}

func TestRestoreEmptySnapshot(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()

	st := f.storage.(storage.RestoreStorage)
	_, err := restoreSnapshotForTest(
		st,
		f.ctx,
		storage.SnapshotMeta{ID: "empty"},
		time.Unix(10, 0),
		"owner",
	)
	require.NoError(t, err)
	require.NoError(t, st.SnapshotRestored(f.ctx, "empty", "owner"))

	_, err = f.storage.CheckSnapshotReady(f.ctx, "empty")
	require.NoError(t, err)
}

func restoreSnapshotForTest(
	st storage.RestoreStorage,
	ctx context.Context,
	meta storage.SnapshotMeta,
	at time.Time,
	owner string,
) (bool, error) {

	return st.RestoreSnapshot(ctx, meta.ID, owner, func(context.Context) (storage.SnapshotMeta, time.Time, error) {
		return meta, at, nil
	})
}

func TestFinalizeRestoreChunkBlobs(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()

	childStorage := f.storage.(storage.RestoreStorage)
	for _, id := range []string{"one", "two", "failed"} {
		_, err := restoreSnapshotForTest(
			childStorage,
			f.ctx,
			storage.SnapshotMeta{ID: id, ChunkCount: 4},
			time.Unix(10, 0),
			id,
		)
		require.NoError(t, err)
		require.NoError(t, childStorage.WriteRestoreChunkMap(
			f.ctx, id, id, []string{"shared", "shared", "", id}, 1,
		))
		if id == "failed" {
			require.NoError(t, childStorage.CancelRestore(f.ctx, id, id, 1))
		} else {
			require.NoError(t, childStorage.SnapshotRestored(f.ctx, id, id))
		}
	}

	// Existing aggregate payload fields must survive count recomputation.
	table := f.config.GetChunkBlobsTableName()
	res, err := f.db.ExecuteRW(f.ctx, fmt.Sprintf(`
        --!syntax_v1
        pragma TablePathPrefix = "%s";
        upsert into %s (shard_id, chunk_id, referer, refcnt, data)
        select shard_id, chunk_id, Utf8(""), 99u, String("keep") from %s
        where chunk_id = "shared" and referer = "one";
    `, f.db.AbsolutePath(f.config.GetStorageFolder()), table, table))
	require.NoError(t, err)
	require.NoError(t, res.Close())

	masterStorage := f.storage.(storage.SnapshotsRestoreStorage)
	readMetadata := func(
		ctx context.Context, chunkID string,
	) (chunks.ChunkBlob, error) {

		return chunks.ChunkBlob{Checksum: 123, Compression: "lz4"}, nil
	}
	for i := 0; i != 2; i++ {
		require.NoError(t, masterStorage.FinalizeRestoreChunkBlobs(f.ctx, 1, readMetadata))
		actual := readChunkBlobsFromYDB(f, "shared", "one", "two", "failed")
		counts := make(map[string]uint32)
		for _, chunk := range actual {
			counts[chunk.chunkID] = chunk.refcnt
		}

		require.Equal(t, map[string]uint32{
			"shared": 2, "one": 1, "two": 1,
		}, counts)
		require.Zero(t, referenceCount(
			f, f.config.GetChunkBlobsTableName(), "failed",
		))
	}

	res, err = f.db.ExecuteRO(f.ctx, fmt.Sprintf(`
        --!syntax_v1
        pragma TablePathPrefix = "%s";
        select data, checksum, compression from %s
        where chunk_id = "shared" and referer = "";
    `, f.db.AbsolutePath(f.config.GetStorageFolder()), table))
	require.NoError(t, err)
	defer res.Close()

	require.True(t, res.NextResultSet(f.ctx))
	require.True(t, res.NextRow())
	var payload []byte
	var checksum uint32
	var compression string
	require.NoError(t, res.ScanNamed(
		persistence.OptionalWithDefault("data", &payload),
		persistence.OptionalWithDefault("checksum", &checksum),
		persistence.OptionalWithDefault("compression", &compression),
	))
	require.Equal(t, []byte("keep"), payload)
	require.EqualValues(t, 123, checksum)
	require.Equal(t, "lz4", compression)

	require.Error(t, masterStorage.FinalizeRestoreChunkBlobs(f.ctx, 0, readMetadata))
}
