package storage

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func restoreState(meta SnapshotMeta, at time.Time, owner string) snapshotState {
	state := snapshotState{
		id:           meta.ID,
		checkpointID: meta.CheckpointID,
		createTaskID: owner,
		creatingAt:   at,
		createdAt:    at,
		size:         meta.Size,
		storageSize:  meta.StorageSize,
		chunkCount:   meta.ChunkCount,
		status:       snapshotStatusCreating,
	}

	if meta.Disk != nil {
		state.diskID = meta.Disk.DiskId
		state.zoneID = meta.Disk.ZoneId
	}

	if meta.Encryption != nil {
		state.encryptionMode = uint32(meta.Encryption.Mode)
		state.encryptionKeyHash = meta.Encryption.GetKeyHash()
	}

	return state
}

func (s *storageYDB) getSnapshotState(
	ctx context.Context,
	tx *persistence.Transaction,
	id string,
) (*snapshotState, error) {

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $id as Utf8;

		select * from snapshots where id = $id;
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(id)),
	)
	if err != nil {
		return nil, err
	}

	defer res.Close()

	states, err := scanSnapshotStates(ctx, res)
	if err != nil {
		return nil, err
	}

	if err := res.Err(); err != nil {
		return nil, err
	}

	if len(states) == 0 {
		return nil, nil
	}

	return &states[0], nil
}

func (s *storageYDB) restoreSnapshot(
	ctx context.Context,
	session *persistence.Session,
	id, owner string,
	readMetadata func(context.Context) (SnapshotMeta, time.Time, error),
) (bool, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return false, err
	}

	defer tx.Rollback(ctx)

	if err := s.checkRestorePhase(ctx, tx, SyncRestoreMetadata); err != nil {
		return false, err
	}

	state, err := s.getSnapshotState(ctx, tx, id)
	if err != nil {
		return false, err
	}

	if state != nil {
		ready, err := checkRestoreState(*state, owner)
		if err != nil {
			return false, err
		}

		if ready {
			return false, tx.Commit(ctx)
		}
	}

	if err = tx.Commit(ctx); err != nil {
		return false, err
	}

	// Avoid holding a database transaction open while reading backup S3.
	// Concurrent operations on this snapshot are excluded by the caller.
	meta, at, err := readMetadata(ctx)
	if err != nil {
		return false, err
	}

	if meta.ID != id {
		return false, errors.NewNonRetriableErrorf("restore metadata id %s does not match %s", meta.ID, id)
	}

	if state != nil {
		return true, nil
	}

	expected := restoreState(meta, at, owner)
	tx, err = session.BeginRWTransaction(ctx)
	if err != nil {
		return false, err
	}

	defer tx.Rollback(ctx)

	if err := s.checkRestorePhase(ctx, tx, SyncRestoreMetadata); err != nil {
		return false, err
	}

	_, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $rows as List<%s>;

		upsert into snapshots select * from AS_TABLE($rows);
	`, s.tablesPath, snapshotStateStructTypeString()),
		persistence.ValueParam("$rows", persistence.ListValue(expected.structValue())),
	)

	if err != nil {
		return false, err
	}

	return true, tx.Commit(ctx)
}

func (s *storageYDB) writeRestoreChunkMap(
	ctx context.Context,
	session *persistence.Session,
	id, owner string,
	chunks []string,
	batchSize int,
) error {

	if batchSize <= 0 {
		return errors.NewNonRetriableErrorf("restore batch size must be positive")
	}

	for start := 0; start < len(chunks); start += batchSize {
		end := min(start+batchSize, len(chunks))

		if err := s.writeRestoreChunkMapBatch(
			ctx,
			session,
			id,
			owner,
			uint32(start),
			chunks[start:end],
			uint64(len(chunks)),
		); err != nil {
			return err
		}
	}

	return nil
}

func (s *storageYDB) writeRestoreChunkMapBatch(
	ctx context.Context,
	session *persistence.Session,
	id, owner string,
	start uint32,
	chunks []string,
	totalChunkCount uint64,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}

	defer tx.Rollback(ctx)

	if err := s.checkRestorePhase(ctx, tx, SyncRestoreMetadata); err != nil {
		return err
	}

	state, err := s.getSnapshotState(ctx, tx, id)
	if err != nil {
		return err
	}

	if state == nil || state.createTaskID != owner || state.status != snapshotStatusCreating {
		return errors.NewNonRetriableErrorf("snapshot %s is not owned by restore %s", id, owner)
	}

	if totalChunkCount > uint64(state.chunkCount) || uint64(start)+uint64(len(chunks)) > uint64(state.chunkCount) {
		return errors.NewNonRetriableErrorf("restore chunk batch is out of bounds for %s", id)
	}

	// Preserve every chunk-map index. References are keyed by chunk and snapshot,
	// so repeated chunk IDs in this map share one reference row.
	var maps, refs []persistence.Value
	referred := make(map[string]bool)
	for i, chunk := range chunks {
		maps = append(maps, persistence.StructValue(
			persistence.StructFieldValue("shard_id", persistence.Uint64Value(makeShardID(id))),
			persistence.StructFieldValue("snapshot_id", persistence.UTF8Value(id)),
			persistence.StructFieldValue("chunk_index", persistence.Uint32Value(start+uint32(i))),
			persistence.StructFieldValue("chunk_id", persistence.UTF8Value(chunk)),
			persistence.StructFieldValue("stored_in_s3", persistence.BoolValue(true))))

		if chunk == "" || referred[chunk] {
			continue
		}

		referred[chunk] = true
		refs = append(refs, persistence.StructValue(
			persistence.StructFieldValue("shard_id", persistence.Uint64Value(makeShardID(chunk))),
			persistence.StructFieldValue("chunk_id", persistence.UTF8Value(chunk)),
			persistence.StructFieldValue("referer", persistence.UTF8Value(id))))
	}

	if len(maps) != 0 {
		_, err = tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";
			declare $rows as List<Struct<
				shard_id: Uint64,
				snapshot_id: Utf8,
				chunk_index: Uint32,
				chunk_id: Utf8,
				stored_in_s3: Bool
			>>;

			upsert into chunk_map select * from AS_TABLE($rows);
		`, s.tablesPath),
			persistence.ValueParam("$rows", persistence.ListValue(maps...)),
		)
		if err != nil {
			return err
		}
	}

	if len(refs) != 0 {
		_, err = tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";
			declare $rows as List<Struct<
				shard_id: Uint64,
				chunk_id: Utf8,
				referer: Utf8
			>>;

			upsert into %s select * from AS_TABLE($rows);
		`, s.tablesPath, s.chunkBlobsTableName),
			persistence.ValueParam("$rows", persistence.ListValue(refs...)),
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) snapshotRestored(
	ctx context.Context,
	session *persistence.Session,
	id, owner string,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}

	defer tx.Rollback(ctx)

	if err := s.checkRestorePhase(ctx, tx, SyncRestoreMetadata); err != nil {
		return err
	}

	state, err := s.getSnapshotState(ctx, tx, id)
	if err != nil {
		return err
	}

	if state == nil || state.createTaskID != owner || state.status == snapshotStatusDeleting {
		return errors.NewNonRetriableErrorf("snapshot %s is not owned by restore %s", id, owner)
	}

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $id as Utf8;
		declare $shard as Uint64;

		select count(*) from chunk_map where shard_id = $shard and snapshot_id = $id;
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(id)),
		persistence.ValueParam("$shard", persistence.Uint64Value(makeShardID(id))),
	)
	if err != nil {
		return err
	}

	var count uint64

	if !res.NextResultSet(ctx) || !res.NextRow() {
		err = res.Err()
		if closeErr := res.Close(); err == nil {
			err = closeErr
		}

		if err != nil {
			return err
		}

		return errors.NewNonRetriableErrorf("missing chunk count for %s", id)
	}

	err = res.Scan(&count)
	if err == nil {
		err = res.Err()
	}

	if closeErr := res.Close(); err == nil {
		err = closeErr
	}

	if err != nil {
		return err
	}

	if count != uint64(state.chunkCount) {
		return errors.NewNonRetriableErrorf("incomplete restore of %s", id)
	}

	_, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $id as Utf8;

		update snapshots set status = %d where id = $id;
	`, s.tablesPath, snapshotStatusReady),
		persistence.ValueParam("$id", persistence.UTF8Value(id)),
	)

	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) cancelRestore(
	ctx context.Context,
	session *persistence.Session,
	id, owner string,
	batchSize int,
) error {

	if batchSize <= 0 {
		return errors.NewNonRetriableErrorf("restore batch size must be positive")
	}

	for {
		done, err := s.cancelRestoreBatch(ctx, session, id, owner, batchSize)
		if err != nil {
			return err
		}

		if done {
			return nil
		}
	}
}

func (s *storageYDB) cancelRestoreBatch(
	ctx context.Context,
	session *persistence.Session,
	id, owner string,
	batchSize int,
) (bool, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return false, err
	}

	defer tx.Rollback(ctx)

	if err := s.checkRestorePhase(ctx, tx, SyncRestoreMetadata); err != nil {
		return false, err
	}

	state, err := s.getSnapshotState(ctx, tx, id)
	if err != nil {
		return false, err
	}

	if state == nil || state.createTaskID != owner {
		return true, nil
	}

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $id as Utf8;
		declare $shard as Uint64;
		declare $limit as Uint64;

		select chunk_index from chunk_map
		where shard_id = $shard and snapshot_id = $id
		order by chunk_index limit $limit;
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(id)),
		persistence.ValueParam("$shard", persistence.Uint64Value(makeShardID(id))),
		persistence.ValueParam("$limit", persistence.Uint64Value(uint64(batchSize))),
	)
	if err != nil {
		return false, err
	}

	var maps []persistence.Value
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var index uint32

			if err = res.ScanNamed(persistence.OptionalWithDefault("chunk_index", &index)); err != nil {
				_ = res.Close()

				return false, err
			}

			maps = append(maps, persistence.StructValue(
				persistence.StructFieldValue("shard_id", persistence.Uint64Value(makeShardID(id))),
				persistence.StructFieldValue("snapshot_id", persistence.UTF8Value(id)),
				persistence.StructFieldValue("chunk_index", persistence.Uint32Value(index))))
		}
	}

	err = res.Err()
	if closeErr := res.Close(); err == nil {
		err = closeErr
	}

	if err != nil {
		return false, err
	}

	// Select references independently so cleanup also handles missing map rows.
	res, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%s";
		declare $id as Utf8;
		declare $limit as Uint64;

		select shard_id, chunk_id from %s where referer = $id limit $limit;
	`, s.tablesPath, s.chunkBlobsTableName),
		persistence.ValueParam("$id", persistence.UTF8Value(id)),
		persistence.ValueParam("$limit", persistence.Uint64Value(uint64(batchSize))),
	)
	if err != nil {
		return false, err
	}

	var refs []persistence.Value
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var shard uint64
			var chunk string

			if err = res.ScanNamed(
				persistence.OptionalWithDefault("shard_id", &shard),
				persistence.OptionalWithDefault("chunk_id", &chunk),
			); err != nil {
				_ = res.Close()

				return false, err
			}

			refs = append(refs, persistence.StructValue(
				persistence.StructFieldValue("shard_id", persistence.Uint64Value(shard)),
				persistence.StructFieldValue("chunk_id", persistence.UTF8Value(chunk)),
				persistence.StructFieldValue("referer", persistence.UTF8Value(id))))
		}
	}

	err = res.Err()
	if closeErr := res.Close(); err == nil {
		err = closeErr
	}

	if err != nil {
		return false, err
	}

	// Delete metadata directly. UnrefChunk could delete shared chunk payloads.
	if len(maps) != 0 {
		_, err = tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";
			declare $rows as List<Struct<
				shard_id: Uint64,
				snapshot_id: Utf8,
				chunk_index: Uint32
			>>;

			delete from chunk_map on select * from AS_TABLE($rows);
		`, s.tablesPath),
			persistence.ValueParam("$rows", persistence.ListValue(maps...)),
		)
		if err != nil {
			return false, err
		}
	}

	if len(refs) != 0 {
		_, err = tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";
			declare $rows as List<Struct<
				shard_id: Uint64,
				chunk_id: Utf8,
				referer: Utf8
			>>;

			delete from %s on select * from AS_TABLE($rows);
		`, s.tablesPath, s.chunkBlobsTableName),
			persistence.ValueParam("$rows", persistence.ListValue(refs...)),
		)
		if err != nil {
			return false, err
		}
	}

	done := len(maps) == 0 && len(refs) == 0

	if done {
		_, err = tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";
			declare $id as Utf8;

			delete from snapshots where id = $id;
		`, s.tablesPath),
			persistence.ValueParam("$id", persistence.UTF8Value(id)),
		)
		if err != nil {
			return false, err
		}
	}

	return done, tx.Commit(ctx)
}

func checkRestoreState(state snapshotState, owner string) (bool, error) {
	switch state.status {
	case snapshotStatusReady:
		return true, nil
	case snapshotStatusCreating:
		if state.createTaskID == owner {
			return false, nil
		}
	}

	return false, errors.NewNonRetriableErrorf(
		"snapshot %s cannot be restored by task %s: status %v, create task %s",
		state.id,
		owner,
		state.status,
		state.createTaskID,
	)
}

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) finalizeRestoreChunkBlobs(
	ctx context.Context,
	session *persistence.Session,
	batchSize int,
	readMetadata func(context.Context, string) (chunks.ChunkBlob, error),
) error {

	// Reference rows have a unique (shard_id, chunk_id, referer) key.
	// Count existing snapshots too, including those skipped by the master.
	res, err := session.StreamExecuteRO(ctx, fmt.Sprintf(`
        --!syntax_v1
        pragma TablePathPrefix = "%s";

        select shard_id, chunk_id, count(*) as refcnt from %s
        where referer != "" and chunk_id != ""
        group by shard_id, chunk_id;
    `, s.tablesPath, s.chunkBlobsTableName))
	if err != nil {
		return err
	}

	defer res.Close()

	var rows []persistence.Value
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var shardID, count uint64
			var chunkID string
			err = res.ScanNamed(
				persistence.OptionalWithDefault("shard_id", &shardID),
				persistence.OptionalWithDefault("chunk_id", &chunkID),
				persistence.OptionalWithDefault("refcnt", &count),
			)
			if err != nil {
				return err
			}

			if count > math.MaxUint32 {
				return errors.NewNonRetriableErrorf(
					"reference count overflow for chunk %q", chunkID,
				)
			}

			metadata, err := readMetadata(ctx, chunkID)
			if err != nil {
				return err
			}

			rows = append(rows, persistence.StructValue(
				persistence.StructFieldValue(
					"shard_id", persistence.Uint64Value(shardID),
				),
				persistence.StructFieldValue(
					"chunk_id", persistence.UTF8Value(chunkID),
				),
				persistence.StructFieldValue(
					"referer", persistence.UTF8Value(""),
				),
				persistence.StructFieldValue(
					"refcnt", persistence.Uint32Value(uint32(count)),
				),
				persistence.StructFieldValue(
					"checksum", persistence.Uint32Value(metadata.Checksum),
				),
				persistence.StructFieldValue(
					"compression", persistence.UTF8Value(metadata.Compression),
				),
			))
			if len(rows) == batchSize {
				err = s.writeRestoreChunkCounts(ctx, rows)
				if err != nil {
					return err
				}

				rows = nil
			}
		}
	}

	if err = res.Err(); err != nil {
		return errors.NewRetriableError(err)
	}

	return s.writeRestoreChunkCounts(ctx, rows)
}

func (s *storageYDB) writeRestoreChunkCounts(
	ctx context.Context,
	rows []persistence.Value,
) error {

	if len(rows) == 0 {
		return nil
	}

	// Absolute counts make replay safe. Preserve existing chunk payload fields.
	return s.db.Execute(ctx, func(
		ctx context.Context,
		session *persistence.Session,
	) error {

		tx, err := session.BeginRWTransaction(ctx)
		if err != nil {
			return err
		}

		defer tx.Rollback(ctx)
		if err := s.checkRestorePhase(ctx, tx, SyncFinalizeReferences); err != nil {
			return err
		}

		err = syncExec(
			ctx,
			tx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";
				declare $rows as List<Struct<
					shard_id: Uint64,
					chunk_id: Utf8,
					referer: Utf8,
					refcnt: Uint32,
					checksum: Uint32,
					compression: Utf8
				>>;

				upsert into %s select * from AS_TABLE($rows);
			`,
				s.tablesPath,
				s.chunkBlobsTableName,
			),
			persistence.ValueParam("$rows", persistence.ListValue(rows...)),
		)
		if err != nil {
			return err
		}

		return tx.Commit(ctx)
	})
}

// Read the control row in the write transaction so phase changes and ownership
// changes prevent paused metadata writers from committing obsolete writes.
func (s *storageYDB) checkRestorePhase(
	ctx context.Context,
	tx *persistence.Transaction,
	phase uint32,
) error {

	if s.backupSyncStorage == nil {
		return nil
	}

	return s.backupSyncStorage.checkRecoveryPhase(
		ctx, tx, s.recoveryID, phase,
	)
}
