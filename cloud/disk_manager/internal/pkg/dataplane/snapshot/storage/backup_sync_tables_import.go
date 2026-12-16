package storage

import (
	"context"
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"

	"github.com/golang/protobuf/proto"
	ydb_table "github.com/ydb-platform/ydb-go-sdk/v3/table"
)

func (s *BackupSyncStorage) ImportBatch(
	ctx context.Context,
	recoveryID string,
	phase uint32,
	limit int,
	cursor *protos.BackupSyncImportCursor,
) (*protos.BackupSyncImportCursor, bool, error) {

	if limit <= 0 {
		return nil, false, errors.NewNonRetriableErrorf(
			"import batch size must be positive",
		)
	}

	if cursor == nil {
		cursor = &protos.BackupSyncImportCursor{}
	}

	var nextCursor *protos.BackupSyncImportCursor
	var done bool
	err := s.transaction(ctx, func(tx *persistence.Transaction) error {
		// Execute may retry after the callback has advanced its cursor.
		// Start each attempt from the caller's unchanged cursor.
		nextCursor = proto.Clone(cursor).(*protos.BackupSyncImportCursor)

		if phase == SyncImportChunks || phase == SyncImportMaps {
			recovery, err := s.readRecovery(ctx, tx)
			if err != nil {
				return err
			}

			if recovery.phase >= SyncImportSnapshots {
				return errors.NewNonRetriableErrorf(
					"chunk import is closed after snapshot publication starts",
				)
			}
		}

		if err := s.checkRecoveryPhase(
			ctx, tx, recoveryID, phase,
		); err != nil {
			return err
		}

		table, keys, condition := "", "", ""

		switch phase {
		case SyncImportChunks:
			table = s.config.GetChunkBlobsTableName()
			keys = "shard_id, chunk_id, referer"
			condition = "AsTuple(shard_id, chunk_id, referer) > " +
				"AsTuple($shard, $id, $ref)"
		case SyncImportMaps:
			table, keys = "chunk_map", "shard_id, snapshot_id, chunk_index"
			condition = "AsTuple(shard_id, snapshot_id, chunk_index) > " +
				"AsTuple($shard, $id, $index)"
		case SyncImportSnapshots:
			table, keys, condition = "snapshots", "id", "id > $id"
		default:
			return errors.NewNonRetriableErrorf(
				"invalid import phase %d",
				phase,
			)
		}

		if !nextCursor.Started {
			condition = "true"
		}

		declaration := `
			--!syntax_v1
			declare $shard as Uint64;
			declare $id as Utf8;
			declare $ref as Utf8;
			declare $index as Uint32;
		`
		sourceTable := table
		if phase == SyncImportChunks {
			sourceTable = temporaryChunkBlobsTableName
		}

		batch := fmt.Sprintf(`
			%s
			$batch = (
				select *
				from %s
				where %s
				order by %s
				limit %d
			);
		`,
			declaration,
			fmt.Sprintf("`%s/%s`", s.temporaryTablesPath(recoveryID), sourceTable),
			condition,
			keys,
			limit,
		)
		params := []ydb_table.ParameterOption{
			persistence.ValueParam(
				"$shard",
				persistence.Uint64Value(nextCursor.Shard),
			),
			persistence.ValueParam("$id", persistence.UTF8Value(nextCursor.Id)),
			persistence.ValueParam("$ref", persistence.UTF8Value(nextCursor.Ref)),
			persistence.ValueParam(
				"$index",
				persistence.Uint32Value(nextCursor.Index),
			),
		}

		res, err := tx.Execute(
			ctx,
			batch+fmt.Sprintf(`
				select *
				from $batch
				order by %s;
			`, keys),
			params...,
		)
		if err != nil {
			return err
		}

		var states []snapshotState
		count := 0
		for res.NextResultSet(ctx) {
			for res.NextRow() {
				count++
				switch phase {
				case SyncImportChunks:
					err = res.ScanNamed(
						persistence.OptionalWithDefault(
							"shard_id",
							&nextCursor.Shard,
						),
						persistence.OptionalWithDefault("chunk_id", &nextCursor.Id),
						persistence.OptionalWithDefault("referer", &nextCursor.Ref),
					)
				case SyncImportMaps:
					err = res.ScanNamed(
						persistence.OptionalWithDefault(
							"shard_id",
							&nextCursor.Shard,
						),
						persistence.OptionalWithDefault(
							"snapshot_id",
							&nextCursor.Id,
						),
						persistence.OptionalWithDefault(
							"chunk_index",
							&nextCursor.Index,
						),
					)
				case SyncImportSnapshots:
					var state snapshotState
					state, err = scanSnapshotState(res)
					nextCursor.Id = state.id
					states = append(states, state)
				}

				if err != nil {
					_ = res.Close()
					return err
				}
			}
		}

		err = res.Err()
		if closeErr := res.Close(); err == nil {
			err = closeErr
		}

		if err != nil {
			return err
		}

		if count == 0 {
			done = true
			return nil
		}

		if phase == SyncImportSnapshots {
			live := &storageYDB{tablesPath: s.snapshotTablesPath()}
			var rows []persistence.Value
			for _, state := range states {
				existing, err := live.getSnapshotState(ctx, tx, state.id)
				if err != nil {
					return err
				}

				if state.status != snapshotStatusReady {
					return errors.NewNonRetriableErrorf(
						"incomplete temporary snapshot %s",
						state.id,
					)
				}

				if existing != nil {
					// A deletion requested during fallback creates a tombstone.
					// Preserve it so publishing metadata cannot resurrect the
					// snapshot. Any other existing state violates the recovery
					// precondition that backup snapshots are absent here.
					if existing.status != snapshotStatusDeleting {
						return errors.NewNonRetriableErrorf(
							"snapshot %s already exists",
							state.id,
						)
					}

					state.status = existing.status
					state.deletingAt = existing.deletingAt
				}

				rows = append(rows, state.structValue())
			}

			err = syncExec(
				ctx,
				tx,
				fmt.Sprintf(`
					--!syntax_v1
					declare $rows as List<%s>;
					pragma TablePathPrefix = "%s";

					upsert into snapshots
					select * from AS_TABLE($rows);
				`,
					snapshotStateStructTypeString(),
					s.snapshotTablesPath(),
				),
				persistence.ValueParam("$rows", persistence.ListValue(rows...)),
			)
			if err != nil {
				return err
			}

			// Task-state persistence is separate from publication. Consume each
			// temporary snapshot in this transaction so replay cannot resurrect
			// it after ordinary deletion has removed the published snapshot.
			err = syncExec(
				ctx,
				tx,
				batch+fmt.Sprintf(`
					delete from %s
					on select id from $batch;
				`,
					fmt.Sprintf("`%s/snapshots`", s.temporaryTablesPath(recoveryID)),
				),
				params...,
			)
		} else {
			query := batch + fmt.Sprintf(`
				upsert into %s
				select * from $batch;
			`,
				fmt.Sprintf("`%s/%s`", s.snapshotTablesPath(), table),
			)

			err = syncExec(ctx, tx, query, params...)
		}

		if err != nil {
			return err
		}

		nextCursor.Started = true
		return nil
	})
	return nextCursor, done, err
}

func (s *BackupSyncStorage) DisableFallback(
	ctx context.Context,
	recoveryID string,
) error {

	return s.transaction(ctx, func(tx *persistence.Transaction) error {
		recovery, err := s.readRecovery(ctx, tx)
		if err != nil {
			return err
		}

		if recovery.recoveryID == recoveryID &&
			recovery.phase >= SyncReleaseDeletions &&
			(s.ownerTaskID == "" || recovery.ownerTaskID == s.ownerTaskID) {
			return nil
		}

		if err := s.checkRecoveryPhase(
			ctx, tx, recoveryID, SyncDisableFallback,
		); err != nil {
			return err
		}

		return syncExec(
			ctx,
			tx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";

				upsert into config (id, use_backup_s3_fallback)
				values (0ul, false);
			`,
				s.snapshotTablesPath(),
			),
		)
	})
}

func (s *BackupSyncStorage) ReleaseDeletionBatch(
	ctx context.Context,
	recoveryID string,
	limit int,
) (bool, error) {

	if limit <= 0 {
		return false, errors.NewNonRetriableErrorf(
			"deletion batch size must be positive",
		)
	}

	var done bool
	err := s.transaction(ctx, func(tx *persistence.Transaction) error {
		if err := s.checkRecoveryPhase(
			ctx, tx, recoveryID, SyncReleaseDeletions,
		); err != nil {
			return err
		}

		query := fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";

			$batch = (
				select snapshot_id
				from postponed_deleting
				order by snapshot_id
				limit %d
			);
		`,
			s.snapshotTablesPath(),
			limit,
		)
		res, err := tx.Execute(ctx, query+`
			select count(*)
			from $batch;
		`)
		if err != nil {
			return err
		}

		var count uint64
		if res.NextResultSet(ctx) && res.NextRow() {
			err = res.Scan(&count)
		}

		if err == nil {
			err = res.Err()
		}

		if closeErr := res.Close(); err == nil {
			err = closeErr
		}

		if err != nil {
			return err
		}

		done = count == 0
		return syncExec(
			ctx,
			tx,
			query+`
				delete from postponed_deleting
				on select * from $batch;
			`,
		)
	})
	return done, err
}
