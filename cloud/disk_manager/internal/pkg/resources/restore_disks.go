package resources

import (
	"context"
	"fmt"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

// InsertMissingReadyDisks inserts ready metadata only for missing disk IDs.
// Existing rows in the same cell are skipped; cell conflicts are returned as
// per-disk failures without preventing other rows from being inserted.
// Retrying a batch after a commit error therefore preserves existing rows.
func (s *storageYDB) InsertMissingReadyDisks(
	ctx context.Context,
	disks []DiskMeta,
) ([]DiskRestoreFailure, error) {

	if len(disks) == 0 {
		return nil, nil
	}

	var failed []DiskRestoreFailure
	err := s.db.Execute(
		ctx,
		func(
			ctx context.Context,
			session *persistence.Session,
		) error {

			var err error
			failed, err = s.insertMissingReadyDisks(ctx, session, disks)
			return err
		},
	)
	if err != nil {
		return nil, err
	}

	return failed, nil
}

func (s *storageYDB) insertMissingReadyDisks(
	ctx context.Context,
	session *persistence.Session,
	disks []DiskMeta,
) ([]DiskRestoreFailure, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	ids := make([]persistence.Value, 0, len(disks))
	for _, d := range disks {
		ids = append(ids, persistence.UTF8Value(d.ID))
	}

	res, err := tx.Execute(
		ctx,
		fmt.Sprintf(
			`
            pragma TablePathPrefix = "%v";
            declare $ids as List<Utf8>;
            select * from disks where id in $ids;
        `,
			s.disksPath,
		),
		persistence.ValueParam(
			"$ids",
			persistence.ListValue(ids...),
		),
	)
	if err != nil {
		return nil, err
	}

	states, err := scanDiskStates(ctx, res)
	if err == nil {
		err = res.Err()
	}

	_ = res.Close()
	if err != nil {
		return nil, err
	}

	existing := make(map[string]string, len(states))
	for _, state := range states {
		existing[state.id] = state.zoneID
	}

	var failed []DiskRestoreFailure
	var values []persistence.Value
	for _, d := range disks {
		if zone, ok := existing[d.ID]; ok {
			if zone != d.ZoneID {
				failed = append(
					failed,
					DiskRestoreFailure{
						DiskID: d.ID,
						Error: fmt.Errorf(
							"disk %q already belongs to cell %q, not %q",
							d.ID,
							zone,
							d.ZoneID,
						),
					},
				)
			}

			continue
		}

		existing[d.ID] = d.ZoneID
		values = append(
			values,
			(&diskState{
				id:                   d.ID,
				zoneID:               d.ZoneID,
				srcImageID:           d.SrcImageID,
				blocksCount:          d.BlocksCount,
				blockSize:            d.BlockSize,
				kind:                 d.Kind,
				cloudID:              d.CloudID,
				folderID:             d.FolderID,
				placementGroupID:     d.PlacementGroupID,
				baseDiskID:           d.BaseDiskID,
				baseDiskCheckpointID: d.BaseDiskCheckpointID,
				createdAt:            d.CreatedAt,
				status:               diskStatusReady,
			}).structValue(),
		)
	}

	if len(values) != 0 {
		_, err = tx.Execute(
			ctx,
			fmt.Sprintf(
				`
                pragma TablePathPrefix = "%v";
                declare $states as List<%v>;
                upsert into disks select * from AS_TABLE($states);
            `,
				s.disksPath,
				diskStateStructTypeString(),
			),
			persistence.ValueParam(
				"$states",
				persistence.ListValue(values...),
			),
		)
		if err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	return failed, nil
}

// Lists all disk IDs, including records being created or deleted.
func (s *storageYDB) ListDiskIDs(ctx context.Context) ([]string, error) {
	var ids []string
	err := s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			var err error
			ids, err = listDiskRestoreIDs(ctx, session, s.disksPath, "disks")
			return err
		},
	)
	return ids, err
}

func listDiskRestoreIDs(
	ctx context.Context,
	session *persistence.Session,
	folder string,
	table string,
) ([]string, error) {

	var ids []string
	res, err := session.StreamExecuteRO(ctx, fmt.Sprintf(`
 --!syntax_v1
 pragma TablePathPrefix = "%v";
 select id from %v;
 `, folder, table))
	if err != nil {
		return nil, err
	}
	defer res.Close()
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var id string
			if err := res.ScanNamed(persistence.OptionalWithDefault("id", &id)); err != nil {
				return nil, err
			}

			ids = append(ids, id)
		}
	}

	if err := res.Err(); err != nil {
		return nil, errors.NewRetriableError(err)
	}

	return ids, nil
}
