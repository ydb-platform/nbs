package restoretests

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

func TestCheckSnapshotReadyOrBackedUp(t *testing.T) {
	for _, configuration := range []string{
		"missing",
		"fallback disabled",
		"fallback enabled",
		"null",
		"other row",
	} {
		t.Run(configuration, func(t *testing.T) {
			f := createRestoreFixture(t)
			defer f.teardown()
			value := "false"
			id := "0ul"
			switch configuration {
			case "fallback enabled":
				value = "true"
			case "null":
				value = "NULL"
			case "other row":
				value = "true"
				id = "1ul"
			}

			if configuration != "missing" {
				result, err := f.db.ExecuteRW(f.ctx, fmt.Sprintf(`
                    --!syntax_v1
                    pragma TablePathPrefix = "%s";
                    upsert into config (id, use_backup_s3_fallback)
                    values (%s, %s);
                `, f.db.AbsolutePath(f.config.GetStorageFolder()), id, value,
				),
				)
				require.NoError(t, err)
				require.NoError(t, result.Close())
				// Reinitializing the schema must not overwrite the operator's flag.
				require.NoError(t, schema.Create(f.ctx, f.config, f.db, nil, false, false))
			}

			meta, err := f.storage.CheckSnapshotReadyOrBackedUp(f.ctx, "snapshot")
			require.Nil(t, meta)
			if configuration == "fallback enabled" {
				require.NoError(t, err)
			} else {
				require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
				require.ErrorContains(t, err, "not found")
			}

			// The original API never permits fallback, even during sync.
			_, err = f.storage.CheckSnapshotReady(f.ctx, "snapshot")
			require.Error(t, err)

			_, err = f.storage.CreateSnapshot(
				f.ctx,
				storage.SnapshotMeta{
					ID: "snapshot",
				},
			)
			require.NoError(t, err)
			meta, err = f.storage.CheckSnapshotReadyOrBackedUp(f.ctx, "snapshot")
			require.Nil(t, meta)
			require.ErrorContains(t, err, "not ready")

			require.NoError(
				t,
				f.storage.SnapshotCreated(
					f.ctx,
					"snapshot",
					4096,
					2048,
					1,
					nil,
				),
			)
			meta, err = f.storage.CheckSnapshotReadyOrBackedUp(f.ctx, "snapshot")
			require.NoError(t, err)
			expected, err := f.storage.CheckSnapshotReady(f.ctx, "snapshot")
			require.NoError(t, err)
			require.Equal(t, &expected, meta)

			_, err = f.storage.DeletingSnapshot(f.ctx, "snapshot", "delete")
			require.NoError(t, err)
			meta, err = f.storage.CheckSnapshotReadyOrBackedUp(f.ctx, "snapshot")
			require.Nil(t, meta)
			require.ErrorContains(t, err, "not ready")
		},
		)
	}
}

func TestCheckSnapshotReadyOrBackedUpDatabaseError(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	require.NoError(t, f.db.DropTable(
		f.ctx, f.config.GetStorageFolder(), "config",
	),
	)
	meta, err := f.storage.CheckSnapshotReadyOrBackedUp(f.ctx, "snapshot")
	require.Nil(t, meta)
	require.Error(t, err)
}

func TestPostponedSnapshotIsNotAlive(t *testing.T) {
	for _, configuration := range []string{"enabled", "disabled", "missing"} {
		t.Run(configuration, func(t *testing.T) {
			f := createRestoreFixture(t)
			defer f.teardown()
			runPostponedQuery(f, `upsert into config
				(id, use_backup_s3_fallback) values (0ul, true);`,
			)
			meta, err := f.storage.DeletingSnapshotOrPostpone(
				f.ctx, "deleted", "delete-task",
			)
			require.NoError(t, err)
			require.NotNil(t, meta)

			switch configuration {
			case "disabled":
				runPostponedQuery(f, `upsert into config
					(id, use_backup_s3_fallback) values (0ul, false);`,
				)
			case "missing":
				runPostponedQuery(f, "delete from config where id = 0ul;")
			}

			meta, err = f.storage.CheckSnapshotReadyOrBackedUp(
				f.ctx, "deleted",
			)
			require.Nil(t, meta)
			require.ErrorContains(t, err, "not ready")
			require.True(t, errors.IsSilent(err))
			_, err = f.storage.CheckSnapshotReady(f.ctx, "deleted")
			require.Error(t, err)
			require.Error(t, f.storage.CheckSnapshotAlive(f.ctx, "deleted"))
			locked, err := f.storage.LockSnapshot(
				f.ctx, "deleted", "copy-task",
			)
			require.NoError(t, err)
			require.False(t, locked)
			_, err = f.storage.CreateSnapshot(
				f.ctx, storage.SnapshotMeta{ID: "deleted"},
			)
			require.Error(t, err)

			// Status checks no longer depend on the postponement queue.
			require.NoError(t, f.db.DropTable(
				f.ctx, f.config.GetStorageFolder(), "postponed_deleting",
			))
			_, err = f.storage.CheckSnapshotReady(f.ctx, "deleted")
			require.ErrorContains(t, err, "not ready")
			require.Error(t, f.storage.CheckSnapshotAlive(f.ctx, "deleted"))
			locked, err = f.storage.LockSnapshot(
				f.ctx, "deleted", "copy-task",
			)
			require.NoError(t, err)
			require.False(t, locked)
			meta, err = f.storage.CheckSnapshotReadyOrBackedUp(
				f.ctx, "deleted",
			)
			require.Nil(t, meta)
			require.ErrorContains(t, err, "not ready")
		},
		)
	}
}
