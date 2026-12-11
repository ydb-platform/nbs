package resources

import (
	"context"
	"testing"
	"time"

	"github.com/golang/protobuf/ptypes/wrappers"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// The calls of one resource kind, so that snapshots and images share the test.
type exportHoldResource struct {
	kind    string
	create  func(ctx context.Context, storage Storage, id string) error
	created func(ctx context.Context, storage Storage, id string) error
	delete  func(ctx context.Context, storage Storage, id string) error
	deleted func(ctx context.Context, storage Storage, id string) error
	hold    func(
		ctx context.Context,
		storage Storage,
		tx *persistence.Transaction,
		id string,
		taskID string,
	) error
	release func(
		ctx context.Context,
		storage Storage,
		tx *persistence.Transaction,
		id string,
		taskID string,
	) error
}

func exportHoldResources() []exportHoldResource {
	return []exportHoldResource{
		{
			kind: "snapshot",
			create: func(ctx context.Context, storage Storage, id string) error {
				_, err := storage.CreateSnapshot(ctx, SnapshotMeta{
					ID:            id,
					FolderID:      "folder",
					Disk:          &types.Disk{ZoneId: "zone", DiskId: "disk"},
					CreateRequest: &wrappers.UInt64Value{Value: 1},
					CreateTaskID:  "create",
					CreatingAt:    time.Now(),
				})
				return err
			},
			created: func(ctx context.Context, storage Storage, id string) error {
				return storage.SnapshotCreated(ctx, id, "", time.Now(), 0, 0)
			},
			delete: func(ctx context.Context, storage Storage, id string) error {
				_, err := storage.DeleteSnapshot(ctx, id, "delete", time.Now())
				return err
			},
			deleted: func(ctx context.Context, storage Storage, id string) error {
				return storage.SnapshotDeleted(ctx, id, time.Now())
			},
			hold: func(
				ctx context.Context,
				storage Storage,
				tx *persistence.Transaction,
				id string,
				taskID string,
			) error {

				return storage.HoldSnapshotForExport(ctx, tx, id, taskID)
			},
			release: func(
				ctx context.Context,
				storage Storage,
				tx *persistence.Transaction,
				id string,
				taskID string,
			) error {

				return storage.ReleaseSnapshotForExport(ctx, tx, id, taskID)
			},
		},
		{
			kind: "image",
			create: func(ctx context.Context, storage Storage, id string) error {
				_, err := storage.CreateImage(ctx, ImageMeta{
					ID:            id,
					FolderID:      "folder",
					CreateRequest: &wrappers.UInt64Value{Value: 1},
					CreateTaskID:  "create",
					CreatingAt:    time.Now(),
				})
				return err
			},
			created: func(ctx context.Context, storage Storage, id string) error {
				return storage.ImageCreated(ctx, id, "", time.Now(), 0, 0)
			},
			delete: func(ctx context.Context, storage Storage, id string) error {
				_, err := storage.DeleteImage(ctx, id, "delete", time.Now())
				return err
			},
			deleted: func(ctx context.Context, storage Storage, id string) error {
				return storage.ImageDeleted(ctx, id, time.Now())
			},
			hold: func(
				ctx context.Context,
				storage Storage,
				tx *persistence.Transaction,
				id string,
				taskID string,
			) error {

				return storage.HoldImageForExport(ctx, tx, id, taskID)
			},
			release: func(
				ctx context.Context,
				storage Storage,
				tx *persistence.Transaction,
				id string,
				taskID string,
			) error {

				return storage.ReleaseImageForExport(ctx, tx, id, taskID)
			},
		},
	}
}

// Runs the call in its own transaction, as the task storage runs it in the
// transaction that saves the task.
func inTransaction(
	ctx context.Context,
	db *persistence.YDBClient,
	call func(tx *persistence.Transaction) error,
) error {

	return db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			err = call(tx)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func TestExportHoldIsIdempotentAndOwnedByOneExport(t *testing.T) {
	for _, resource := range exportHoldResources() {
		t.Run(resource.kind, func(t *testing.T) {
			ctx, db, storage := setupTest(t)
			defer db.Close(ctx)

			hold := func(id string, taskID string) error {
				return inTransaction(ctx, db, func(tx *persistence.Transaction) error {
					return resource.hold(ctx, storage, tx, id, taskID)
				})
			}
			release := func(id string, taskID string) error {
				return inTransaction(ctx, db, func(tx *persistence.Transaction) error {
					return resource.release(ctx, storage, tx, id, taskID)
				})
			}
			requireNotReady := func(id string, taskID string, reason string) {
				err := hold(id, taskID)
				var notReady *NotReadyForExportError
				require.ErrorAs(t, err, &notReady)
				require.Equal(t, reason, notReady.Reason)
				require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
			}

			requireNotReady("missing", "export", "not found")
			require.NoError(t, resource.create(ctx, storage, "resource"))
			requireNotReady("resource", "export", "not ready")
			require.NoError(t, resource.created(ctx, storage, "resource"))

			err := hold("resource", "")
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
			for i := 0; i != 2; i++ {
				require.NoError(t, hold("resource", "export"))
			}

			// Another export fails and cannot release the hold of the current
			// one.
			requireInProgress := func() {
				err := hold("resource", "next")
				var inProgress *ExportInProgressError
				require.ErrorAs(t, err, &inProgress)
				require.Equal(t, "export", inProgress.TaskID)
				require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
			}
			requireInProgress()
			require.NoError(t, release("resource", "next"))
			requireInProgress()

			for i := 0; i != 2; i++ {
				require.NoError(t, release("resource", "export"))
			}
			require.NoError(t, hold("resource", "next"))
			require.NoError(t, release("missing", "next"))
		})
	}
}

// Deletion marks the resource at once and ends only after the export
// releases it.
func TestExportHoldDelaysEndOfDeletion(t *testing.T) {
	for _, resource := range exportHoldResources() {
		t.Run(resource.kind, func(t *testing.T) {
			ctx, db, storage := setupTest(t)
			defer db.Close(ctx)

			hold := func(taskID string) error {
				return inTransaction(ctx, db, func(tx *persistence.Transaction) error {
					return resource.hold(ctx, storage, tx, "resource", taskID)
				})
			}

			require.NoError(t, resource.create(ctx, storage, "resource"))
			require.NoError(t, resource.created(ctx, storage, "resource"))
			require.NoError(t, hold("export"))
			require.NoError(t, resource.delete(ctx, storage, "resource"))

			// The export keeps its hold, but no export holds the resource
			// again.
			require.NoError(t, hold("export"))
			var notReady *NotReadyForExportError
			require.ErrorAs(t, hold("next"), &notReady)

			// The deletion names the export it waits for.
			for i := 0; i != 2; i++ {
				err := resource.deleted(ctx, storage, "resource")
				require.True(
					t,
					errors.Is(err, errors.NewInterruptExecutionError()),
				)
				var held *HeldForExportError
				require.ErrorAs(t, err, &held)
				require.Equal(t, "export", held.TaskID)
			}

			err := inTransaction(ctx, db, func(tx *persistence.Transaction) error {
				return resource.release(ctx, storage, tx, "resource", "export")
			})
			require.NoError(t, err)
			require.NoError(t, resource.deleted(ctx, storage, "resource"))
		})
	}
}
