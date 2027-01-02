package resources

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/wrappers"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/common"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	task_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

func setupTest(
	t *testing.T,
) (context.Context, *persistence.YDBClient, Storage) {

	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	storage := newStorage(t, ctx, db)
	return ctx, db, storage
}

func requireDisksAreEqual(t *testing.T, expected DiskMeta, actual DiskMeta) {
	// TODO: Get rid of boilerplate.
	require.Equal(t, expected.ID, actual.ID)
	require.Equal(t, expected.ZoneID, actual.ZoneID)
	require.Equal(t, expected.SrcImageID, actual.SrcImageID)
	require.Equal(t, expected.SrcSnapshotID, actual.SrcSnapshotID)
	require.Equal(t, expected.BlocksCount, actual.BlocksCount)
	require.Equal(t, expected.BlockSize, actual.BlockSize)
	require.Equal(t, expected.Kind, actual.Kind)
	require.Equal(t, expected.CloudID, actual.CloudID)
	require.Equal(t, expected.FolderID, actual.FolderID)
	require.Equal(t, expected.PlacementGroupID, actual.PlacementGroupID)

	require.True(t, proto.Equal(expected.CreateRequest, actual.CreateRequest))
	require.Equal(t, expected.CreateTaskID, actual.CreateTaskID)
	if !expected.CreatingAt.IsZero() {
		require.WithinDuration(t, expected.CreatingAt, actual.CreatingAt, time.Microsecond)
	}
	if !expected.CreatedAt.IsZero() {
		require.WithinDuration(t, expected.CreatedAt, actual.CreatedAt, time.Microsecond)
	}
	require.Equal(t, expected.CreatedBy, actual.CreatedBy)
	require.Equal(t, expected.DeleteTaskID, actual.DeleteTaskID)
}

////////////////////////////////////////////////////////////////////////////////

func TestDisksGetExistingDiskIDs(t *testing.T) {
	const matchingDiskCount = 1001

	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	disks := []struct {
		id     string
		status diskStatus
	}{
		{id: "creating", status: diskStatusCreating},
		{id: "ready", status: diskStatusReady},
		{id: "deleting", status: diskStatusDeleting},
		{id: "deleted", status: diskStatusDeleted},
		{id: "not-requested", status: diskStatusReady},
	}
	var values []persistence.Value

	for _, disk := range disks {
		values = append(
			values,
			persistence.StructValue(
				persistence.StructFieldValue(
					"id",
					persistence.UTF8Value(disk.id),
				),
				persistence.StructFieldValue(
					"status",
					persistence.Int64Value(int64(disk.status)),
				),
			),
		)
	}

	var bulkIDs []string
	for i := 0; i < matchingDiskCount; i++ {
		id := fmt.Sprintf("bulk-%d", i)
		bulkIDs = append(bulkIDs, id)
		values = append(
			values,
			persistence.StructValue(
				persistence.StructFieldValue("id", persistence.UTF8Value(id)),
				persistence.StructFieldValue(
					"status",
					persistence.Int64Value(int64(diskStatusReady)),
				),
			),
		)
	}

	res, err := db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $disks as List<Struct<id: Utf8, status: Int64>>;

		upsert into disks
		select * from AS_TABLE($disks)
	`, storage.(*storageYDB).disksPath),
		persistence.ValueParam("$disks", persistence.ListValue(values...)),
	)
	require.NoError(t, err)
	require.NoError(t, res.Close())

	t.Run("requested live IDs", func(t *testing.T) {
		ids, err := storage.GetExistingDiskIDs(
			ctx,
			[]string{
				"creating",
				"ready",
				"deleting",
				"deleted",
				"missing",
			},
		)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"creating", "ready", "deleting"}, ids)
	})

	t.Run("more than 1000 matching IDs", func(t *testing.T) {
		ids, err := storage.GetExistingDiskIDs(ctx, bulkIDs)
		require.NoError(t, err)
		require.ElementsMatch(t, bulkIDs, ids)
	})

	t.Run("missing IDs", func(t *testing.T) {
		ids, err := storage.GetExistingDiskIDs(ctx, []string{"missing"})
		require.NoError(t, err)
		require.Empty(t, ids)
	})

	t.Run("cancelled read", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()

		ids, err := storage.GetExistingDiskIDs(cancelledCtx, bulkIDs)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, ids)
	})
}

func TestDisksCreateDisk(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	disk := DiskMeta{
		ID:               "disk",
		ZoneID:           "zone",
		SrcImageID:       "image",
		SrcSnapshotID:    "snapshot",
		BlocksCount:      1000000,
		BlockSize:        4096,
		Kind:             "ssd",
		CloudID:          "cloud",
		FolderID:         "folder",
		PlacementGroupID: "group",

		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	expected := disk
	expected.CreateRequest = nil
	requireDisksAreEqual(t, expected, *actual)
	createRequestData, err := proto.Marshal(disk.CreateRequest)
	require.NoError(t, err)
	require.Equal(t, createRequestData, actual.CreateRequestData)

	loaded, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	require.Equal(t, createRequestData, loaded.CreateRequestData)

	// Check idempotency.
	actual, err = storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	disk.CreatedAt = time.Now()
	err = storage.DiskCreated(ctx, disk)
	require.NoError(t, err)

	// Check idempotency.
	err = storage.DiskCreated(ctx, disk)
	require.NoError(t, err)

	// Check idempotency.
	actual, err = storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	expected = disk
	expected.CreateRequest = nil
	requireDisksAreEqual(t, expected, *actual)

	disk.CreateTaskID = "other"
	actual, err = storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.Nil(t, actual)
}

func TestDisksDeleteDisk(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	disk := DiskMeta{
		ID: "disk",
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	expected := disk
	expected.CreateRequest = nil
	expected.DeleteTaskID = "delete"

	actual, err = storage.DeleteDisk(ctx, disk.ID, "delete", time.Now())
	require.NoError(t, err)
	requireDisksAreEqual(t, expected, *actual)

	disk.CreatedAt = time.Now()
	err = storage.DiskCreated(ctx, disk)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// Check idempotency.
	actual, err = storage.DeleteDisk(ctx, disk.ID, "delete", time.Now())
	require.NoError(t, err)
	requireDisksAreEqual(t, expected, *actual)

	_, err = storage.CreateDisk(ctx, disk)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.DiskDeleted(ctx, disk.ID, time.Now())
	require.NoError(t, err)

	// Check that DeleteDisk returns nil for already deleted disk.
	actual, err = storage.DeleteDisk(ctx, disk.ID, "delete", time.Now())
	require.NoError(t, err)
	require.Nil(t, actual)

	_, err = storage.CreateDisk(ctx, disk)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.DiskCreated(ctx, disk)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestDisksDeleteNonexistentDisk(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	disk := DiskMeta{
		ID:           "disk",
		DeleteTaskID: "delete",
	}

	deletingAt := time.Now()
	actual, err := storage.DeleteDisk(ctx, disk.ID, "delete", deletingAt)
	require.NoError(t, err)
	require.Nil(t, actual)

	created := disk
	created.CreatedAt = time.Now()
	err = storage.DiskCreated(ctx, created)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// Check idempotency.
	deletingAt = deletingAt.Add(time.Second)
	actual, err = storage.DeleteDisk(ctx, disk.ID, "delete", deletingAt)
	require.NoError(t, err)
	require.Nil(t, actual)

	_, err = storage.CreateDisk(ctx, disk)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestDisksClearDeletedDisks(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	deletedAt := time.Now()
	deletedBefore := deletedAt.Add(-time.Microsecond)

	err := storage.ClearDeletedDisks(ctx, deletedBefore, 10)
	require.NoError(t, err)

	disk := DiskMeta{
		ID: "disk",
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	_, err = storage.DeleteDisk(ctx, disk.ID, "delete", deletedAt)
	require.NoError(t, err)

	err = storage.DiskDeleted(ctx, disk.ID, deletedAt)
	require.NoError(t, err)

	err = storage.ClearDeletedDisks(ctx, deletedBefore, 10)
	require.NoError(t, err)

	_, err = storage.CreateDisk(ctx, disk)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	deletedBefore = deletedAt.Add(time.Microsecond)
	err = storage.ClearDeletedDisks(ctx, deletedBefore, 10)
	require.NoError(t, err)

	actual, err = storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)
}

func TestDisksGetDisk(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	diskID := t.Name()

	d, err := storage.GetDiskMeta(ctx, diskID)
	require.NoError(t, err)
	require.Nil(t, d)

	disk := DiskMeta{
		ID:               diskID,
		ZoneID:           "zone",
		SrcImageID:       "image",
		SrcSnapshotID:    "snapshot",
		BlocksCount:      1000000,
		BlockSize:        4096,
		Kind:             "ssd",
		CloudID:          "cloud",
		FolderID:         "folder",
		PlacementGroupID: "group",

		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	disk.CreateRequest = nil

	d, err = storage.GetDiskMeta(ctx, diskID)
	require.NoError(t, err)
	require.NotNil(t, d)
	requireDisksAreEqual(t, disk, *d)
}

func TestDiskScanned(t *testing.T) {
	ctx, _, storage := setupTest(t)

	diskID := "disk"

	err := storage.DiskScanned(ctx, diskID, time.Now(), false)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	disk := DiskMeta{
		ID: diskID,
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
	}

	actual, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	require.NotNil(t, actual)

	err = storage.DiskScanned(ctx, diskID, time.Now(), false)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.DiskCreated(ctx, *actual)
	require.NoError(t, err)

	require.False(t, actual.ScanFoundBrokenBlobs)

	scannedAt := time.Now()
	err = storage.DiskScanned(ctx, diskID, scannedAt, true)
	require.NoError(t, err)

	actual, err = storage.GetDiskMeta(ctx, diskID)
	require.NoError(t, err)
	require.NotNil(t, actual)

	require.WithinDuration(t, scannedAt, actual.ScannedAt, time.Microsecond)
	require.True(t, actual.ScanFoundBrokenBlobs)

	scannedAt = time.Now()
	err = storage.DiskScanned(ctx, diskID, scannedAt, false)
	require.NoError(t, err)

	actual, err = storage.GetDiskMeta(ctx, diskID)
	require.NoError(t, err)
	require.NotNil(t, actual)

	require.WithinDuration(t, scannedAt, actual.ScannedAt, time.Microsecond)
	require.False(t, actual.ScanFoundBrokenBlobs)
}

func TestDiskRelocated(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	diskID := t.Name()
	oldZoneID := "zone"
	dstZoneID := "other"

	diskRelocated := func(ctx context.Context, diskID string, srcZoneID, dstZoneID string) error {
		return db.Execute(
			ctx,
			func(ctx context.Context, session *persistence.Session) error {
				tx, err := session.BeginRWTransaction(ctx)
				if err != nil {
					return err
				}
				defer tx.Rollback(ctx)

				err = storage.DiskRelocated(
					ctx,
					tx,
					diskID,
					srcZoneID,
					dstZoneID,
					"",
				)
				if err != nil {
					return err
				}

				return tx.Commit(ctx)
			},
		)
	}

	err := diskRelocated(ctx, diskID, oldZoneID, dstZoneID)
	require.Error(t, err)
	require.ErrorContains(t, err, "unable to find disk")

	diskMeta := DiskMeta{
		ID:     diskID,
		ZoneID: oldZoneID,
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateDisk(ctx, diskMeta)
	require.NoError(t, err)
	require.NotNil(t, actual)

	err = diskRelocated(ctx, diskID, "another", dstZoneID)
	require.Error(t, err)
	require.ErrorContains(
		t,
		err,
		"Disk has been already relocated by another competing task.",
	)

	err = diskRelocated(ctx, diskID, oldZoneID, dstZoneID)
	require.NoError(t, err)

	actual, err = storage.GetDiskMeta(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, dstZoneID, actual.ZoneID)
}

func TestExclusiveDiskOperationBlocksConflictingChanges(t *testing.T) {
	// Create a ready disk for the competing operations.
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "cell",
		CreateTaskID:  "create-task",
		CreatingAt:    time.Now(),
		CreateRequest: &wrappers.UInt64Value{Value: 1},
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))
	operation := LockDiskParams{
		DiskID: disk.ID,
		TaskID: "exclusive-task",
	}

	// Acquire the lock and confirm the same task can acquire it again.
	meta, err := lockDisk(t, ctx, db, storage, operation)
	require.NoError(t, err)
	require.Equal(t, operation.TaskID, meta.LockTaskID)

	_, err = lockDisk(t, ctx, db, storage, operation)
	require.NoError(t, err)

	// A competing task must wait for the owner to release the lock.
	_, err = lockDisk(t, ctx, db, storage, LockDiskParams{
		DiskID: disk.ID,
		TaskID: "another-task",
	})
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())

	// Block fill generation updates and deletion while the lock is held.
	_, err = storage.IncrementFillGeneration(ctx, disk.ID, "another-task")
	require.ErrorIs(t, err, ErrDiskOperationInProgress)
	_, err = storage.DeleteDisk(ctx, disk.ID, "delete-task", time.Now())
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())

	// Run each relocation attempt in its own transaction.
	relocate := func(taskID string) error {
		return db.Execute(
			ctx,
			func(ctx context.Context, session *persistence.Session) error {
				tx, err := session.BeginRWTransaction(ctx)
				if err != nil {
					return err
				}

				defer tx.Rollback(ctx)
				err = storage.DiskRelocated(
					ctx,
					tx,
					disk.ID,
					"cell",
					"target-cell",
					taskID,
				)
				if err != nil {
					return err
				}

				return tx.Commit(ctx)
			},
		)
	}

	// Attempt relocation as a non-owner and check the disk state.
	err = relocate("another-task")
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())
	meta, err = storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Empty(t, meta.DeleteTaskID)
	require.Equal(t, "cell", meta.ZoneID)

	// A non-owner cannot release the current task's lock.
	require.NoError(t, unlockDisk(
		ctx,
		db,
		storage,
		disk.ID,
		"another-task",
	))
	meta, err = storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Equal(t, operation.TaskID, meta.LockTaskID)

	// Release as the owner so the waiting task can relocate the disk.
	require.NoError(t, unlockDisk(
		ctx,
		db,
		storage,
		disk.ID,
		operation.TaskID,
	))
	next := LockDiskParams{DiskID: disk.ID, TaskID: "another-task"}
	_, err = lockDisk(t, ctx, db, storage, next)
	require.NoError(t, err)
	require.NoError(t, relocate(next.TaskID))
	require.NoError(t, unlockDisk(
		ctx,
		db,
		storage,
		disk.ID,
		next.TaskID,
	))
	meta, err = storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Equal(t, "target-cell", meta.ZoneID)

	// Confirm the relocated disk can still be locked.
	_, err = lockDisk(t, ctx, db, storage, operation)
	require.NoError(t, err)
	require.NoError(t, unlockDisk(
		ctx,
		db,
		storage,
		disk.ID,
		operation.TaskID,
	))

	// A disk marked for deletion is no longer eligible for locking.
	_, err = storage.DeleteDisk(ctx, disk.ID, "delete-task", time.Now())
	require.NoError(t, err)
	_, err = lockDisk(t, ctx, db, storage, LockDiskParams{
		DiskID: disk.ID,
		TaskID: "new-task",
	})
	require.Error(t, err)
}

func lockDisk(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
	storage Storage,
	operation LockDiskParams,
) (*DiskMeta, error) {

	t.Helper()
	var meta *DiskMeta
	err := db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}

			defer tx.Rollback(ctx)
			meta, err = storage.LockDisk(ctx, tx, operation)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
	)
	return meta, err
}

func TestDiskOperationReservationRollsBackAfterTaskCancellation(t *testing.T) {
	// Create a ready disk for the resize task.
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "cell",
		CreateTaskID:  "create-task",
		CreatingAt:    time.Now(),
		CreateRequest: &wrappers.UInt64Value{Value: 1},
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))

	// Create a runnable resize task in the same database.
	folder := "tasks/" + t.Name()
	config := &tasks_config.TasksConfig{StorageFolder: &folder}
	require.NoError(t, task_storage.CreateYDBTables(
		ctx,
		config,
		db,
		false,
	))
	tasks, err := task_storage.NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)
	now := time.Now()
	taskID, err := tasks.CreateTask(ctx, task_storage.TaskState{
		IdempotencyKey: t.Name(),
		TaskType:       "disks.ResizeDisk",
		CreatedAt:      now,
		ModifiedAt:     now,
		Status:         task_storage.TaskStatusReadyToRun,
		Dependencies:   common.NewStringSet(),
	})
	require.NoError(t, err)

	// Keep the original worker's execution state for a later attempt.
	stale, err := tasks.LockTaskToRun(
		ctx,
		task_storage.TaskInfo{ID: taskID},
		now,
		"worker-a",
		"run",
	)
	require.NoError(t, err)

	// Complete cancellation from a different worker.
	_, err = tasks.MarkForCancellation(ctx, taskID, now)
	require.NoError(t, err)
	current, err := tasks.GetTask(ctx, taskID)
	require.NoError(t, err)
	cancel, err := tasks.LockTaskToCancel(
		ctx,
		task_storage.TaskInfo{
			ID:           taskID,
			GenerationID: current.GenerationID,
		},
		now,
		"worker-b",
		"cancel",
	)
	require.NoError(t, err)
	cancel.Status = task_storage.TaskStatusCancelled
	_, err = tasks.UpdateTaskWithPreparation(
		ctx,
		cancel,
		func(ctx context.Context, tx *persistence.Transaction) error {
			return storage.UnlockDisk(ctx, tx, disk.ID, taskID)
		},
	)
	require.NoError(t, err)

	// Try to acquire the disk lock with the stale execution state.
	prepared := false
	_, err = tasks.UpdateTaskWithPreparation(
		ctx,
		stale,
		func(ctx context.Context, tx *persistence.Transaction) error {
			_, err := storage.LockDisk(ctx, tx, LockDiskParams{
				DiskID: disk.ID,
				TaskID: taskID,
			})
			prepared = err == nil
			return err
		},
	)

	// Preparation ran, but the generation check rejected the update.
	require.True(t, prepared)
	require.ErrorIs(t, err, errors.NewWrongGenerationError())

	// Verify that cancellation remains recorded and the disk is free.
	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Empty(t, meta.LockTaskID)
	current, err = tasks.GetTask(ctx, taskID)
	require.NoError(t, err)
	require.Equal(t, task_storage.TaskStatusCancelled, current.Status)
}

func unlockDisk(
	ctx context.Context,
	db *persistence.YDBClient,
	storage Storage,
	diskID, taskID string,
) error {

	return db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}

			defer tx.Rollback(ctx)
			if err := storage.UnlockDisk(
				ctx,
				tx,
				diskID,
				taskID,
			); err != nil {

				return err
			}

			return tx.Commit(ctx)
		},
	)
}

func TestDiskOperationsAreExclusive(t *testing.T) {
	// Create a ready disk shared by all three operations.
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "cell",
		CreateTaskID:  "create-task",
		CreatingAt:    time.Now(),
		CreateRequest: &wrappers.UInt64Value{Value: 1},
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))

	// Let resize, alter, and migration take ownership in turn.
	operations := []LockDiskParams{
		{DiskID: disk.ID, TaskID: "resize"},
		{DiskID: disk.ID, TaskID: "alter"},
		{DiskID: disk.ID, TaskID: "migrate"},
	}

	previousTaskID := ""
	for i, operation := range operations {
		// Acquire the lock twice with the same owner.
		meta, err := lockDisk(t, ctx, db, storage, operation)
		require.NoError(t, err)
		require.Equal(t, operation.TaskID, meta.LockTaskID)
		_, err = lockDisk(t, ctx, db, storage, operation)
		require.NoError(t, err)

		if previousTaskID != "" {
			// A repeated old cleanup must not release the new owner's lock.
			require.NoError(t, unlockDisk(
				ctx,
				db,
				storage,
				disk.ID,
				previousTaskID,
			))
		}

		// Confirm the next operation still sees the current owner.
		next := operations[(i+1)%len(operations)]
		_, err = lockDisk(t, ctx, db, storage, next)
		require.ErrorIs(t, err, errors.NewInterruptExecutionError())
		meta, err = storage.GetDiskMeta(ctx, disk.ID)
		require.NoError(t, err)
		require.Equal(t, operation.TaskID, meta.LockTaskID)

		// Release twice before the next task takes over.
		require.NoError(t, unlockDisk(
			ctx,
			db,
			storage,
			disk.ID,
			operation.TaskID,
		))
		require.NoError(t, unlockDisk(
			ctx,
			db,
			storage,
			disk.ID,
			operation.TaskID,
		))
		previousTaskID = operation.TaskID
	}

	// The last operation leaves the disk unlocked.
	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Empty(t, meta.LockTaskID)
}

func TestDiskLockAllowsOwnerMigrationUpdates(t *testing.T) {
	// Create the source disk for a migration that will own the lock.
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "cell",
		CreateTaskID:  "create-task",
		CreatingAt:    time.Now(),
		CreateRequest: &wrappers.UInt64Value{Value: 1},
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))
	operation := LockDiskParams{
		DiskID: disk.ID,
		TaskID: "migration-task",
	}

	// The owner can advance fill generation while retaining the lock.
	_, err = lockDisk(t, ctx, db, storage, operation)
	require.NoError(t, err)
	generation, err := storage.IncrementFillGeneration(
		ctx,
		disk.ID,
		operation.TaskID,
	)
	require.NoError(t, err)
	require.EqualValues(t, 1, generation)
	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Equal(t, operation.TaskID, meta.LockTaskID)

	// Relocate the disk and release the lock in one transaction.
	err = db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}

			defer tx.Rollback(ctx)
			err = storage.DiskRelocated(
				ctx,
				tx,
				disk.ID,
				"cell",
				"target-cell",
				operation.TaskID,
			)
			if err != nil {
				return err
			}

			err = storage.UnlockDisk(ctx, tx, disk.ID, operation.TaskID)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
	)
	require.NoError(t, err)

	// Check the new cell, fill generation, and cleared owner.
	meta, err = storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Equal(t, "target-cell", meta.ZoneID)
	require.Empty(t, meta.LockTaskID)
	require.EqualValues(t, 1, meta.FillGeneration)

	// Legacy execution remains allowed when no task holds a lock.
	generation, err = storage.IncrementFillGeneration(ctx, disk.ID, "")
	require.NoError(t, err)
	require.EqualValues(t, 2, generation)
}

func TestLegacyDiskUpdatesIgnoreExclusiveLock(t *testing.T) {
	// Create a disk and acquire the lock on behalf of another task.
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "cell",
		CreateTaskID:  "create-task",
		CreatingAt:    time.Now(),
		CreateRequest: &wrappers.UInt64Value{Value: 1},
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))
	owner := LockDiskParams{DiskID: disk.ID, TaskID: "lock-task"}
	_, err = lockDisk(t, ctx, db, storage, owner)
	require.NoError(t, err)

	// Use an empty owner ID to update fill generation in legacy mode.
	generation, err := storage.IncrementFillGeneration(ctx, disk.ID, "")
	require.NoError(t, err)
	require.EqualValues(t, 1, generation)

	// Relocate through the legacy path while the lock is held.
	err = db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}

			defer tx.Rollback(ctx)
			err = storage.DiskRelocated(
				ctx,
				tx,
				disk.ID,
				"cell",
				"target-cell",
				"",
			)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
	)
	require.NoError(t, err)

	// Both updates succeed without changing the owner.
	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Equal(t, "target-cell", meta.ZoneID)
	require.EqualValues(t, 1, meta.FillGeneration)
	require.Equal(t, owner.TaskID, meta.LockTaskID)
	require.NoError(t, unlockDisk(
		ctx,
		db,
		storage,
		disk.ID,
		owner.TaskID,
	))
}

func TestDiskUpdatesRequireOwnedLock(t *testing.T) {
	// Create a ready disk and leave it unlocked.
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "cell",
		CreateTaskID:  "create-task",
		CreatingAt:    time.Now(),
		CreateRequest: &wrappers.UInt64Value{Value: 1},
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))

	// Try to advance fill generation using a task ID with no lock.
	_, err = storage.IncrementFillGeneration(
		ctx,
		disk.ID,
		"lock-task",
	)
	require.ErrorIs(t, err, ErrDiskOperationInProgress)

	// Try to relocate the disk with the same task ID.
	err = db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}

			defer tx.Rollback(ctx)
			return storage.DiskRelocated(
				ctx,
				tx,
				disk.ID,
				"cell",
				"target-cell",
				"lock-task",
			)
		},
	)
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())

	// Both rejected updates leave the disk metadata unchanged.
	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.Equal(t, "cell", meta.ZoneID)
	require.Zero(t, meta.FillGeneration)
	require.Empty(t, meta.LockTaskID)
}

func createDiskForTransfer(
	t *testing.T,
	ctx context.Context,
	storage Storage,
) DiskMeta {

	t.Helper()
	disk := DiskMeta{
		ID:            t.Name(),
		ZoneID:        "source-cell",
		CreateTaskID:  "create-task",
		CreateRequest: &wrappers.UInt64Value{Value: 1},
		CreatingAt:    time.Now(),
	}

	_, err := storage.CreateDisk(ctx, disk)
	require.NoError(t, err)
	disk.CreatedAt = time.Now()
	require.NoError(t, storage.DiskCreated(ctx, disk))
	return disk
}

func requireTransferRejection(t *testing.T, err error, detail string) {
	t.Helper()
	var rejection *errors.NonRetriableError
	require.ErrorAs(t, err, &rejection)
	require.ErrorContains(t, err, detail)
}

func validTransferParams() FinishDiskTransferParams {
	return FinishDiskTransferParams{
		DiskID:       "disk",
		SourceCellID: "source",
		TargetCellID: "target",
		CreateTaskID: "create",
		TaskID:       "transfer",
	}
}

func TestFinishDiskTransfer(t *testing.T) {
	const (
		src    = "source-cell"
		dst    = "target-cell"
		create = "create-task"
		owner  = "transfer-task"

		wrongCreate = `CreateTaskID="other"`
		wrongCell   = `CellID="other"`
	)
	const (
		commit = iota
		rollback
		reject
		interrupt
	)

	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	rollbackErr := fmt.Errorf("simulated failure before commit")

	for _, test := range []struct {
		name         string
		sourceCellID string
		targetCellID string
		createTaskID string
		lockOwner    string
		outcome      int
		detail       string
	}{
		{"same-cell", src, src, create, owner, commit, ""},
		{"cross-cell", src, dst, create, owner, commit, ""},
		{"rollback", src, dst, create, owner, rollback, ""},
		{"wrong-create-task", src, dst, "other", owner, reject, wrongCreate},
		{"wrong-source-cell", "other", dst, create, owner, reject, wrongCell},
		{"wrong-lock-owner", src, dst, create, "other", interrupt, ""},
		{"same-cell-other-owner", src, src, create, "other", interrupt, ""},
		{"unlocked", src, dst, create, "", interrupt, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Only the registered owner may finish a transfer.
			disk := createDiskForTransfer(t, ctx, storage)
			if test.lockOwner != "" {
				lock := LockDiskParams{DiskID: disk.ID, TaskID: test.lockOwner}
				_, err := lockDisk(t, ctx, db, storage, lock)
				require.NoError(t, err)
			}

			// The caller controls the transaction that finishes the task.
			params := FinishDiskTransferParams{
				DiskID:       disk.ID,
				SourceCellID: test.sourceCellID,
				TargetCellID: test.targetCellID,
				CreateTaskID: test.createTaskID,
				TaskID:       owner,
			}

			finish := func(ctx context.Context, session *persistence.Session) error {
				tx, err := session.BeginRWTransaction(ctx)
				if err != nil {
					return err
				}
				defer tx.Rollback(ctx)

				if err := storage.FinishDiskTransfer(ctx, tx, params); err != nil {
					return err
				}

				if test.outcome == rollback {
					return rollbackErr
				}

				return tx.Commit(ctx)
			}

			err := db.Execute(ctx, finish)
			switch test.outcome {
			case reject:
				requireTransferRejection(t, err, test.detail)
				require.ErrorContains(
					t,
					err,
					`got Status="ready", CreateTaskID="create-task", `+
						`CellID="source-cell"`,
				)
			case interrupt:
				require.ErrorIs(t, err, errors.NewInterruptExecutionError())
			case rollback:
				require.ErrorIs(t, err, rollbackErr)
			case commit:
				require.NoError(t, err)
			}

			// Verify the disk location and lock owner after commit or rollback.
			meta, err := storage.GetDiskMeta(ctx, disk.ID)
			require.NoError(t, err)
			require.NotNil(t, meta)
			if test.outcome != commit {
				require.Equal(t, disk.ZoneID, meta.ZoneID)
				require.Equal(t, test.lockOwner, meta.LockTaskID)
				return
			}

			require.Equal(t, test.targetCellID, meta.ZoneID)
			require.Empty(t, meta.LockTaskID)

			// Retry the same operation as if the commit response had been lost.
			err = db.Execute(ctx, finish)
			require.ErrorIs(t, err, errors.NewInterruptExecutionError())
			afterRetry, err := storage.GetDiskMeta(ctx, disk.ID)
			require.NoError(t, err)
			require.Equal(t, meta, afterRetry)
		})
	}
}

func TestFinishDiskTransferMissingDiskDoesNotCommit(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)

	// Create the disk whose lock will show whether the transaction committed.
	disk := createDiskForTransfer(t, ctx, storage)

	// Lock the existing disk, then finish a transfer for a missing disk.
	lock := LockDiskParams{DiskID: disk.ID, TaskID: "transfer-task"}
	params := FinishDiskTransferParams{
		DiskID:       disk.ID + "-missing",
		SourceCellID: disk.ZoneID,
		TargetCellID: "target-cell",
		CreateTaskID: "missing-disk-create-task",
		TaskID:       lock.TaskID,
	}

	err := db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			_, err = storage.LockDisk(ctx, tx, lock)
			if err != nil {
				return err
			}

			return storage.FinishDiskTransfer(ctx, tx, params)
		},
	)
	requireTransferRejection(t, err, "disk not found")
	require.ErrorContains(t, err, params.DiskID)

	// The caller rolled back. Its earlier lock must not be visible.
	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Empty(t, meta.LockTaskID)
}

func TestFinishDiskTransferRequiresAllIDs(t *testing.T) {
	for _, test := range []struct {
		field string
		clear func(*FinishDiskTransferParams)
	}{
		{"DiskID", func(p *FinishDiskTransferParams) { p.DiskID = "" }},
		{"SourceCellID", func(p *FinishDiskTransferParams) { p.SourceCellID = "" }},
		{"TargetCellID", func(p *FinishDiskTransferParams) { p.TargetCellID = "" }},
		{"CreateTaskID", func(p *FinishDiskTransferParams) { p.CreateTaskID = "" }},
		{"TaskID", func(p *FinishDiskTransferParams) { p.TaskID = "" }},
	} {
		t.Run(test.field, func(t *testing.T) {
			params := validTransferParams()
			test.clear(&params)
			requireTransferRejection(t, params.validate(), test.field+`=""`)
		})
	}
}

func TestFinishDiskTransferRequiresReadyDisk(t *testing.T) {
	params := validTransferParams()

	// Keep the identity and ownership valid to isolate the status check.
	for _, status := range []diskStatus{diskStatusCreating, diskStatusDeleting} {
		t.Run(diskStatusToString(status), func(t *testing.T) {
			state := diskState{
				id:           params.DiskID,
				zoneID:       params.SourceCellID,
				createTaskID: params.CreateTaskID,
				lockTaskID:   params.TaskID,
				status:       status,
			}

			err := state.validateTransfer(params)
			requireTransferRejection(t, err, `expected Status="ready"`)
			actual := fmt.Sprintf("got Status=%q", diskStatusToString(status))
			require.ErrorContains(t, err, actual)
		})
	}
}

func TestFinishDiskTransferRollsBackForStaleWorker(t *testing.T) {
	ctx, db, storage := setupTest(t)
	defer db.Close(ctx)
	disk := createDiskForTransfer(t, ctx, storage)

	// The task and the disk must use the same YDB transaction.
	folder := "tasks/" + t.Name()
	config := &tasks_config.TasksConfig{StorageFolder: &folder}
	err := task_storage.CreateYDBTables(ctx, config, db, false)
	require.NoError(t, err)
	tasks, err := task_storage.NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)

	now := time.Now()
	taskID, err := tasks.CreateTask(ctx, task_storage.TaskState{
		IdempotencyKey: t.Name(),
		TaskType:       "disks.TransferVolumeViaLink",
		CreatedAt:      now,
		ModifiedAt:     now,
		Status:         task_storage.TaskStatusReadyToRun,
		Dependencies:   common.NewStringSet(),
		NonCancellable: true,
	})
	require.NoError(t, err)

	// Both workers have the same task ID, but only the second can commit.
	info := task_storage.TaskInfo{ID: taskID}
	stale, err := tasks.LockTaskToRun(ctx, info, now, "worker-a", "run")
	require.NoError(t, err)
	lock := LockDiskParams{DiskID: disk.ID, TaskID: taskID}
	_, err = lockDisk(t, ctx, db, storage, lock)
	require.NoError(t, err)

	info.GenerationID = stale.GenerationID
	current, err := tasks.LockTaskToRun(ctx, info, now, "worker-b", "run")
	require.NoError(t, err)

	// Preparation updates the disk before the generation check rejects it.
	params := FinishDiskTransferParams{
		DiskID:       disk.ID,
		SourceCellID: disk.ZoneID,
		TargetCellID: "target-cell",
		CreateTaskID: disk.CreateTaskID,
		TaskID:       taskID,
	}

	prepared := false
	finish := func(ctx context.Context, tx *persistence.Transaction) error {
		err := storage.FinishDiskTransfer(ctx, tx, params)
		prepared = err == nil
		return err
	}

	stale.Status = task_storage.TaskStatusFinished
	_, err = tasks.UpdateTaskWithPreparation(ctx, stale, finish)
	require.True(t, prepared)
	require.ErrorIs(t, err, errors.NewWrongGenerationError())

	meta, err := storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Equal(t, disk.ZoneID, meta.ZoneID)
	require.Equal(t, taskID, meta.LockTaskID)

	// The current worker can still finish the transfer and release the lock.
	current.Status = task_storage.TaskStatusFinished
	_, err = tasks.UpdateTaskWithPreparation(ctx, current, finish)
	require.NoError(t, err)

	meta, err = storage.GetDiskMeta(ctx, disk.ID)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Equal(t, params.TargetCellID, meta.ZoneID)
	require.Empty(t, meta.LockTaskID)
}
