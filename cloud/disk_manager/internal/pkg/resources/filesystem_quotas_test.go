package resources

import (
	"context"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/wrappers"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

func requireFilesystemQuotasAreEqual(
	t *testing.T,
	expected FilesystemQuotaMeta,
	actual FilesystemQuotaMeta,
) {

	require.Equal(t, expected.FilesystemID, actual.FilesystemID)
	require.Equal(t, expected.QuotaID, actual.QuotaID)
	require.Equal(t, expected.MaxBytes, actual.MaxBytes)
	require.Equal(t, expected.MaxNodes, actual.MaxNodes)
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

func createReadyFilesystem(
	t *testing.T,
	ctx context.Context,
	storage Storage,
	filesystemID string,
) {

	filesystem := FilesystemMeta{
		ID: filesystemID,
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create_filesystem",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateFilesystem(ctx, filesystem)
	require.NoError(t, err)
	require.NotNil(t, actual)

	filesystem.CreatedAt = time.Now()
	err = storage.FilesystemCreated(ctx, filesystem)
	require.NoError(t, err)
}

func newFilesystemQuota(filesystemID string) FilesystemQuotaMeta {
	return FilesystemQuotaMeta{
		FilesystemID: filesystemID,
		QuotaID:      "quota",
		MaxBytes:     1024,
		MaxNodes:     10,
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestFilesystemQuotasCreateQuota(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)
	createReadyFilesystem(t, ctx, storage, "filesystem")

	quota := newFilesystemQuota("filesystem")

	actual, err := storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)

	expected := quota
	expected.CreateRequest = nil
	requireFilesystemQuotasAreEqual(t, expected, *actual)

	// Check idempotency.
	actual, err = storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)

	quota.CreatedAt = time.Now()
	err = storage.FilesystemQuotaCreated(ctx, quota)
	require.NoError(t, err)

	// Check idempotency.
	err = storage.FilesystemQuotaCreated(ctx, quota)
	require.NoError(t, err)

	// Check idempotency.
	actual, err = storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)

	expected = quota
	expected.CreateRequest = nil
	requireFilesystemQuotasAreEqual(t, expected, *actual)

	other := quota
	other.CreateTaskID = "other"
	actual, err = storage.CreateFilesystemQuota(ctx, other)
	require.NoError(t, err)
	require.Nil(t, actual)

	other = quota
	other.CreateRequest = &wrappers.UInt64Value{
		Value: 2,
	}
	actual, err = storage.CreateFilesystemQuota(ctx, other)
	require.NoError(t, err)
	require.Nil(t, actual)

	// The same quota id in another filesystem is another quota.
	createReadyFilesystem(t, ctx, storage, "other_filesystem")

	actual, err = storage.CreateFilesystemQuota(ctx, newFilesystemQuota("other_filesystem"))
	require.NoError(t, err)
	require.NotNil(t, actual)
}

func TestFilesystemQuotasCreateQuotaInNotReadyFilesystem(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	// The filesystem does not exist.
	_, err = storage.CreateFilesystemQuota(ctx, newFilesystemQuota("filesystem"))
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	filesystem := FilesystemMeta{
		ID: "filesystem",
		CreateRequest: &wrappers.UInt64Value{
			Value: 1,
		},
		CreateTaskID: "create_filesystem",
		CreatingAt:   time.Now(),
		CreatedBy:    "user",
	}

	actual, err := storage.CreateFilesystem(ctx, filesystem)
	require.NoError(t, err)
	require.NotNil(t, actual)

	// The filesystem is being created.
	_, err = storage.CreateFilesystemQuota(ctx, newFilesystemQuota("filesystem"))
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	filesystem.CreatedAt = time.Now()
	err = storage.FilesystemCreated(ctx, filesystem)
	require.NoError(t, err)

	_, err = storage.DeleteFilesystem(
		ctx,
		filesystem.ID,
		"delete_filesystem",
		time.Now(),
	)
	require.NoError(t, err)

	// The filesystem is being deleted.
	_, err = storage.CreateFilesystemQuota(ctx, newFilesystemQuota("filesystem"))
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestFilesystemQuotasDeleteQuota(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)
	createReadyFilesystem(t, ctx, storage, "filesystem")

	quota := newFilesystemQuota("filesystem")

	actual, err := storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)

	expected := quota
	expected.CreateRequest = nil
	expected.DeleteTaskID = "delete"

	actual, err = storage.DeleteFilesystemQuota(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		"delete",
		time.Now(),
	)
	require.NoError(t, err)
	requireFilesystemQuotasAreEqual(t, expected, *actual)

	// The quota is being deleted, so its creation can't be completed.
	quota.CreatedAt = time.Now()
	err = storage.FilesystemQuotaCreated(ctx, quota)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// Check idempotency.
	actual, err = storage.DeleteFilesystemQuota(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		"delete",
		time.Now(),
	)
	require.NoError(t, err)
	requireFilesystemQuotasAreEqual(t, expected, *actual)

	_, err = storage.CreateFilesystemQuota(ctx, quota)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.FilesystemQuotaDeleted(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		time.Now(),
	)
	require.NoError(t, err)

	// Check idempotency.
	err = storage.FilesystemQuotaDeleted(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		time.Now(),
	)
	require.NoError(t, err)

	// Check idempotency.
	actual, err = storage.DeleteFilesystemQuota(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		"delete",
		time.Now(),
	)
	require.NoError(t, err)
	requireFilesystemQuotasAreEqual(t, expected, *actual)

	_, err = storage.CreateFilesystemQuota(ctx, quota)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.FilesystemQuotaCreated(ctx, quota)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestFilesystemQuotasDeleteNonexistentQuota(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)
	createReadyFilesystem(t, ctx, storage, "filesystem")

	quota := FilesystemQuotaMeta{
		FilesystemID: "filesystem",
		QuotaID:      "quota",
		DeleteTaskID: "delete",
	}

	err = storage.FilesystemQuotaDeleted(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		time.Now(),
	)
	require.NoError(t, err)

	created := quota
	created.CreatedAt = time.Now()
	err = storage.FilesystemQuotaCreated(ctx, created)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	deletingAt := time.Now()
	actual, err := storage.DeleteFilesystemQuota(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		"delete",
		deletingAt,
	)
	require.NoError(t, err)
	requireFilesystemQuotasAreEqual(t, quota, *actual)

	// Check idempotency.
	deletingAt = deletingAt.Add(time.Second)
	actual, err = storage.DeleteFilesystemQuota(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		"delete",
		deletingAt,
	)
	require.NoError(t, err)
	requireFilesystemQuotasAreEqual(t, quota, *actual)

	// A create task which is still running can't create the deleted quota.
	_, err = storage.CreateFilesystemQuota(ctx, newFilesystemQuota("filesystem"))
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.FilesystemQuotaDeleted(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		time.Now(),
	)
	require.NoError(t, err)
}

func TestFilesystemQuotasClearDeletedQuotas(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)
	createReadyFilesystem(t, ctx, storage, "filesystem")

	deletedAt := time.Now()
	deletedBefore := deletedAt.Add(-time.Microsecond)

	err = storage.ClearDeletedFilesystemQuotas(ctx, deletedBefore, 10)
	require.NoError(t, err)

	quota := newFilesystemQuota("filesystem")

	actual, err := storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)

	_, err = storage.DeleteFilesystemQuota(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		"delete",
		deletedAt,
	)
	require.NoError(t, err)

	err = storage.FilesystemQuotaDeleted(
		ctx,
		quota.FilesystemID,
		quota.QuotaID,
		deletedAt,
	)
	require.NoError(t, err)

	err = storage.ClearDeletedFilesystemQuotas(ctx, deletedBefore, 10)
	require.NoError(t, err)

	_, err = storage.CreateFilesystemQuota(ctx, quota)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	deletedBefore = deletedAt.Add(time.Microsecond)
	err = storage.ClearDeletedFilesystemQuotas(ctx, deletedBefore, 10)
	require.NoError(t, err)

	actual, err = storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)
}

func TestFilesystemQuotasClearDeletedFilesystemsClearsItsQuotas(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)
	createReadyFilesystem(t, ctx, storage, "filesystem")

	quota := newFilesystemQuota("filesystem")

	actual, err := storage.CreateFilesystemQuota(ctx, quota)
	require.NoError(t, err)
	require.NotNil(t, actual)

	quota.CreatedAt = time.Now()
	err = storage.FilesystemQuotaCreated(ctx, quota)
	require.NoError(t, err)

	deletedAt := time.Now()

	_, err = storage.DeleteFilesystem(ctx, "filesystem", "delete", deletedAt)
	require.NoError(t, err)

	err = storage.FilesystemDeleted(ctx, "filesystem", deletedAt)
	require.NoError(t, err)

	err = storage.ClearDeletedFilesystems(
		ctx,
		deletedAt.Add(time.Microsecond),
		10,
	)
	require.NoError(t, err)

	// The quota of the cleared filesystem is gone, so a filesystem with the
	// same id gets a quota with the same id created by another task.
	createReadyFilesystem(t, ctx, storage, "filesystem")

	other := newFilesystemQuota("filesystem")
	other.CreateTaskID = "other"

	actual, err = storage.CreateFilesystemQuota(ctx, other)
	require.NoError(t, err)
	require.NotNil(t, actual)
}
