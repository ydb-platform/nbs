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
	other = newFilesystemQuota("other_filesystem")
	other.CreateTaskID = "other"
	actual, err = storage.CreateFilesystemQuota(ctx, other)
	require.NoError(t, err)
	require.NotNil(t, actual)

	// Another quota id in the same filesystem is another quota.
	other = newFilesystemQuota("filesystem")
	other.QuotaID = "other_quota"
	other.CreateTaskID = "other"
	actual, err = storage.CreateFilesystemQuota(ctx, other)
	require.NoError(t, err)
	require.NotNil(t, actual)
}

func TestFilesystemQuotasDeleteQuota(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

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
