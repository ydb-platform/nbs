package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_api "github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
)

////////////////////////////////////////////////////////////////////////////////

func TestFilesystemServiceCreateEmptyFilesystem(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateFilesystem(
		reqCtx,
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-a",
				FilesystemId: filesystemID,
			},
			BlockSize: 4096,
			Size:      4096000,
			Kind:      disk_manager.FilesystemKind_FILESYSTEM_KIND_HDD,
			CloudId:   "cloud",
			FolderId:  "folder",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				FilesystemId: filesystemID,
			},
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestDeleteExistingFilesystem(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateFilesystem(
		reqCtx,
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-a",
				FilesystemId: filesystemID,
			},
			BlockSize: 4096,
			Size:      4096000,
			Kind:      disk_manager.FilesystemKind_FILESYSTEM_KIND_HDD,
			CloudId:   "cloud",
			FolderId:  "folder",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				FilesystemId: filesystemID,
				ZoneId:       "zone-a",
			},
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestDeleteNonExistingFilesystem(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name() + "_NonExistent"

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				FilesystemId: filesystemID,
			},
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	// Should be idempotent.
	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				FilesystemId: filesystemID,
			},
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestDeleteFilesystemInCell(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()
	operation, err := client.CreateFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-c",
				FilesystemId: filesystemID,
			},
			BlockSize: 4096,
			Size:      4096000,
			Kind:      disk_manager.FilesystemKind_FILESYSTEM_KIND_SSD,
			CloudId:   "cloud",
			FolderId:  "folder-with-cells",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-c", // pass zone id, not cell id
				FilesystemId: filesystemID,
			},
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	cellNfsClient := testcommon.NewNfsTestingClient(t, ctx, "zone-c-shard1")
	defer cellNfsClient.Close()

	_, err = cellNfsClient.CreateSession(
		ctx,
		filesystemID,
		"",
		true,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Path not found")

	testcommon.CheckConsistency(t, ctx)
}

func TestResizeNonExistingFilesystemReturnsError(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name() + "_NonExistent"

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.ResizeFilesystem(
		reqCtx,
		&disk_manager.ResizeFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-a",
				FilesystemId: filesystemID,
			},
			Size: 8192000,
		},
	)
	require.Error(t, err)
	require.Empty(t, operation)
	require.Contains(t, err.Error(), "no such filesystem")

	testcommon.CheckConsistency(t, ctx)
}

func TestCreateFilesystemInCells(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()
	operation, err := client.CreateFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-c",
				FilesystemId: filesystemID,
			},
			BlockSize: 4096,
			Size:      4096000,
			Kind:      disk_manager.FilesystemKind_FILESYSTEM_KIND_SSD,
			CloudId:   "cloud",
			FolderId:  "folder-with-cells",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	cellNfsClient := testcommon.NewNfsTestingClient(t, ctx, "zone-c-shard1")
	require.NoError(t, err)
	defer cellNfsClient.Close()

	session, err := cellNfsClient.CreateSession(
		ctx,
		filesystemID,
		"",
		true,
	)
	require.NoError(t, err)
	defer session.Close(ctx)
	zoneNfsClient := testcommon.NewNfsTestingClient(t, ctx, "zone-c")
	require.NoError(t, err)
	defer zoneNfsClient.Close()

	_, err = zoneNfsClient.CreateSession(
		ctx,
		filesystemID,
		"",
		true,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Path not found")

	testcommon.CheckConsistency(t, ctx)
}

func TestResizeFilesystemInCellsByZoneID(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()
	operation, err := client.CreateFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-c",
				FilesystemId: filesystemID,
			},
			BlockSize: 4096,
			Size:      4096000,
			Kind:      disk_manager.FilesystemKind_FILESYSTEM_KIND_SSD,
			CloudId:   "cloud",
			FolderId:  "folder-with-cells",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err = client.ResizeFilesystem(
		reqCtx,
		&disk_manager.ResizeFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-c",
				FilesystemId: filesystemID,
			},
			Size: 8192000,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestResizeFilesystem(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()
	operation, err := client.CreateFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-a",
				FilesystemId: filesystemID,
			},
			BlockSize: 4096,
			Size:      4096000,
			Kind:      disk_manager.FilesystemKind_FILESYSTEM_KIND_HDD,
			CloudId:   "cloud",
			FolderId:  "folder",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err = client.ResizeFilesystem(
		reqCtx,
		&disk_manager.ResizeFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-a",
				FilesystemId: filesystemID,
			},
			Size: 8192000,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestFilesystemServiceCreateExternalFilesystem(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := t.Name()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateFilesystem(
		reqCtx,
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-a",
				FilesystemId: filesystemID,
			},
			BlockSize:  4096,
			Size:       4096000,
			Kind:       disk_manager.FilesystemKind_FILESYSTEM_KIND_HDD,
			IsExternal: true,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	waitOperationOrTimeout := func(
		errorMesssage string,
		shouldTimeout bool,
		timeout time.Duration,
		operationID string,
	) {

		opCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		err = internal_client.WaitOperation(opCtx, client, operationID)
		if shouldTimeout {
			require.Error(t, err, errorMesssage)
			require.Contains(
				t,
				err.Error(),
				"context deadline exceeded",
				errorMesssage,
			)
		} else {
			require.NoError(t, err, errorMesssage)
		}
	}

	// Validate CreateFilesystem task is stuck
	waitOperationOrTimeout(
		"CreateFilesystem.1",
		true, /* should timeout */
		60*time.Second,
		operation.Id,
	)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	err = privateClient.FinishExternalFilesystemCreation(
		ctx,
		&internal_api.FinishExternalFilesystemCreationRequest{
			FilesystemId:               filesystemID,
			ExternalStorageClusterName: "external-cluster-1",
		},
	)
	require.NoError(t, err)

	response := disk_manager.CreateFilesystemResponse{}
	err = internal_client.WaitResponse(ctx, client, operation.Id, &response)
	require.NoError(t, err)
	require.Equal(t, "external-cluster-1", response.ExternalStorageClusterName)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				FilesystemId: filesystemID,
			},
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)

	// Validate DeleteFilesystem task is stuck
	waitOperationOrTimeout(
		"DeleteFilesystem.1",
		true, /* should timeout */
		60*time.Second,
		operation.Id,
	)

	err = privateClient.FinishExternalFilesystemDeletion(
		ctx,
		&internal_api.FinishExternalFilesystemDeletionRequest{
			FilesystemId: filesystemID,
		},
	)
	require.NoError(t, err)

	// Validate DeleteFilesystem finish succesfully
	waitOperationOrTimeout(
		"DeleteFilesystem.2",
		false, /* should not timeout */
		60*time.Second,
		operation.Id,
	)

	testcommon.CheckConsistency(t, ctx)
}

func TestFilesystemServiceCreateDeleteQuota(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	filesystemID := &disk_manager.FilesystemId{
		ZoneId:       "zone-a",
		FilesystemId: t.Name(),
	}

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateFilesystem(
		reqCtx,
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: filesystemID,
			BlockSize:    4096,
			Size:         4096000,
			Kind:         disk_manager.FilesystemKind_FILESYSTEM_KIND_HDD,
			CloudId:      "cloud",
			FolderId:     "folder",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.CreateQuota(
		reqCtx,
		&disk_manager.CreateQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "quota",
			MaxBytes:     1024 * 1024,
			MaxNodes:     10,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	nfsClient := testcommon.NewNfsTestingClient(t, ctx, "zone-a")
	defer nfsClient.Close()

	quotas, err := nfsClient.ListQuotas(ctx, filesystemID.FilesystemId)
	require.NoError(t, err)
	require.Len(t, quotas, 1)
	require.Equal(t, "quota", quotas[0].Name)
	require.Equal(t, uint64(1024*1024), quotas[0].MaxBytes)
	require.Equal(t, uint64(10), quotas[0].MaxNodes)

	response, err := client.ListQuotas(
		ctx,
		&disk_manager.ListQuotasRequest{FilesystemId: filesystemID},
	)
	require.NoError(t, err)
	require.Len(t, response.Quotas, 1)
	require.Equal(t, "quota", response.Quotas[0].QuotaId)

	quota, err := client.GetQuota(
		ctx,
		&disk_manager.GetQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "quota",
		},
	)
	require.NoError(t, err)
	require.Equal(t, "quota", quota.QuotaId)
	require.Equal(t, uint64(1024*1024), quota.MaxBytes)
	require.Equal(t, uint64(10), quota.MaxNodes)

	_, err = client.GetQuota(
		ctx,
		&disk_manager.GetQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "other",
		},
	)
	require.Error(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.UpdateQuota(
		reqCtx,
		&disk_manager.UpdateQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "quota",
			MaxBytes:     2 * 1024 * 1024,
			MaxNodes:     20,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	quota, err = client.GetQuota(
		ctx,
		&disk_manager.GetQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "quota",
		},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(2*1024*1024), quota.MaxBytes)
	require.Equal(t, uint64(20), quota.MaxNodes)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.UpdateQuota(
		reqCtx,
		&disk_manager.UpdateQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "other",
			MaxBytes:     1024 * 1024,
			MaxNodes:     10,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.ErrorContains(t, err, "quota does not exist")

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteQuota(
		reqCtx,
		&disk_manager.DeleteQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "quota",
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	quotas, err = nfsClient.ListQuotas(ctx, filesystemID.FilesystemId)
	require.NoError(t, err)
	require.Empty(t, quotas)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteFilesystem(
		reqCtx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: filesystemID,
		},
	)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}
