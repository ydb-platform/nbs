package tests

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_api "github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
	private_protos "github.com/ydb-platform/nbs/cloud/filestore/private/api/protos"
)

////////////////////////////////////////////////////////////////////////////////

const (
	createShardCount = 100
	resizeShardCount = 200
	blockSize        = 4096
)

////////////////////////////////////////////////////////////////////////////////

func checkShardTopology(
	t *testing.T,
	ctx context.Context,
	client nfs.Client,
	filesystemID string,
	expectedCount int,
	expectedSize int64,
) []string {

	t.Helper()

	topology, err := client.GetFileSystemTopology(ctx, filesystemID)
	require.NoError(t, err)
	require.Equal(t, filesystemID, topology.MainFileSystemID)
	require.Len(t, topology.ShardFileSystemIDs, expectedCount)
	require.Len(t, topology.ShardTopology, expectedCount)
	for i, shard := range topology.ShardTopology {
		require.Equal(
			t,
			uint32(private_protos.TShardTopology_E_ORDINARY),
			shard.Type,
		)
		require.Equal(t, topology.ShardFileSystemIDs[i], shard.ShardID)
	}

	stats, err := client.GetStorageStats(ctx, filesystemID)
	require.NoError(t, err)
	require.Equal(t, uint64(expectedSize/blockSize), stats.TotalBlocksCount)
	return topology.ShardFileSystemIDs
}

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

////////////////////////////////////////////////////////////////////////////////

// Cover Disk Manager to Filestore integration with throttled shard management
// across create, resize, and delete.
func TestCreateResizeDelete100To200ShardFilesystem(t *testing.T) {
	ctx := testcommon.NewContext()
	shardAllocationUnit, err := strconv.ParseInt(
		os.Getenv("DISK_MANAGER_RECIPE_NFS_SHARD_ALLOCATION_UNIT"),
		10,
		64,
	)
	require.NoError(t, err)
	require.Positive(t, shardAllocationUnit)

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()
	nfsClient := testcommon.NewNfsTestingClient(t, ctx, "zone-a")
	defer nfsClient.Close()

	filesystemID := t.Name()
	fsID := &disk_manager.FilesystemId{
		ZoneId:       "zone-a",
		FilesystemId: filesystemID,
	}

	// Verify the initial shard topology and filesystem size.
	createSize := createShardCount * shardAllocationUnit
	started := time.Now()
	operation, err := client.CreateFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: fsID,
			BlockSize:    blockSize,
			Size:         createSize,
			Kind:         disk_manager.FilesystemKind_FILESYSTEM_KIND_SSD,
			CloudId:      "cloud",
			FolderId:     "folder",
		},
	)
	require.NoError(t, err)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	t.Logf(
		"create %d shards completed in %v, operation %s",
		createShardCount,
		time.Since(started),
		operation.Id,
	)
	createdShardIDs := checkShardTopology(
		t,
		ctx,
		nfsClient,
		filesystemID,
		createShardCount,
		createSize,
	)

	// Verify that resizing preserves the original shard IDs.
	resizeSize := resizeShardCount * shardAllocationUnit
	started = time.Now()
	operation, err = client.ResizeFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.ResizeFilesystemRequest{
			FilesystemId: fsID,
			Size:         resizeSize,
		},
	)
	require.NoError(t, err)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	t.Logf(
		"resize to %d shards completed in %v, operation %s",
		resizeShardCount,
		time.Since(started),
		operation.Id,
	)
	resizedShardIDs := checkShardTopology(
		t,
		ctx,
		nfsClient,
		filesystemID,
		resizeShardCount,
		resizeSize,
	)
	require.Equal(t, createdShardIDs, resizedShardIDs[:len(createdShardIDs)])

	// Verify that the filesystem is absent after deletion.
	started = time.Now()
	operation, err = client.DeleteFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.DeleteFilesystemRequest{FilesystemId: fsID},
	)
	require.NoError(t, err)

	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	t.Logf(
		"delete %d shards completed in %v, operation %s",
		resizeShardCount,
		time.Since(started),
		operation.Id,
	)

	exists, err := nfsClient.FilesystemExists(ctx, filesystemID)
	require.NoError(t, err)
	require.False(t, exists)
}
