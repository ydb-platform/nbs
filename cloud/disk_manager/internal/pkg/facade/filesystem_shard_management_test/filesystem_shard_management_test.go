package tests

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
	private_protos "github.com/ydb-platform/nbs/cloud/filestore/private/api/protos"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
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
) {

	t.Helper()

	topology, err := client.GetFileSystemTopology(ctx, filesystemID)
	require.NoError(t, err)
	require.Equal(t, filesystemID, topology.MainFileSystemID)
	require.GreaterOrEqual(t, topology.MaxShardCount, uint32(resizeShardCount))
	require.Len(t, topology.ShardFileSystemIDs, expectedCount)
	require.Len(t, topology.ShardTopology, expectedCount)
	for _, shard := range topology.ShardTopology {
		require.Equal(t, uint32(private_protos.TShardTopology_E_ORDINARY), shard.Type)
	}

	stats, err := client.GetStorageStats(ctx, filesystemID)
	require.NoError(t, err)
	require.Equal(t, uint64(expectedSize/blockSize), stats.TotalBlocksCount)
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

	cleanupNeeded := true
	defer func() {
		if !cleanupNeeded {
			return
		}

		operation, cleanupErr := client.DeleteFilesystem(
			testcommon.GetRequestContext(t, ctx),
			&disk_manager.DeleteFilesystemRequest{FilesystemId: fsID},
		)
		if cleanupErr == nil {
			cleanupErr = internal_client.WaitOperation(ctx, client, operation.Id)
		}

		if cleanupErr != nil {
			t.Errorf("filesystem cleanup failed: %v", cleanupErr)
		}
	}()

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
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	t.Logf(
		"create %d shards completed in %v, operation %s",
		createShardCount,
		time.Since(started),
		operation.Id,
	)
	checkShardTopology(
		t,
		ctx,
		nfsClient,
		filesystemID,
		createShardCount,
		createSize,
	)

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
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	t.Logf(
		"resize to %d shards completed in %v, operation %s",
		resizeShardCount,
		time.Since(started),
		operation.Id,
	)
	checkShardTopology(
		t,
		ctx,
		nfsClient,
		filesystemID,
		resizeShardCount,
		resizeSize,
	)

	started = time.Now()
	operation, err = client.DeleteFilesystem(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.DeleteFilesystemRequest{FilesystemId: fsID},
	)
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, operation.Id))
	t.Logf(
		"delete %d shards completed in %v, operation %s",
		resizeShardCount,
		time.Since(started),
		operation.Id,
	)

	_, err = nfsClient.GetFileSystemTopology(ctx, filesystemID)
	var clientErr *nfs_client.ClientError
	require.True(
		t,
		errors.As(err, &clientErr),
		"expected a Filestore error, got %v",
		err,
	)
	require.True(
		t,
		clientErr.Code == nfs_client.E_NOT_FOUND ||
			clientErr.Facility() == nfs_client.FACILITY_SCHEMESHARD &&
				clientErr.Status() == 2,
		"expected filesystem to be absent, got %v",
		err,
	)
	cleanupNeeded = false
}
