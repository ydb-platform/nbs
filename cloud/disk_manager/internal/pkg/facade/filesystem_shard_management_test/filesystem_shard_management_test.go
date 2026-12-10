package tests

import (
	"context"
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
	require.GreaterOrEqual(t, topology.MaxShardCount, uint32(resizeShardCount))
	require.Len(t, topology.ShardFileSystemIDs, expectedCount)
	require.Len(t, topology.ShardTopology, expectedCount)
	for i, shard := range topology.ShardTopology {
		require.Equal(t, uint32(private_protos.TShardTopology_E_ORDINARY), shard.Type)
		require.Equal(t, topology.ShardFileSystemIDs[i], shard.ShardID)
	}

	stats, err := client.GetStorageStats(ctx, filesystemID)
	require.NoError(t, err)
	require.Equal(t, uint64(expectedSize/blockSize), stats.TotalBlocksCount)
	return topology.ShardFileSystemIDs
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
	createdShardIDs := checkShardTopology(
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
	resizedShardIDs := checkShardTopology(
		t,
		ctx,
		nfsClient,
		filesystemID,
		resizeShardCount,
		resizeSize,
	)
	require.Equal(t, createdShardIDs, resizedShardIDs[:len(createdShardIDs)])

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
	require.True(
		t,
		nfs.IsNotFoundError(err),
		"expected filesystem to be absent, got %v",
		err,
	)
	cleanupNeeded = false
}
