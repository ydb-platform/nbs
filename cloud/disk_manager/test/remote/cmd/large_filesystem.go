package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"time"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	test_config "github.com/ydb-platform/nbs/cloud/disk_manager/test/remote/cmd/config"
	"google.golang.org/protobuf/types/known/timestamppb"
)

////////////////////////////////////////////////////////////////////////////////

const (
	largeFilesystemBlockSize        = 4096
	largeFilesystemTestFilesystemID = "DiskManagerRemoteTests_LargeFilesystem"
)

////////////////////////////////////////////////////////////////////////////////

func validateLargeFilesystemTestConfig(config *test_config.TestConfig) error {
	scenario := config.GetLargeFilesystemTest()
	if scenario == nil {
		return fmt.Errorf("LargeFilesystemTest is required")
	}

	createShards := scenario.GetCreateShardCount()
	resizeShards := scenario.GetResizeShardCount()
	if createShards == 0 || resizeShards <= createShards {
		return fmt.Errorf(
			"LargeFilesystemTest shard counts must be positive and increasing",
		)
	}

	shardAllocationUnit := scenario.GetShardAllocationUnit()
	if shardAllocationUnit == 0 ||
		shardAllocationUnit%largeFilesystemBlockSize != 0 {

		return fmt.Errorf(
			"LargeFilesystemTest ShardAllocationUnit must be positive " +
				"and block aligned",
		)
	}

	if uint64(resizeShards) > math.MaxInt64/shardAllocationUnit {
		return fmt.Errorf(
			"LargeFilesystemTest resized filesystem size exceeds int64",
		)
	}

	return nil
}

// mayCreateLargeFileSystem rejects if the filesystem ID is still present in
// Disk Manager or Filestore.
func (r *testRun) mayCreateLargeFileSystem(
	ctx context.Context,
	filesystemID string,
) error {

	// DeletedFilesystemExpirationTimeout defaults to 30m. For periodic
	// runs on devlab, we recommend 5m so Disk Manager can clear the metadata
	// during the 10-minute pause before the next run reuses the same ID.
	response, err := r.privateClient.ListFilesystems(
		ctx,
		&api.ListFilesystemsRequest{
			FolderId:       folderID,
			CreatingBefore: timestamppb.New(time.Now().Add(time.Hour)),
		},
	)
	if err != nil {
		return fmt.Errorf("list Disk Manager filesystems: %w", err)
	}

	metadataExists := false
	for _, id := range response.GetFilesystemIds() {
		if id == filesystemID {
			metadataExists = true
			break
		}
	}

	exists, err := r.nfsClient.FilesystemExists(ctx, filesystemID)
	if err != nil {
		return fmt.Errorf(
			"cannot determine whether filesystem %q exists in Filestore: %w",
			filesystemID,
			err,
		)
	}

	if exists {
		if metadataExists {
			return fmt.Errorf(
				"filesystem %q is live in Filestore and has Disk Manager "+
					"metadata; delete it before reusing the ID",
				filesystemID,
			)
		}

		return fmt.Errorf("filesystem %q is live in Filestore", filesystemID)
	}

	if metadataExists {
		return fmt.Errorf(
			"filesystem %q has Disk Manager metadata but is absent in "+
				"Filestore; this may be a deleted-filesystem marker "+
				"awaiting cleanup",
			filesystemID,
		)
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (r *testRun) checkLargeFilesystemTopology(
	ctx context.Context,
	filesystemID string,
	expectedShards uint32,
	expectedSize int64,
) ([]string, error) {

	started := time.Now()
	topology, err := r.nfsClient.GetFileSystemTopology(ctx, filesystemID)
	log.Printf(
		"GetFileSystemTopology(%q, expected shards=%d) took %v, err=%v",
		filesystemID,
		expectedShards,
		time.Since(started),
		err,
	)
	if err != nil {
		return nil, fmt.Errorf("get filesystem topology: %w", err)
	}

	if count := len(topology.ShardFileSystemIDs); count != int(expectedShards) {
		return nil, fmt.Errorf(
			"filesystem %q has %d shards, expected %d",
			filesystemID,
			count,
			expectedShards,
		)
	}

	started = time.Now()
	stats, err := r.nfsClient.GetStorageStats(ctx, filesystemID)
	log.Printf(
		"GetStorageStats(%q) took %v, err=%v",
		filesystemID,
		time.Since(started),
		err,
	)
	if err != nil {
		return nil, fmt.Errorf("get filesystem size: %w", err)
	}

	expectedBlocks := uint64(expectedSize / largeFilesystemBlockSize)
	if stats.TotalBlocksCount != expectedBlocks {
		return nil, fmt.Errorf(
			"filesystem has %d blocks; expected %d",
			stats.TotalBlocksCount,
			expectedBlocks,
		)
	}

	log.Printf(
		"Verified filesystem %q: %d shards, size %d bytes",
		filesystemID,
		expectedShards,
		expectedSize,
	)
	return topology.ShardFileSystemIDs, nil
}

////////////////////////////////////////////////////////////////////////////////

func (r *testRun) deleteLargeFilesystem(
	ctx context.Context,
	id *disk_manager.FilesystemId,
	shardIDs []string,
) error {

	started := time.Now()
	operation, err := r.dmClient.DeleteFilesystem(
		r.getRequestContext(ctx),
		&disk_manager.DeleteFilesystemRequest{FilesystemId: id},
	)
	if err != nil {
		return fmt.Errorf("submit DeleteFilesystem: %w", err)
	}

	log.Printf("DeleteFilesystem operation %s started", operation.Id)
	err = r.waitOperation(ctx, operation)
	if err != nil {
		return err
	}

	log.Printf(
		"DeleteFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	started = time.Now()
	// Resize verifies at least two shards. Sample the first and last to avoid
	// logging an expected E_NOT_FOUND for every deleted shard.
	filesystemIDs := []string{
		id.FilesystemId,
		shardIDs[0],
		shardIDs[len(shardIDs)-1],
	}

	for _, filesystemID := range filesystemIDs {
		exists, err := r.nfsClient.FilesystemExists(ctx, filesystemID)
		if err != nil {
			return fmt.Errorf(
				"cannot confirm deletion of filesystem path %q: %w",
				filesystemID,
				err,
			)
		}

		if exists {
			return fmt.Errorf(
				"filesystem path %q still exists after DeleteFilesystem",
				filesystemID,
			)
		}
	}

	log.Printf(
		"Verified deletion of main filesystem and sampled shards %q in %v",
		filesystemIDs,
		time.Since(started),
	)
	return nil
}

////////////////////////////////////////////////////////////////////////////////

func testCreateResizeDeleteLargeFilesystem(
	ctx context.Context,
	r *testRun,
) (resources, error) {

	r.resetLaunchID()
	scenario := r.testConfig.GetLargeFilesystemTest()
	unit := scenario.GetShardAllocationUnit()
	createSize := int64(uint64(scenario.GetCreateShardCount()) * unit)
	resizeSize := int64(uint64(scenario.GetResizeShardCount()) * unit)
	filesystemID := &disk_manager.FilesystemId{
		ZoneId:       r.testConfig.GetZoneID(),
		FilesystemId: largeFilesystemTestFilesystemID,
	}

	err := r.mayCreateLargeFileSystem(ctx, filesystemID.FilesystemId)
	if err != nil {
		return resources{}, err
	}

	started := time.Now()
	operation, err := r.dmClient.CreateFilesystem(
		r.getRequestContext(ctx),
		&disk_manager.CreateFilesystemRequest{
			FilesystemId: filesystemID,
			CloudId:      cloudID,
			FolderId:     folderID,
			BlockSize:    largeFilesystemBlockSize,
			Size:         createSize,
			Kind:         disk_manager.FilesystemKind_FILESYSTEM_KIND_SSD,
		},
	)
	if err != nil {
		return resources{}, fmt.Errorf("submit CreateFilesystem: %w", err)
	}

	log.Printf("CreateFilesystem operation %s started", operation.Id)
	err = r.waitOperation(ctx, operation)
	if err != nil {
		return resources{}, err
	}

	log.Printf(
		"CreateFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	_, err = r.checkLargeFilesystemTopology(
		ctx,
		filesystemID.FilesystemId,
		scenario.GetCreateShardCount(),
		createSize,
	)
	if err != nil {
		return resources{}, err
	}

	started = time.Now()
	operation, err = r.dmClient.ResizeFilesystem(
		r.getRequestContext(ctx),
		&disk_manager.ResizeFilesystemRequest{
			FilesystemId: filesystemID,
			Size:         resizeSize,
		},
	)
	if err != nil {
		return resources{}, fmt.Errorf("submit ResizeFilesystem: %w", err)
	}

	log.Printf("ResizeFilesystem operation %s started", operation.Id)
	err = r.waitOperation(ctx, operation)
	if err != nil {
		return resources{}, err
	}

	log.Printf(
		"ResizeFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	shardIDs, err := r.checkLargeFilesystemTopology(
		ctx,
		filesystemID.FilesystemId,
		scenario.GetResizeShardCount(),
		resizeSize,
	)
	if err != nil {
		return resources{}, err
	}

	return resources{}, r.deleteLargeFilesystem(ctx, filesystemID, shardIDs)
}
