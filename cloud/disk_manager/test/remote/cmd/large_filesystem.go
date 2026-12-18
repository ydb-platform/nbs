package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"syscall"
	"time"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	test_config "github.com/ydb-platform/nbs/cloud/disk_manager/test/remote/cmd/config"
	private_protos "github.com/ydb-platform/nbs/cloud/filestore/private/api/protos"
	"google.golang.org/protobuf/types/known/timestamppb"
)

////////////////////////////////////////////////////////////////////////////////

const (
	largeFilesystemBlockSize        = 4096
	largeFilesystemTestFilesystemID = "DiskManagerRemoteTests_LargeFilesystem"
)

////////////////////////////////////////////////////////////////////////////////

var errLargeFilesystemSkipped = errors.New("large filesystem test deferred")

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

	_, err := largeFilesystemRunInterval(config)
	return err
}

func largeFilesystemRunInterval(
	config *test_config.TestConfig,
) (time.Duration, error) {

	if !config.GetPeriodicRunsEnabled() {
		return 0, nil
	}

	value := config.GetLargeFilesystemTest().GetRunInterval()
	interval, err := time.ParseDuration(value)
	if err != nil || interval <= 0 {
		return 0, fmt.Errorf(
			"LargeFilesystemTest RunInterval must be positive, got %q",
			value,
		)
	}

	return interval, nil
}

// mayCreateLargeFileSystem rejects if the filesystem ID is still present in
// Disk Manager or Filestore.
func (r *testRun) mayCreateLargeFileSystem(
	ctx context.Context,
	filesystemID string,
) error {

	// Disk Manager retains deleted filesystem metadata in YDB for 30 minutes
	// by default.
	response, err := r.privateClient.ListFilesystems(
		ctx,
		&api.ListFilesystemsRequest{
			CreatingBefore: timestamppb.New(time.Now().Add(time.Second)),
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
		// After a restart, allow one interval for DM to remove a deleted
		// filesystem marker. Do not silently skip persistent metadata.
		if r.testConfig.GetPeriodicRunsEnabled() &&
			r.nextLargeFilesystemRun.IsZero() {

			return fmt.Errorf(
				"%w: waiting for metadata cleanup for %q",
				errLargeFilesystemSkipped,
				filesystemID,
			)
		}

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

	if topology.MainFileSystemID != filesystemID ||
		len(topology.ShardFileSystemIDs) != int(expectedShards) ||
		len(topology.ShardTopology) != int(expectedShards) {

		return nil, fmt.Errorf(
			"unexpected topology: main=%q shard IDs=%d "+
				"shard entries=%d; expected main=%q shards=%d",
			topology.MainFileSystemID,
			len(topology.ShardFileSystemIDs),
			len(topology.ShardTopology),
			filesystemID,
			expectedShards,
		)
	}

	seen := make(map[string]struct{}, len(topology.ShardFileSystemIDs))
	for _, id := range topology.ShardFileSystemIDs {
		if id == "" {
			return nil, fmt.Errorf("topology contains an empty shard ID")
		}

		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf(
				"topology contains duplicate shard ID %q",
				id,
			)
		}

		seen[id] = struct{}{}
	}

	for i, shard := range topology.ShardTopology {
		if shard.Type != uint32(private_protos.TShardTopology_E_ORDINARY) {
			return nil, fmt.Errorf(
				"shard %d has type %d instead of ordinary",
				i,
				shard.Type,
			)
		}

		if _, ok := seen[shard.ShardID]; !ok {
			return nil, fmt.Errorf(
				"shard %d has an unknown or duplicate ID %q",
				i,
				shard.ShardID,
			)
		}

		delete(seen, shard.ShardID)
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
		"Verified filesystem %q: %d ordinary shards, size %d bytes",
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

	interval, err := largeFilesystemRunInterval(r.testConfig)
	if err != nil {
		return resources{}, err
	}

	if interval > 0 {
		if time.Now().Before(r.nextLargeFilesystemRun) {
			return resources{}, fmt.Errorf(
				"%w until %v",
				errLargeFilesystemSkipped,
				r.nextLargeFilesystemRun,
			)
		}
		defer func() {
			r.nextLargeFilesystemRun = time.Now().Add(interval)
		}()
	}

	if !r.testConfig.GetPeriodicRunsEnabled() {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}

	return resources{}, r.runLargeFilesystemScenario(ctx)
}

////////////////////////////////////////////////////////////////////////////////

func (r *testRun) runLargeFilesystemScenario(
	ctx context.Context,
) error {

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
		return err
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
		return fmt.Errorf("submit CreateFilesystem: %w", err)
	}

	log.Printf("CreateFilesystem operation %s started", operation.Id)
	err = r.waitOperation(ctx, operation)
	if err != nil {
		return err
	}

	log.Printf(
		"CreateFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	shardIDs, err := r.checkLargeFilesystemTopology(
		ctx,
		filesystemID.FilesystemId,
		scenario.GetCreateShardCount(),
		createSize,
	)
	if err != nil {
		return err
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
		return fmt.Errorf("submit ResizeFilesystem: %w", err)
	}

	log.Printf("ResizeFilesystem operation %s started", operation.Id)
	err = r.waitOperation(ctx, operation)
	if err != nil {
		return err
	}

	log.Printf(
		"ResizeFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	shardIDs, err = r.checkLargeFilesystemTopology(
		ctx,
		filesystemID.FilesystemId,
		scenario.GetResizeShardCount(),
		resizeSize,
	)
	if err != nil {
		return err
	}

	return r.deleteLargeFilesystem(ctx, filesystemID, shardIDs)
}
