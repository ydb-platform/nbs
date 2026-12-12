package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	test_config "github.com/ydb-platform/nbs/cloud/disk_manager/test/remote/cmd/config"
	private_protos "github.com/ydb-platform/nbs/cloud/filestore/private/api/protos"
	"google.golang.org/protobuf/types/known/timestamppb"
)

////////////////////////////////////////////////////////////////////////////////

const (
	largeFilesystemBlockSize = 4096
	// Keep in sync with NCloud::NFileStore::ShardNumPrefix in core/model.h.
	largeFilesystemShardIDPrefix  = "_s"
	largeFilesystemCleanupWorkers = 32
)

////////////////////////////////////////////////////////////////////////////////

func validateLargeFilesystemTestConfig(config *test_config.TestConfig) error {
	// TODO: Configure periodic runs to test a 10 PiB filesystem.
	if config.GetPeriodicRunsEnabled() {
		return fmt.Errorf("large filesystem test requires PeriodicRunsEnabled=false")
	}
	if len(config.GetSkippedTests()) != 0 {
		return fmt.Errorf("large filesystem test does not support SkippedTests")
	}

	scenario := config.GetLargeFilesystemTest()
	if scenario == nil || scenario.GetFilesystemID() == "" {
		return fmt.Errorf("LargeFilesystemTest requires FilesystemID")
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
			"LargeFilesystemTest ShardAllocationUnit must be positive and block aligned",
		)
	}

	if uint64(resizeShards) > math.MaxInt64/shardAllocationUnit {
		return fmt.Errorf("LargeFilesystemTest resized filesystem size exceeds int64")
	}
	if _, err := largeFilesystemScenarioTimeout(scenario); err != nil {
		return err
	}

	return nil
}

func largeFilesystemScenarioTimeout(
	scenario *test_config.LargeFilesystemTestConfig,
) (time.Duration, error) {

	timeout, err := time.ParseDuration(scenario.GetScenarioTimeout())
	if err != nil || timeout <= 0 {
		return 0, fmt.Errorf(
			"LargeFilesystemTest ScenarioTimeout must be a positive duration, got %q",
			scenario.GetScenarioTimeout(),
		)
	}
	return timeout, nil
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

	_, err = r.nfsClient.GetFileSystemTopology(ctx, filesystemID)
	if err == nil {
		if metadataExists {
			return fmt.Errorf(
				"filesystem %q is live in Filestore and has Disk Manager metadata; "+
					"delete it before reusing the ID",
				filesystemID,
			)
		}
		return fmt.Errorf("filesystem %q is live in Filestore", filesystemID)
	}

	if !nfs.IsNotFoundError(err) {
		return fmt.Errorf(
			"cannot determine whether filesystem %q exists in Filestore: %w",
			filesystemID,
			err,
		)
	}
	if metadataExists {
		return fmt.Errorf(
			"filesystem %q has Disk Manager metadata but is absent in Filestore; "+
				"this may be a deleted-filesystem marker awaiting cleanup",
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

	topology, err := r.nfsClient.GetFileSystemTopology(ctx, filesystemID)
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
			return nil, fmt.Errorf("topology contains duplicate shard ID %q", id)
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

	stats, err := r.nfsClient.GetStorageStats(ctx, filesystemID)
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
	if err = r.waitOperation(ctx, operation); err != nil {
		return err
	}

	log.Printf(
		"DeleteFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	for _, filesystemID := range append([]string{id.FilesystemId}, shardIDs...) {
		_, err = r.nfsClient.GetFileSystemTopology(ctx, filesystemID)
		if err == nil {
			return fmt.Errorf(
				"filesystem path %q still exists after DeleteFilesystem",
				filesystemID,
			)
		}

		if !nfs.IsNotFoundError(err) {
			return fmt.Errorf(
				"cannot confirm deletion of filesystem path %q: %w",
				filesystemID,
				err,
			)
		}
	}

	log.Printf(
		"Verified deletion of main filesystem and %d known shard paths",
		len(shardIDs),
	)
	return nil
}

////////////////////////////////////////////////////////////////////////////////

// cleanupOrphanShards checks every shard ID that the scenario could have
// created, including shards missing from the main filesystem's topology.
func (r *testRun) cleanupOrphanShards(
	ctx context.Context,
	filesystemID string,
	shardCount uint32,
) error {

	shardNumbers := make(chan uint32)
	var workers sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	var failedCount uint32
	var deletedCount uint32

	recordError := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		failedCount++
		if firstErr == nil {
			firstErr = err
		}
	}

	// Each worker processes one shard at a time, bounding concurrent NFS calls.
	for i := 0; i < largeFilesystemCleanupWorkers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for shardNumber := range shardNumbers {
				shardID := fmt.Sprintf(
					"%s%s%d",
					filesystemID,
					largeFilesystemShardIDPrefix,
					shardNumber,
				)
				_, err := r.nfsClient.GetFileSystemTopology(ctx, shardID)
				if nfs.IsNotFoundError(err) {
					continue
				}
				if err != nil {
					recordError(fmt.Errorf("probe shard %q: %w", shardID, err))
					continue
				}

				if err = r.nfsClient.Delete(ctx, shardID, false); err != nil {
					recordError(fmt.Errorf("delete orphan shard %q: %w", shardID, err))
					continue
				}
				_, err = r.nfsClient.GetFileSystemTopology(ctx, shardID)
				if !nfs.IsNotFoundError(err) {
					recordError(fmt.Errorf(
						"confirm deletion of orphan shard %q: %v",
						shardID,
						err,
					))
					continue
				}

				mu.Lock()
				deletedCount++
				mu.Unlock()
			}
		}()
	}

sendShards:
	for i := uint32(0); i < shardCount; i++ {
		select {
		case <-ctx.Done():
			break sendShards
		case shardNumbers <- i + 1:
		}
	}
	close(shardNumbers)
	workers.Wait()

	log.Printf(
		"Checked up to %d shard paths and deleted %d orphan shards",
		shardCount,
		deletedCount,
	)
	if err := ctx.Err(); err != nil {
		return errors.Join(firstErr, fmt.Errorf("orphan shard cleanup: %w", err))
	}
	if firstErr != nil {
		return fmt.Errorf("failed to clean up %d shard paths: %w", failedCount, firstErr)
	}
	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (r *testRun) runLargeFilesystemTest(ctx context.Context) error {
	const name = "testCreateResizeDeleteLargeFilesystem"
	timeout, err := largeFilesystemScenarioTimeout(
		r.testConfig.GetLargeFilesystemTest(),
	)
	if err != nil {
		return err
	}
	signalCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, timeout)
	defer cancel()

	log.Printf("Starting test %s", name)
	if err := r.runLargeFilesystemScenario(ctx); err != nil {
		r.reportFailure(name)
		return fmt.Errorf("test %s failed: %w", name, err)
	}

	log.Printf("Test %s succeeded", name)
	r.reportSuccessTest(name)
	r.reportSuccess()
	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (r *testRun) runLargeFilesystemScenario(
	ctx context.Context,
) (result error) {

	r.resetLaunchID()
	scenario := r.testConfig.GetLargeFilesystemTest()
	createSize := int64(
		uint64(scenario.GetCreateShardCount()) * scenario.GetShardAllocationUnit(),
	)
	resizeSize := int64(
		uint64(scenario.GetResizeShardCount()) * scenario.GetShardAllocationUnit(),
	)
	filesystemID := &disk_manager.FilesystemId{
		ZoneId:       r.testConfig.GetZoneID(),
		FilesystemId: scenario.GetFilesystemID(),
	}

	if err := r.mayCreateLargeFileSystem(
		ctx,
		filesystemID.FilesystemId,
	); err != nil {

		return err
	}

	var shardIDs []string
	created := true
	defer func() {
		if !created {
			return
		}

		cleanupErrors := []error{result}
		defer func() {
			result = errors.Join(cleanupErrors...)
		}()

		cleanupCtx, cancel := context.WithTimeout(newContext(), 90*time.Minute)
		defer cancel()
		if topology, err := r.nfsClient.GetFileSystemTopology(
			cleanupCtx,
			filesystemID.FilesystemId,
		); err == nil {

			shardIDs = topology.ShardFileSystemIDs
		}

		if err := r.deleteLargeFilesystem(
			cleanupCtx,
			filesystemID,
			shardIDs,
		); err != nil {

			cleanupErrors = append(
				cleanupErrors,
				fmt.Errorf("cleanup failed: %w", err),
			)
		}

		_, err := r.nfsClient.GetFileSystemTopology(
			cleanupCtx,
			filesystemID.FilesystemId,
		)
		if err == nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf(
				"cannot sweep orphan shards while main filesystem %q still exists",
				filesystemID.FilesystemId,
			))
			return
		}
		if !nfs.IsNotFoundError(err) {
			cleanupErrors = append(cleanupErrors, fmt.Errorf(
				"cannot confirm removal of main filesystem %q before orphan shard sweep: %w",
				filesystemID.FilesystemId,
				err,
			))
			return
		}
		if err = r.cleanupOrphanShards(
			cleanupCtx,
			filesystemID.FilesystemId,
			scenario.GetResizeShardCount(),
		); err != nil {
			cleanupErrors = append(
				cleanupErrors,
				fmt.Errorf("orphan shard cleanup failed: %w", err),
			)
		}
	}()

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
	if err = r.waitOperation(ctx, operation); err != nil {
		return err
	}

	log.Printf(
		"CreateFilesystem operation %s completed in %v",
		operation.Id,
		time.Since(started),
	)
	shardIDs, err = r.checkLargeFilesystemTopology(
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
	if err = r.waitOperation(ctx, operation); err != nil {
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

	if err = r.deleteLargeFilesystem(ctx, filesystemID, shardIDs); err != nil {
		return err
	}

	created = false
	return nil
}
