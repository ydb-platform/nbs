package dataplane

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"golang.org/x/sync/errgroup"
)

////////////////////////////////////////////////////////////////////////////////

const backupChunkDeleteRequestSize = 100

// Deletes the follower objects of chunks deleted from chunk_blobs. A chunk is
// queued by its last unref; chunk IDs are never reused, so deleting the object
// later cannot hit a live chunk.
//
// Reads the queue once per run in pages ordered by chunk_id. Each request
// deletes up to backupChunkDeleteRequestSize keys and confirms its successes
// in YDB. Failed keys stay queued for the next run; other requests continue.
type deleteBackupChunksTask struct {
	storage       storage.Storage
	backupS3      *backup.S3
	batchSize     int
	inflightLimit int
	registry      metrics.Registry
}

func (t *deleteBackupChunksTask) Save() ([]byte, error) {
	return nil, nil
}

func (t *deleteBackupChunksTask) Load(_, _ []byte) error {
	return nil
}

func (t *deleteBackupChunksTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.inflightLimit < 1 {
		return errors.NewNonRetriableErrorf("DeleteBackupChunksInflightLimit must be positive")
	}

	var group errgroup.Group
	group.SetLimit(t.inflightLimit)

	after := ""
	var readErr error
	for {
		var chunkIDs []string
		chunkIDs, readErr = t.storage.GetBackupChunksToDelete(ctx, after, t.batchSize)
		if readErr != nil || len(chunkIDs) == 0 {
			break
		}

		for i := 0; i < len(chunkIDs); i += backupChunkDeleteRequestSize {
			end := min(i+backupChunkDeleteRequestSize, len(chunkIDs))
			batch := chunkIDs[i:end]
			group.Go(func() error {
				return t.deleteChunks(ctx, batch)
			})
		}

		after = chunkIDs[len(chunkIDs)-1]
	}

	groupErr := group.Wait()
	if readErr != nil {
		return readErr
	}
	if groupErr != nil {
		return groupErr
	}
	return errors.NewInterruptExecutionError()
}

func (t *deleteBackupChunksTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *deleteBackupChunksTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *deleteBackupChunksTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

////////////////////////////////////////////////////////////////////////////////

// Deleting a missing object succeeds, so a repeated request is safe.
func (t *deleteBackupChunksTask) deleteChunks(
	ctx context.Context,
	chunkIDs []string,
) error {

	deleted, err := t.backupS3.DeleteChunks(ctx, chunkIDs)
	t.registry.Counter("backup/deletedChunks").Add(int64(len(deleted)))
	if len(deleted) == 0 {
		return err
	}

	// Acknowledge the confirmed keys even if another key failed.
	ackErr := t.storage.BackupChunksDeleted(ctx, deleted)
	if ackErr != nil {
		return ackErr
	}
	t.registry.Counter("backup/dequeuedChunks").Add(int64(len(deleted)))
	return err
}
