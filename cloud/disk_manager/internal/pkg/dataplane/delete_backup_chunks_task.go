package dataplane

import (
	"context"
	"sync/atomic"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"golang.org/x/sync/errgroup"
)

////////////////////////////////////////////////////////////////////////////////

const backupChunkDeleteRequestSize = 100

type backupChunkDeleter interface {
	DeleteChunks(ctx context.Context, chunkIDs []string) ([]string, error)
}

// Deletes the follower objects of chunks deleted from chunk_blobs. A chunk is
// queued by its last unref; chunk IDs are never reused, so deleting the object
// later cannot hit a live chunk.
//
// The queue is read in pages of batchSize by chunk_id and sent in requests of
// backupChunkDeleteRequestSize keys, each confirmed in YDB on its own. Reading
// the next page does not wait for the requests of the previous one: a slow
// request holds one slot of inflightLimit, not the whole pass.
type deleteBackupChunksTask struct {
	storage       storage.Storage
	backupS3      backupChunkDeleter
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

	for {
		sent, err := t.deleteQueuedChunks(ctx)
		if err != nil {
			return err
		}

		if !sent {
			return errors.NewInterruptExecutionError()
		}
	}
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

// One pass over the queue. Returns whether any chunk was sent for deletion.
// The keys of a failed request stay in the queue: the pass stops reading,
// waits for the requests already sent and returns the error for a retry.
func (t *deleteBackupChunksTask) deleteQueuedChunks(
	ctx context.Context,
) (bool, error) {

	var group errgroup.Group
	group.SetLimit(t.inflightLimit)
	var failed atomic.Bool

	sent := false
	after := ""
	var err error
	for !failed.Load() {
		var chunkIDs []string
		chunkIDs, err = t.storage.GetBackupChunksToDelete(ctx, after, t.batchSize)
		if err != nil || len(chunkIDs) == 0 {
			break
		}

		for i := 0; i < len(chunkIDs); i += backupChunkDeleteRequestSize {
			end := min(i+backupChunkDeleteRequestSize, len(chunkIDs))
			batch := chunkIDs[i:end]
			// Blocks while inflightLimit requests are running.
			group.Go(func() error {
				err := t.deleteChunks(ctx, batch)
				if err != nil {
					failed.Store(true)
				}
				return err
			})
		}

		sent = true
		after = chunkIDs[len(chunkIDs)-1]
	}

	groupErr := group.Wait()
	if err != nil {
		return sent, err
	}
	return sent, groupErr
}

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
