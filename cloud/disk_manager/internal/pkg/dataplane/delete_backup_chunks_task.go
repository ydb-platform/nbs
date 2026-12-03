package dataplane

import (
	"context"
	"sync/atomic"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"golang.org/x/sync/errgroup"
)

////////////////////////////////////////////////////////////////////////////////

// Deletes the follower objects of chunks deleted from chunk_blobs. A chunk is
// queued by its last unref; chunk IDs are never reused, so deleting the object
// later cannot hit a live chunk.
//
// Reads the queue once per run in pages ordered by chunk_id. Each page is
// deleted in one S3 request and its successful keys are confirmed in YDB.
// Failed keys stay queued for the next run; other requests continue. A request
// that deletes nothing stops reading new pages: S3 is likely unavailable.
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

	var group errgroup.Group
	group.SetLimit(t.inflightLimit)

	var stop atomic.Bool
	after := ""
	var readErr error
	for !stop.Load() {
		var chunkIDs []string
		chunkIDs, readErr = t.storage.GetBackupChunksToDelete(ctx, after, t.batchSize)
		if readErr != nil || len(chunkIDs) == 0 {
			break
		}

		group.Go(func() error {
			return t.deleteChunks(ctx, chunkIDs, &stop)
		})

		after = chunkIDs[len(chunkIDs)-1]
	}

	groupErr := group.Wait()
	if readErr != nil {
		if groupErr != nil {
			logging.Warn(ctx, "failed to delete backup chunks: %v", groupErr)
		}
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
	stop *atomic.Bool,
) error {

	deleted, deleteErr := t.backupS3.DeleteChunks(ctx, chunkIDs)
	t.registry.Counter("backup/deletedChunks").Add(int64(len(deleted)))
	if len(deleted) == 0 {
		stop.Store(true)
		return deleteErr
	}

	// Acknowledge the confirmed keys even if another key failed.
	if err := t.storage.BackupChunksDeleted(ctx, deleted); err != nil {
		return err
	}
	t.registry.Counter("backup/dequeuedChunks").Add(int64(len(deleted)))
	return deleteErr
}
