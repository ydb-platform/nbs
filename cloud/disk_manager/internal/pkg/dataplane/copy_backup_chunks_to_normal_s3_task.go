package dataplane

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	storage_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"golang.org/x/sync/errgroup"
)

type copyBackupChunksToNormalS3Task struct {
	store         *storage.BackupChunksCopyStorage
	backupFactory recoveryBackupFactory
	ioDepth       int
	metrics       storage_metrics.Metrics
	request       *protos.CopyBackupChunksToNormalS3Request
}

func (t *copyBackupChunksToNormalS3Task) Save() ([]byte, error) {
	return proto.Marshal(&protos.CopyBackupChunksToNormalS3TaskState{})
}

func (t *copyBackupChunksToNormalS3Task) Load(request, state []byte) error {
	t.request = &protos.CopyBackupChunksToNormalS3Request{}
	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	return proto.Unmarshal(state, &protos.CopyBackupChunksToNormalS3TaskState{})
}

func (t *copyBackupChunksToNormalS3Task) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *copyBackupChunksToNormalS3Task) GetResponse() proto.Message {
	return &empty.Empty{}
}

func (t *copyBackupChunksToNormalS3Task) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	return nil
}

func (t *copyBackupChunksToNormalS3Task) Run(
	ctx context.Context,
	_ tasks.ExecutionContext,
) error {

	if t.ioDepth <= 0 {
		return errors.NewNonRetriableErrorf("copy IO depth must be positive")
	}

	batch, completed, err := t.store.GetCopyBatch(
		ctx,
		t.request.CopyTaskId,
		t.request.BatchId,
	)
	if err != nil || completed {
		return err
	}

	source, err := t.backupFactory(t.request.BackupSource)
	if err != nil {
		return err
	}

	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(t.ioDepth)
	for _, id := range batch.Chunks {
		id := id
		group.Go(func() error {
			object, err := source.GetObject(groupCtx, "chunks/"+id)
			if err != nil {
				return err
			}

			chunk := common.Chunk{ID: id, Data: make([]byte, chunkSize)}
			if err := chunks.DecodeS3Chunk(
				groupCtx,
				object,
				&chunk,
				t.metrics,
			); err != nil {
				return err
			}

			return t.store.PutChunkObject(groupCtx, id, object)
		})
	}

	if err := group.Wait(); err != nil {
		return err
	}

	return t.store.CompleteCopyBatch(
		ctx,
		t.request.CopyTaskId,
		t.request.BatchId,
	)
}
