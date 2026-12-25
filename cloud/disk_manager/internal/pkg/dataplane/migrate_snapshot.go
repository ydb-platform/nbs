package dataplane

import (
	"context"

	"github.com/golang/protobuf/proto"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type migrateSnapshotTask struct {
	config     *config.DataplaneConfig
	scheduler  tasks.Scheduler
	srcStorage storage.Storage
	dstStorage storage.Storage
	useS3      bool
	request    *protos.MigrateSnapshotRequest
	state      *protos.MigrateSnapshotTaskState
}

func (t *migrateSnapshotTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *migrateSnapshotTask) Load(
	request, state []byte,
) error {

	t.request = &protos.MigrateSnapshotRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.MigrateSnapshotTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *migrateSnapshotTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	err := t.migrate(ctx, execCtx)
	if err == nil {
		return nil
	}

	srcMeta, metaErr := t.srcStorage.GetSnapshotMeta(
		ctx,
		t.request.SrcSnapshotId,
	)
	if metaErr != nil {
		return metaErr
	}

	if srcMeta != nil && srcMeta.Ready {
		return err
	}

	logging.Info(
		ctx,
		"snapshot %v is not ready in the source, migration ended with: %v",
		t.request.SrcSnapshotId,
		err,
	)
	return nil
}

func (t *migrateSnapshotTask) migrate(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	srcMeta, err := t.srcStorage.CheckSnapshotReady(
		ctx,
		t.request.SrcSnapshotId,
	)
	if err != nil {
		return err
	}

	// A ready snapshot does not change, so the checksum it has before the
	// migration is the one its copy should have after it.
	srcChecksum, err := t.computeChecksum(
		ctx,
		execCtx,
		false, // useDstStorage
	)
	if err != nil {
		return err
	}

	err = t.copySnapshot(ctx, execCtx, srcMeta)
	if err != nil {
		return err
	}

	dstChecksum, err := t.computeChecksum(
		ctx,
		execCtx,
		true, // useDstStorage
	)
	if err != nil {
		return err
	}

	if srcChecksum != dstChecksum {
		return errors.NewNonRetriableErrorf(
			"checksum mismatch for snapshot %v: source %v, destination %v",
			t.request.SrcSnapshotId,
			srcChecksum,
			dstChecksum,
		)
	}

	return nil
}

func (t *migrateSnapshotTask) copySnapshot(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	srcMeta storage.SnapshotMeta,
) error {

	t.state.ChunkCount = srcMeta.ChunkCount

	// The migrated snapshot keeps its disk and checkpoint, so that deleting it
	// deletes the checkpoint. Incrementality is not preserved: the snapshot is
	// an independent full one, so it gets no base here and never becomes a
	// base for the next snapshot of the disk.
	dstMeta, err := t.dstStorage.CreateSnapshot(
		ctx,
		storage.SnapshotMeta{
			BlockSize:    srcMeta.BlockSize,
			ID:           t.request.SrcSnapshotId,
			Disk:         srcMeta.Disk,
			CheckpointID: srcMeta.CheckpointID,
			CreateTaskID: execCtx.GetTaskID(),

			ExcludedFromIncrementalChain: true,
		},
	)
	if err != nil {
		return err
	}

	if dstMeta.Ready {
		return nil
	}

	transferredChunkCount, err := t.transfer(
		ctx,
		execCtx,
		dstMeta.CreateTaskID,
	)
	if err != nil {
		return err
	}

	// A snapshot leaves the ready state before its data is deleted. So if it
	// is still ready here, all its chunks were intact while they were read.
	srcMeta, err = t.srcStorage.CheckSnapshotReady(
		ctx,
		t.request.SrcSnapshotId,
	)
	if err != nil {
		return err
	}

	t.state.MilestoneChunkIndex = t.state.ChunkCount
	t.state.TransferredChunkCount = transferredChunkCount
	t.state.Progress = 1

	dataChunkCount, err := t.dstStorage.GetDataChunkCount(
		ctx,
		t.request.SrcSnapshotId,
	)
	if err != nil {
		return err
	}

	size := srcMeta.Size
	storageSize := dataChunkCount * chunkSize

	t.state.SnapshotSize = size
	t.state.SnapshotStorageSize = storageSize
	t.state.TransferredDataSize =
		uint64(t.state.TransferredChunkCount) * chunkSize

	return t.dstStorage.SnapshotCreated(
		ctx,
		t.request.SrcSnapshotId,
		size,
		storageSize,
		t.state.ChunkCount,
		srcMeta.Encryption,
	)
}

func (t *migrateSnapshotTask) transfer(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	createTaskID string,
) (uint32, error) {

	source := snapshot.NewSnapshotSource(
		t.request.SrcSnapshotId,
		t.srcStorage,
	)
	defer source.Close(ctx)

	target := snapshot.NewSnapshotTarget(
		createTaskID,
		t.request.SrcSnapshotId,
		t.dstStorage,
		true, // ignoreZeroChunks
		t.useS3,
		"", // storageClass
	)
	defer target.Close(ctx)

	transferer := common.Transferer{
		ReaderCount:         t.config.GetReaderCount(),
		WriterCount:         t.config.GetWriterCount(),
		ChunksInflightLimit: t.config.GetChunksInflightLimit(),
		ChunkSize:           chunkSize,
	}

	return transferer.Transfer(
		ctx,
		source,
		target,
		common.Milestone{
			ChunkIndex:            t.state.MilestoneChunkIndex,
			TransferredChunkCount: t.state.TransferredChunkCount,
		},
		func(ctx context.Context, milestone common.Milestone) error {
			_, err := t.srcStorage.CheckSnapshotReady(
				ctx,
				t.request.SrcSnapshotId,
			)
			if err != nil {
				return err
			}

			err = t.dstStorage.CheckSnapshotAlive(
				ctx,
				t.request.SrcSnapshotId,
			)
			if err != nil {
				return err
			}

			t.state.MilestoneChunkIndex = milestone.ChunkIndex
			t.state.TransferredChunkCount = milestone.TransferredChunkCount
			return t.saveProgress(ctx, execCtx)
		},
	)
}

// Schedules the task that computes the checksum of the snapshot in the source
// storage or in the destination one and waits for it.
func (t *migrateSnapshotTask) computeChecksum(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	useDstStorage bool,
) (uint32, error) {

	idempotencyKey := execCtx.GetTaskID() + "_src_checksum"
	if useDstStorage {
		idempotencyKey = execCtx.GetTaskID() + "_dst_checksum"
	}

	taskID, err := t.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
		"dataplane.ComputeSnapshotChecksum",
		"",
		&protos.ComputeSnapshotChecksumRequest{
			SnapshotId:             t.request.SrcSnapshotId,
			UseMigrationDstStorage: useDstStorage,
		},
	)
	if err != nil {
		return 0, err
	}

	response, err := t.scheduler.WaitTask(ctx, execCtx, taskID)
	if err != nil {
		return 0, err
	}

	typedResponse, ok := response.(*protos.ComputeSnapshotChecksumResponse)
	if !ok {
		return 0, errors.NewNonRetriableErrorf(
			"invalid dataplane.ComputeSnapshotChecksum response type %T",
			response,
		)
	}

	return typedResponse.Checksum, nil
}

func (t *migrateSnapshotTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *migrateSnapshotTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &protos.MigrateSnapshotMetadata{
		Progress: t.state.Progress,
	}, nil
}

func (t *migrateSnapshotTask) GetResponse() proto.Message {
	return &protos.MigrateSnapshotResponse{
		SnapshotSize:        t.state.SnapshotSize,
		SnapshotStorageSize: t.state.SnapshotStorageSize,
		TransferredDataSize: t.state.TransferredDataSize,
	}
}

// Snapshot migration should be retried indefinitely.
// We want the migration to converge and ignore most transient errors.
func (t *migrateSnapshotTask) IgnoreRetryLimit() bool {
	return true
}

////////////////////////////////////////////////////////////////////////////////

func (t *migrateSnapshotTask) saveProgress(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {
	if t.state.ChunkCount != 0 {
		t.state.Progress =
			float64(t.state.MilestoneChunkIndex) / float64(t.state.ChunkCount)
	}

	logging.Debug(ctx, "saving state %+v", t.state)
	return execCtx.SaveState(ctx)
}
