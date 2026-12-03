package dataplane

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/checksum"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Reads all the chunks of the snapshot and computes its checksum, see
// checksum.State for the format. Does not change the snapshot.
type computeSnapshotChecksumTask struct {
	config            *config.DataplaneConfig
	performanceConfig *performance_config.PerformanceConfig
	storage           storage.Storage
	request           *protos.ComputeSnapshotChecksumRequest
	state             *protos.ComputeSnapshotChecksumTaskState
}

func (t *computeSnapshotChecksumTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *computeSnapshotChecksumTask) Load(request, state []byte) error {
	t.request = &protos.ComputeSnapshotChecksumRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.ComputeSnapshotChecksumTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *computeSnapshotChecksumTask) IgnoreRetryLimit() bool {
	return true
}

func (t *computeSnapshotChecksumTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	snapshotMeta, err := t.checkSnapshotReady(ctx)
	if err != nil {
		return err
	}

	// It is not saved: a ready snapshot does not change.
	chunkCount := snapshotMeta.ChunkCount

	source := snapshot.NewSnapshotSource(t.request.SnapshotId, t.storage)
	defer source.Close(ctx)

	err = t.setEstimate(ctx, execCtx, source)
	if err != nil {
		return err
	}

	// The target does not outlive the attempt, so it is restored from the
	// saved state.
	// The storage returns all the chunks of the chunk map, the ones after the
	// chunk count of the snapshot as well. A restore and a migration would
	// read them too, but a snapshot should not have them: its chunk map is
	// damaged, so the target fails on such a chunk and the task with it.
	target := checksum.NewTarget(
		checksum.State{
			MilestoneChunkIndex: t.state.MilestoneChunkIndex,
			Checksum:            t.state.Checksum,
		},
		chunkCount,
	)
	defer target.Close(ctx)

	transferer := common.Transferer{
		ReaderCount:         t.config.GetReaderCount(),
		WriterCount:         t.config.GetWriterCount(),
		ChunksInflightLimit: t.config.GetChunksInflightLimit(),
		ChunkSize:           chunkSize,
	}

	_, err = transferer.Transfer(
		ctx,
		source,
		target,
		// Chunks before the milestone are already covered by Checksum.
		common.Milestone{ChunkIndex: t.state.MilestoneChunkIndex},
		func(ctx context.Context, milestone common.Milestone) error {
			_, err := t.checkSnapshotReady(ctx)
			if err != nil {
				return err
			}

			// All the chunks before the milestone are written.
			t.state.MilestoneChunkIndex = milestone.ChunkIndex
			t.state.Checksum = target.AdvanceTo(milestone.ChunkIndex)
			return t.saveProgress(ctx, execCtx, chunkCount)
		},
	)
	if err != nil {
		return err
	}

	// All the chunks are written, and the last milestone might be behind the
	// last of them.
	t.state.MilestoneChunkIndex = chunkCount
	t.state.Checksum = target.AdvanceTo(chunkCount)
	t.state.Progress = 1
	return nil
}

func (t *computeSnapshotChecksumTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *computeSnapshotChecksumTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &protos.ComputeSnapshotChecksumMetadata{
		Progress: t.state.Progress,
	}, nil
}

func (t *computeSnapshotChecksumTask) GetResponse() proto.Message {
	return &protos.ComputeSnapshotChecksumResponse{
		Checksum: t.state.Checksum,
	}
}

////////////////////////////////////////////////////////////////////////////////

func (t *computeSnapshotChecksumTask) checkSnapshotReady(
	ctx context.Context,
) (storage.SnapshotMeta, error) {

	snapshotMeta, err := t.storage.CheckSnapshotReady(
		ctx,
		t.request.SnapshotId,
	)

	// The storage reports a missing or not ready snapshot with a silent
	// error: such an error is not counted in the metrics of failed tasks.
	// The checksum is requested for a snapshot that has been seen ready, so
	// here it is a failure that should be noticed.
	nonRetriableError := errors.NewEmptyNonRetriableError()
	if errors.As(err, &nonRetriableError) && nonRetriableError.Silent {
		return snapshotMeta, errors.NewNonRetriableError(nonRetriableError.Err)
	}

	return snapshotMeta, err
}

func (t *computeSnapshotChecksumTask) setEstimate(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	source common.Source,
) error {

	bytesToRead, err := source.EstimatedBytesToRead(ctx)
	if err != nil {
		return err
	}

	estimatedDuration := performance.Estimate(
		bytesToRead,
		t.performanceConfig.GetTransferBetweenDiskAndSnapshotBandwidthMiBs(),
	)
	execCtx.SetEstimatedInflightDuration(estimatedDuration)

	logging.Info(
		ctx,
		"bytes to read is %v, estimated duration is %v",
		bytesToRead,
		estimatedDuration,
	)

	return nil
}

func (t *computeSnapshotChecksumTask) saveProgress(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	chunkCount uint32,
) error {

	if chunkCount != 0 {
		// The milestone might be after the chunk count for a moment if the
		// snapshot has a chunk after it: the task is about to fail on this
		// chunk.
		t.state.Progress = min(
			float64(t.state.MilestoneChunkIndex)/float64(chunkCount),
			1,
		)
	}

	logging.Debug(ctx, "saving state %+v", t.state)
	return execCtx.SaveState(ctx)
}
