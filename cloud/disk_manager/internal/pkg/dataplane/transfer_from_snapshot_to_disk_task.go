package dataplane

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"

	nbs_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type transferFromSnapshotToDiskTask struct {
	config            *config.DataplaneConfig
	performanceConfig *performance_config.PerformanceConfig
	scheduler         tasks.Scheduler
	nbsFactory        nbs_client.Factory
	storage           storage.Storage
	request           *protos.TransferFromSnapshotToDiskRequest
	state             *protos.TransferFromSnapshotToDiskTaskState
}

func (t *transferFromSnapshotToDiskTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *transferFromSnapshotToDiskTask) Load(request, state []byte) error {
	t.request = &protos.TransferFromSnapshotToDiskRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.TransferFromSnapshotToDiskTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *transferFromSnapshotToDiskTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.state.SelectedSource ==
		protos.TransferFromSnapshotToDiskTaskState_UNDECIDED {
		meta, err := t.storage.CheckSnapshotReadyOrBackedUp(
			ctx,
			t.request.SrcSnapshotId,
		)
		if err != nil {
			return err
		}

		if meta == nil {
			t.state.SelectedSource = protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3
		} else {
			t.state.SelectedSource =
				protos.TransferFromSnapshotToDiskTaskState_SNAPSHOT_STORAGE
		}

		if err := execCtx.SaveState(ctx); err != nil {
			return err
		}
	}

	switch t.state.SelectedSource {
	case protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3:
		return t.transferFromBackup(ctx, execCtx)
	case protos.TransferFromSnapshotToDiskTaskState_SNAPSHOT_STORAGE:
		// Keep checking readiness on retries and at ordinary-path milestones.
	default:
		return errors.NewNonRetriableErrorf(
			"unknown snapshot source %v",
			t.state.SelectedSource,
		)
	}

	srcMeta, err := t.storage.CheckSnapshotReady(ctx, t.request.SrcSnapshotId)
	if err != nil {
		return err
	}

	t.state.ChunkCount = srcMeta.ChunkCount

	source := snapshot.NewSnapshotSource(t.request.SrcSnapshotId, t.storage)
	defer source.Close(ctx)

	err = t.setEstimate(ctx, execCtx, source)
	if err != nil {
		return err
	}

	target, err := nbs.NewDiskTarget(
		ctx,
		t.nbsFactory,
		t.request.DstDisk,
		t.request.DstEncryption,
		chunkSize,
		false, // ignoreZeroChunks
		0,     // fillGeneration
		0,     // fillSeqNumber
	)
	if err != nil {
		return err
	}
	defer target.Close(ctx)

	transferer := common.Transferer{
		ReaderCount:         t.config.GetReaderCount(),
		WriterCount:         t.config.GetWriterCount(),
		ChunksInflightLimit: t.config.GetChunksInflightLimit(),
		ChunkSize:           chunkSize,
	}

	transferredChunkCount, err := transferer.Transfer(
		ctx,
		source,
		target,
		common.Milestone{ChunkIndex: t.state.MilestoneChunkIndex},
		func(ctx context.Context, milestone common.Milestone) error {
			_, err := t.storage.CheckSnapshotReady(ctx, t.request.SrcSnapshotId)
			if err != nil {
				return err
			}

			t.state.MilestoneChunkIndex = milestone.ChunkIndex
			t.state.TransferredChunkCount = milestone.TransferredChunkCount
			return t.saveProgress(ctx, execCtx)
		},
	)
	if err != nil {
		return err
	}

	t.state.MilestoneChunkIndex = t.state.ChunkCount
	t.state.TransferredChunkCount = transferredChunkCount
	t.state.Progress = 1
	return nil
}

func (t *transferFromSnapshotToDiskTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.state.SelectedSource !=
		protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3 {

		return nil
	}

	taskID := t.state.TransferFromBackupTaskId
	if len(taskID) == 0 {
		// Recover a child scheduled before its ID could be saved.
		request, err := t.backupRequest()
		if err != nil {
			// An invalid request could not have scheduled a child.
			return nil
		}

		taskID, err = t.scheduleBackupTask(ctx, execCtx, request)
		if err != nil {
			return err
		}
	}

	if _, err := t.scheduler.CancelTask(ctx, taskID); err != nil {
		return err
	}

	return t.scheduler.WaitTaskEnded(ctx, taskID)
}

func (t *transferFromSnapshotToDiskTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	metadata := &protos.TransferFromSnapshotToDiskMetadata{
		Progress:                 t.state.Progress,
		TransferFromBackupTaskId: t.state.TransferFromBackupTaskId,
	}

	if metadata.TransferFromBackupTaskId != "" && metadata.Progress != 1 {
		message, err := t.scheduler.GetTaskMetadata(
			ctx,
			metadata.TransferFromBackupTaskId,
		)
		if err != nil {
			return nil, err
		}

		if child, ok := message.(*protos.TransferFromBackupToDiskMetadata); ok {
			metadata.Progress = child.Progress
		}
	}

	return metadata, nil
}

func (t *transferFromSnapshotToDiskTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

////////////////////////////////////////////////////////////////////////////////

func (t *transferFromSnapshotToDiskTask) backupRequest() (
	*protos.TransferFromBackupToDiskRequest,
	error,
) {

	request := &protos.TransferFromBackupToDiskRequest{
		SrcKind:          t.request.SrcKind,
		SrcId:            t.request.SrcSnapshotId,
		SrcDiskId:        t.request.SrcDiskId,
		DstDisk:          t.request.DstDisk,
		DstEncryption:    t.request.DstEncryption,
		ExpectedFolderId: t.request.ExpectedFolderId,
		WriteZeroChunks:  true,
	}

	child := transferFromBackupToDiskTask{request: request}
	if err := child.validateRequest(); err != nil {
		return nil, err
	}

	if request.SrcKind != protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT &&
		request.SrcKind != protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE {

		return nil, errors.NewNonRetriableErrorf("backup source kind is required")
	}

	if request.SrcKind == protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT && request.SrcDiskId == "" {
		return nil, errors.NewNonRetriableErrorf("backup source disk id is required")
	}

	return request, nil
}

func (t *transferFromSnapshotToDiskTask) scheduleBackupTask(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	request *protos.TransferFromBackupToDiskRequest,
) (string, error) {

	taskID, err := t.scheduler.ScheduleZonalTask(
		headers.SetIncomingIdempotencyKey(
			ctx,
			execCtx.GetTaskID()+"_transfer_from_backup",
		),
		"dataplane.TransferFromBackupToDisk",
		"",
		request.DstDisk.ZoneId,
		request,
	)
	if err != nil {
		return "", err
	}

	t.state.TransferFromBackupTaskId = taskID
	return taskID, execCtx.SaveState(ctx)
}

func (t *transferFromSnapshotToDiskTask) transferFromBackup(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	request, err := t.backupRequest()
	if err != nil {
		return err
	}

	taskID, err := t.scheduleBackupTask(ctx, execCtx, request)
	if err != nil {
		return err
	}

	if _, err := t.scheduler.WaitTask(ctx, execCtx, taskID); err != nil {
		return err
	}

	t.state.Progress = 1
	return nil
}

func (t *transferFromSnapshotToDiskTask) setEstimate(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	source common.Source,
) error {

	bytesToTransfer, err := source.EstimatedBytesToRead(ctx)
	if err != nil {
		return err
	}

	transferBandwidth := t.performanceConfig.GetTransferBetweenDiskAndSnapshotBandwidthMiBs()
	if t.request.DstEncryption != nil {
		transferBandwidth = t.performanceConfig.GetTransferBetweenEncryptedDiskAndSnapshotBandwidthMiBs()
	}

	estimatedDuration := performance.Estimate(bytesToTransfer, transferBandwidth)
	execCtx.SetEstimatedInflightDuration(estimatedDuration)

	logging.Info(
		ctx,
		"bytes to transfer is %v, has encryption is %v, estimated duration is %v",
		bytesToTransfer, t.request.DstEncryption != nil, estimatedDuration,
	)

	return nil
}

func (t *transferFromSnapshotToDiskTask) saveProgress(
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
