package images

import (
	"context"

	"github.com/golang/protobuf/proto"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	services_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

type exportImageTask struct {
	scheduler tasks.Scheduler
	storage   resources.Storage
	config    *server_config.ExportConfig
	request   *api.ExportImageRequest
	state     *protos.ExportImageTaskState
}

func (t *exportImageTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *exportImageTask) Load(request, state []byte) error {
	t.request = &api.ExportImageRequest{}
	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	t.state = &protos.ExportImageTaskState{}
	if len(state) == 0 {
		// Nothing is saved yet, so the task takes the mode from the config.
		// The state keeps it for the later attempts and for the cancellation.
		t.state.HoldResource = t.config.GetHoldResource()
		return nil
	}

	return proto.Unmarshal(state, t.state)
}

// Checks the image and builds the request of the dataplane task.
func (t *exportImageTask) newDataplaneRequest(
	ctx context.Context,
) (*dataplane_protos.ExportSnapshotRequest, error) {

	// The scheduler persists x-task-id and restores it in the runner.
	// It identifies the Compute task, not this one.
	computeTaskID := headers.GetTaskID(ctx)
	if computeTaskID == "" {
		return nil, errors.NewNonRetriableErrorf(
			"Compute export task ID is missing from x-task-id",
		)
	}

	meta, err := t.storage.GetImageMeta(ctx, t.request.ImageId)
	if err != nil {
		return nil, err
	}

	if meta == nil || !meta.Ready {
		return nil, services_common.NewPublicNotReadyForExportError(
			"image",
			t.request.ImageId,
			meta != nil,
		)
	}

	if meta.FolderID != t.request.FolderId {
		return nil, errors.NewNonRetriableErrorf(
			"image folder does not match export request",
		)
	}

	if common.Find(t.config.GetForbiddenFolderIds(), meta.FolderID) {
		return nil, errors.NewNonRetriableErrorf(
			"image export is forbidden for folder %v",
			meta.FolderID,
		)
	}

	diskID := meta.SrcDiskID
	var blockSize uint32
	if diskID != "" {
		// The disk row can survive disk deletion until metadata cleanup.
		disk, err := t.storage.GetDiskMeta(ctx, diskID)
		if err != nil {
			return nil, err
		}

		if disk != nil {
			blockSize = disk.BlockSize
		}
	}

	return &dataplane_protos.ExportSnapshotRequest{
		SnapshotId:       t.request.ImageId,
		ImageId:          t.request.ImageId,
		ComputeTaskId:    computeTaskID,
		FolderId:         meta.FolderID,
		BlockSize:        blockSize,
		SkipSnapshotLock: t.state.HoldResource,
		Destination:      t.request.Dst,
		DecryptionInfo:   t.request.DecryptionInfo,
	}, nil
}

// Returns the dataplane task scheduled first with the saved request: the
// idempotency key is the same for every call.
func (t *exportImageTask) scheduleDataplaneTask(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) (string, error) {

	return t.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(
			ctx,
			execCtx.GetTaskID()+"_export",
		),
		"dataplane.ExportImageToS3",
		"",
		t.state.DataplaneRequest,
	)
}

func (t *exportImageTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.state.Response != nil {
		return nil
	}

	if t.state.DataplaneTaskId == "" {
		if t.state.DataplaneRequest == nil {
			request, err := t.newDataplaneRequest(ctx)
			if err != nil {
				return err
			}

			// Saved before the dataplane task is scheduled: Cancel looks for
			// the task by this request.
			t.state.DataplaneRequest = request
			if err := execCtx.SaveState(ctx); err != nil {
				return err
			}
		}

		taskID, err := t.scheduleDataplaneTask(ctx, execCtx)
		if err != nil {
			return err
		}

		t.state.DataplaneTaskId = taskID
		if err := execCtx.SaveState(ctx); err != nil {
			return err
		}
	}

	response, err := t.scheduler.WaitTask(ctx, execCtx, t.state.DataplaneTaskId)
	if err != nil {
		return err
	}

	exportResponse, ok := response.(*api.ExportResponse)
	if !ok {
		return errors.NewNonRetriableErrorf(
			"unexpected image export response type",
		)
	}

	t.state.Response = exportResponse
	return execCtx.SaveState(ctx)
}

func (t *exportImageTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	taskID := t.state.DataplaneTaskId
	if taskID == "" {
		if t.state.DataplaneRequest == nil {
			// Run schedules the dataplane task only after it saves the request,
			// and the save of an earlier run fails once the cancellation has
			// started.
			return nil
		}

		// The dataplane task may be scheduled without its ID saved. Scheduling
		// it again finds it, or creates it to be cancelled at once: an earlier
		// run that schedules it later gets the same task.
		var err error
		taskID, err = t.scheduleDataplaneTask(ctx, execCtx)
		if err != nil {
			return err
		}
	}

	_, err := t.scheduler.CancelTask(ctx, taskID)
	if err != nil {
		return err
	}

	return t.scheduler.WaitTaskEnded(ctx, taskID)
}

func (t *exportImageTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	if t.state.Response != nil {
		return &api.ExportMetadata{Progress: 1}, nil
	}

	if t.state.DataplaneTaskId == "" {
		return &api.ExportMetadata{}, nil
	}

	return t.scheduler.GetTaskMetadata(ctx, t.state.DataplaneTaskId)
}

func (t *exportImageTask) GetResponse() proto.Message {
	if t.state.Response == nil {
		return &api.ExportResponse{}
	}

	return t.state.Response
}
