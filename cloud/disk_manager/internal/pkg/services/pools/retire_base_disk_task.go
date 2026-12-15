package pools

import (
	"context"
	"fmt"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type retireBaseDiskTask struct {
	scheduler  tasks.Scheduler
	storage    storage.Storage
	nbsFactory nbs.Factory
	zonePolicy *zones.Policy
	request    *protos.RetireBaseDiskRequest
	state      *protos.RetireBaseDiskTaskState
}

func (t *retireBaseDiskTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *retireBaseDiskTask) Load(request, state []byte) error {
	t.request = &protos.RetireBaseDiskRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.RetireBaseDiskTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *retireBaseDiskTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	baseDiskID := t.request.BaseDiskId
	selfTaskID := execCtx.GetTaskID()

	var rebaseInfos []storage.RebaseInfo
	var err error
	if t.request.UseBaseDiskAsSrc {
		if t.request.SrcDisk != nil {
			return errors.NewNonRetriableErrorf(
				"UseBaseDiskAsSrc and SrcDisk cannot both be specified",
			)
		}

		rebaseInfos, err = t.storage.RetireBaseDiskUsingBaseDiskAsSource(
			ctx,
			baseDiskID,
			t.request.UseImageSize,
		)
	} else {
		rebaseInfos, err = t.storage.RetireBaseDisk(
			ctx,
			baseDiskID,
			t.request.SrcDisk,
			t.request.UseImageSize,
		)
	}
	if err != nil {
		return err
	}

	// The request does not tell the zone of the base disk, but its overlay
	// disks are in the same zone. In a disabled zone they are gone together
	// with the base disk, so there is nothing to rebase and nothing to wait
	// for. In a temporarily unavailable zone overlay disks can't be rebased
	// until the zone comes back, and the task does not wait for that.
	for _, info := range rebaseInfos {
		zoneID := info.OverlayDisk.ZoneId
		if !t.zonePolicy.IsAvailable(zoneID) {
			logging.Warn(
				ctx,
				"Not retiring base disk %v: zone %v is %v",
				baseDiskID,
				zoneID,
				t.zonePolicy.State(zoneID),
			)
			return nil
		}
	}

	rebaseTasks := make([]string, 0)

	for _, info := range rebaseInfos {
		idempotencyKey := selfTaskID
		idempotencyKey += "_" + info.OverlayDisk.DiskId
		idempotencyKey += "_" + info.TargetBaseDiskID

		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
			"pools.RebaseOverlayDisk",
			fmt.Sprintf(
				"Rebase overlay disk %v from %v to %v",
				info.OverlayDisk.DiskId,
				info.BaseDiskID,
				info.TargetBaseDiskID,
			),
			&protos.RebaseOverlayDiskRequest{
				OverlayDisk:      info.OverlayDisk,
				BaseDiskId:       info.BaseDiskID,
				TargetBaseDiskId: info.TargetBaseDiskID,
				SlotGeneration:   info.SlotGeneration,
			},
		)
		if err != nil {
			return err
		}

		rebaseTasks = append(rebaseTasks, taskID)
	}

	for _, taskID := range rebaseTasks {
		err := t.scheduler.WaitTaskEnded(ctx, taskID)
		if err != nil {
			return err
		}
	}

	retired, err := t.storage.IsBaseDiskRetired(ctx, baseDiskID)
	if err != nil {
		return err
	}

	if !retired {
		// NBS-3316: loop until base disk is retired.
		return errors.NewInterruptExecutionError()
	}

	return nil
}

func (t *retireBaseDiskTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *retireBaseDiskTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *retireBaseDiskTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
