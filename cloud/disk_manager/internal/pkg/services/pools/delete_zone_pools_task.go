package pools

import (
	"context"
	"fmt"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Deletes all pools of a disabled zone. After that nothing new is created in
// the zone: base disks without overlay disks are deleted, and base disks with
// overlay disks are deleted as soon as their overlay disks are.
type deleteZonePoolsTask struct {
	scheduler  tasks.Scheduler
	storage    storage.Storage
	zonePolicy *zones.Policy
	request    *protos.DeleteZonePoolsRequest
	state      *protos.DeleteZonePoolsTaskState
}

func (t *deleteZonePoolsTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *deleteZonePoolsTask) Load(request, state []byte) error {
	t.request = &protos.DeleteZonePoolsRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.DeleteZonePoolsTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *deleteZonePoolsTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	zoneID := t.request.ZoneId

	if !t.zonePolicy.IsDisabled(zoneID) {
		// The config that disables the zone may be not delivered to this host
		// yet.
		return errors.NewRetriableErrorf(
			"zone %v is not disabled on this host",
			zoneID,
		)
	}

	// A pool may be configured again by a host that does not know yet that
	// the zone is disabled, so the pools are listed until there are none.
	for {
		if len(t.state.ImageIds) == 0 {
			imageIDs, err := t.listPools(ctx)
			if err != nil {
				return err
			}

			if len(imageIDs) == 0 {
				return nil
			}

			logging.Info(
				ctx,
				"Deleting %v pools of disabled zone %v",
				len(imageIDs),
				zoneID,
			)

			t.state.ImageIds = imageIDs
			t.state.Generation++

			err = execCtx.SaveState(ctx)
			if err != nil {
				return err
			}
		}

		err := t.deletePools(ctx, execCtx)
		if err != nil {
			return err
		}

		t.state.ImageIds = nil

		err = execCtx.SaveState(ctx)
		if err != nil {
			return err
		}
	}
}

func (t *deleteZonePoolsTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *deleteZonePoolsTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *deleteZonePoolsTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

////////////////////////////////////////////////////////////////////////////////

func (t *deleteZonePoolsTask) listPools(
	ctx context.Context,
) ([]string, error) {

	poolInfos, err := t.storage.GetReadyPoolInfos(ctx)
	if err != nil {
		return nil, err
	}

	var imageIDs []string
	for _, poolInfo := range poolInfos {
		if poolInfo.ZoneID == t.request.ZoneId {
			imageIDs = append(imageIDs, poolInfo.ImageID)
		}
	}

	return imageIDs, nil
}

func (t *deleteZonePoolsTask) deletePools(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	taskIDs := make([]string, 0, len(t.state.ImageIds))

	for _, imageID := range t.state.ImageIds {
		idempotencyKey := fmt.Sprintf(
			"%v_%v_%v",
			execCtx.GetTaskID(),
			imageID,
			t.state.Generation,
		)

		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
			"pools.DeletePool",
			fmt.Sprintf(
				"Delete pool of disabled zone, imageID=%v, zoneID=%v",
				imageID,
				t.request.ZoneId,
			),
			&protos.DeletePoolRequest{
				ImageId: imageID,
				ZoneId:  t.request.ZoneId,
			},
		)
		if err != nil {
			return err
		}

		taskIDs = append(taskIDs, taskID)
	}

	for _, taskID := range taskIDs {
		_, err := t.scheduler.WaitTask(ctx, execCtx, taskID)
		if err != nil {
			return err
		}
	}

	return nil
}
