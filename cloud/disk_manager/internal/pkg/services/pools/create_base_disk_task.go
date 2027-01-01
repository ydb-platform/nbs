package pools

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type createBaseDiskTask struct {
	cloudID  string
	folderID string

	scheduler  tasks.Scheduler
	storage    storage.Storage
	nbsFactory nbs.Factory
	request    *protos.CreateBaseDiskRequest
	state      *protos.CreateBaseDiskTaskState
}

func (t *createBaseDiskTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *createBaseDiskTask) Load(request, state []byte) error {
	t.request = &protos.CreateBaseDiskRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.CreateBaseDiskTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *createBaseDiskTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return tasks.RunSteps(t.state.Step, []tasks.StepFunc{
		func(stop *bool) error {
			baseDisk := t.request.BaseDisk

			client, err := t.nbsFactory.GetClient(ctx, baseDisk.ZoneId)
			if err != nil {
				return err
			}

			baseDiskBlockCount, err := t.baseDiskBlockCount()
			if err != nil {
				return err
			}

			return client.Create(ctx, nbs.CreateDiskParams{
				ID:              baseDisk.DiskId,
				BlocksCount:     baseDiskBlockCount,
				BlockSize:       baseDiskBlockSize,
				Kind:            types.DiskKind_DISK_KIND_SSD,
				CloudID:         t.cloudID,
				FolderID:        t.folderID,
				PartitionsCount: 1, // Should be deleted after NBS-1896.
				IsSystem:        true,
			})
		},
		func(stop *bool) (err error) {
			var taskID string

			zoneID := t.request.BaseDisk.ZoneId

			if t.request.SrcDisk != nil {
				taskID, err = t.scheduler.ScheduleZonalTask(
					headers.SetIncomingIdempotencyKey(ctx, execCtx.GetTaskID()),
					"dataplane.TransferFromDiskToDisk",
					"",
					zoneID,
					&dataplane_protos.TransferFromDiskToDiskRequest{
						SrcDisk:                 t.request.SrcDisk,
						SrcDiskBaseCheckpointId: "",
						SrcDiskCheckpointId:     t.request.SrcDiskCheckpointId,
						DstDisk:                 t.request.BaseDisk,
						// The source base disk may be larger than the base
						// disk being created (an image sized base disk
						// created from a default sized one), the image fits
						// into both. Without this bound the transfer would
						// scan the unused tail of the source (up to 4 TiB,
						// chunk by chunk) to estimate the amount of data to
						// transfer, and it does that from scratch on every
						// restart, which may take longer than the interval
						// between restarts.
						MaxSizeBytes: t.baseDiskSize(),
					},
				)
				if err != nil {
					return err
				}
			} else {
				srcKind := dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE

				taskID, err = t.scheduler.ScheduleZonalTask(
					headers.SetIncomingIdempotencyKey(
						ctx,
						execCtx.GetTaskID(),
					),
					"dataplane.TransferFromSnapshotToDisk",
					"",
					zoneID,
					&dataplane_protos.TransferFromSnapshotToDiskRequest{
						SrcSnapshotId: t.request.SrcImageId,
						SrcKind:       srcKind,
						DstDisk:       t.request.BaseDisk,
					},
				)
				if err != nil {
					return err
				}
			}

			_, err = t.scheduler.WaitTask(ctx, execCtx, taskID)
			return err
		},
		func(stop *bool) error {
			checkpointID := t.request.BaseDiskCheckpointId
			baseDisk := t.request.BaseDisk

			client, err := t.nbsFactory.GetClient(ctx, baseDisk.ZoneId)
			if err != nil {
				return err
			}

			return client.CreateCheckpoint(
				ctx,
				nbs.CheckpointParams{
					DiskID:       baseDisk.DiskId,
					CheckpointID: checkpointID,
				},
			)
		},
		func(stop *bool) error {
			return t.storage.BaseDiskCreated(ctx, storage.BaseDisk{
				ID:      t.request.BaseDisk.DiskId,
				ImageID: t.request.SrcImageId,
				ZoneID:  t.request.BaseDisk.ZoneId,
			})
		}},
		func(step uint32) error {
			t.state.Step = step
			return execCtx.SaveState(ctx)
		})
}

// Zero BaseDiskSize means the default size.
func (t *createBaseDiskTask) baseDiskSize() uint64 {
	if t.request.BaseDiskSize == 0 {
		return storage.DefaultBaseDiskSize
	}

	return t.request.BaseDiskSize
}

func (t *createBaseDiskTask) baseDiskBlockCount() (uint64, error) {
	baseDiskSize := t.baseDiskSize()

	if baseDiskSize%baseDiskBlockSize != 0 {
		return 0, common.NewInvalidArgumentError(
			"baseDiskSize should be divisible by baseDiskBlockSize, baseDiskSize %v, baseDiskBlockSize %v",
			baseDiskSize,
			baseDiskBlockSize,
		)
	}

	return baseDiskSize / baseDiskBlockSize, nil
}

func (t *createBaseDiskTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return t.storage.BaseDiskCreationFailed(ctx, storage.BaseDisk{
		ID:      t.request.BaseDisk.DiskId,
		ImageID: t.request.SrcImageId,
		ZoneID:  t.request.BaseDisk.ZoneId,
	})
}

func (t *createBaseDiskTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *createBaseDiskTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
