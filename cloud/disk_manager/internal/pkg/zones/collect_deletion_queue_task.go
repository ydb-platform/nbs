package zones

import (
	"context"
	"fmt"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	pools_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Makes the queued calls of zones that came back and drops the queued calls
// of disabled zones. Entries of temporarily unavailable zones stay.
type collectDeletionQueueTask struct {
	policy          *Policy
	queue           DeletionQueue
	nbsFactory      nbs.Factory
	nfsFactory      nfs.Factory
	resourceStorage resources.Storage
	scheduler       tasks.Scheduler
	limit           uint64
}

func (t *collectDeletionQueueTask) Save() ([]byte, error) {
	return nil, nil
}

func (t *collectDeletionQueueTask) Load(_, _ []byte) error {
	return nil
}

func (t *collectDeletionQueueTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	entries, err := t.queue.List(ctx, t.policy.unavailableZones(), t.limit)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		switch t.policy.State(entry.ZoneID) {
		case Unavailable:
			continue
		case Disabled:
			logging.Info(
				ctx,
				"Dropping deferred %v of %v: zone %v is disabled",
				entry.Kind,
				entry.ID,
				entry.ZoneID,
			)
		case Available:
			err := t.execute(ctx, entry)
			if err != nil {
				// The entry stays and is retried by the next run.
				logging.Warn(
					ctx,
					"Failed deferred %v of %v in zone %v: %v",
					entry.Kind,
					entry.ID,
					entry.ZoneID,
					err,
				)
				continue
			}
		}

		err := t.queue.Remove(ctx, entry)
		if err != nil {
			return err
		}
	}

	return nil
}

func (t *collectDeletionQueueTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *collectDeletionQueueTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *collectDeletionQueueTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

////////////////////////////////////////////////////////////////////////////////

func (t *collectDeletionQueueTask) execute(
	ctx context.Context,
	entry DeletionEntry,
) error {

	switch entry.Kind {
	case DeletionKindDisk,
		DeletionKindCheckpoint,
		DeletionKindCheckpointData,
		DeletionKindPlacementGroup,
		DeletionKindPlacementGroupMembership,
		DeletionKindDiskUnfreeze:

		return t.executeNBS(ctx, entry)

	case DeletionKindFilesystem,
		DeletionKindFilesystemCheckpoint,
		DeletionKindFilesystemUnfreeze:

		return t.executeNFS(ctx, entry)

	case DeletionKindRetireBaseDisks:
		request := &pools_protos.RetireBaseDisksRequest{}
		err := proto.Unmarshal(entry.Payload.Request, request)
		if err != nil {
			return err
		}

		_, err = t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(
				ctx,
				fmt.Sprintf(
					"deferred_retire_base_disks_%v_%v_%v",
					entry.ZoneID,
					entry.ID,
					entry.CreatedAt.UnixNano(),
				),
			),
			"pools.RetireBaseDisks",
			"",
			request,
		)
		return err

	default:
		return errors.NewNonRetriableErrorf(
			"unknown deferred call kind %q",
			entry.Kind,
		)
	}
}

func (t *collectDeletionQueueTask) executeNBS(
	ctx context.Context,
	entry DeletionEntry,
) error {

	live, err := t.isLiveResource(ctx, entry)
	if err != nil || live {
		return err
	}

	client, err := t.nbsFactory.GetClient(ctx, entry.ZoneID)
	if err != nil {
		return err
	}

	payload := entry.Payload
	noSaveState := func() error { return nil }

	switch entry.Kind {
	case DeletionKindDisk:
		if payload.FillGeneration != 0 {
			err = client.DeleteWithFillGeneration(
				ctx,
				entry.ID,
				payload.FillGeneration,
			)
		} else {
			err = client.Delete(ctx, entry.ID)
		}
	case DeletionKindCheckpoint:
		err = client.DeleteCheckpoint(ctx, payload.ResourceID, payload.CheckpointID)
	case DeletionKindCheckpointData:
		err = client.DeleteCheckpointData(ctx, payload.ResourceID, payload.CheckpointID)
	case DeletionKindPlacementGroup:
		err = client.DeletePlacementGroup(ctx, entry.ID)
	case DeletionKindPlacementGroupMembership:
		err = client.AlterPlacementGroupMembership(
			ctx,
			noSaveState,
			payload.ResourceID,
			payload.PlacementPartitionIndex,
			nil, // disksToAdd
			payload.DisksToRemove,
		)
	case DeletionKindDiskUnfreeze:
		err = client.Unfreeze(ctx, noSaveState, entry.ID)
	}

	if nbs.IsNotFoundError(err) {
		return nil
	}

	return err
}

func (t *collectDeletionQueueTask) executeNFS(
	ctx context.Context,
	entry DeletionEntry,
) error {

	live, err := t.isLiveResource(ctx, entry)
	if err != nil || live {
		return err
	}

	if t.nfsFactory == nil {
		return errors.NewNonRetriableErrorf("nfs is not configured")
	}

	client, err := t.nfsFactory.NewClient(ctx, entry.ZoneID)
	if err != nil {
		return err
	}
	defer client.Close()

	switch entry.Kind {
	case DeletionKindFilesystem:
		return client.Delete(ctx, entry.ID, false /* force */)
	case DeletionKindFilesystemCheckpoint:
		return client.DestroyCheckpoint(
			ctx,
			entry.Payload.ResourceID,
			entry.Payload.CheckpointID,
		)
	case DeletionKindFilesystemUnfreeze:
		return client.UnfreezeTablet(ctx, entry.ID)
	}

	return nil
}

// A resource that was created again with the same ID after its deletion was
// queued must not be deleted.
func (t *collectDeletionQueueTask) isLiveResource(
	ctx context.Context,
	entry DeletionEntry,
) (bool, error) {

	deleteTaskID := ""
	found := false

	switch entry.Kind {
	case DeletionKindDisk:
		meta, err := t.resourceStorage.GetDiskMeta(ctx, entry.ID)
		if err != nil {
			return false, err
		}
		if meta != nil {
			found, deleteTaskID = true, meta.DeleteTaskID
		}
	case DeletionKindPlacementGroup:
		meta, err := t.resourceStorage.GetPlacementGroupMeta(ctx, entry.ID)
		if err != nil {
			return false, err
		}
		if meta != nil {
			found, deleteTaskID = true, meta.DeleteTaskID
		}
	case DeletionKindFilesystem:
		meta, err := t.resourceStorage.GetFilesystemMeta(ctx, entry.ID)
		if err != nil {
			return false, err
		}
		if meta != nil {
			found, deleteTaskID = true, meta.DeleteTaskID
		}
	default:
		return false, nil
	}

	live := found && len(deleteTaskID) == 0
	if live {
		logging.Warn(
			ctx,
			"Dropping deferred %v of %v in zone %v: the resource exists again",
			entry.Kind,
			entry.ID,
			entry.ZoneID,
		)
	}

	return live, nil
}
