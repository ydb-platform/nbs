package collector

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Makes the queued deletions of zones that came back and drops the queued
// deletions of disabled zones. Entries of temporarily unavailable zones stay.
type collectDeletionQueueTask struct {
	zonePolicy      *zones.Policy
	queue           zones.DeletionQueue
	nbsFactory      nbs.Factory
	nfsFactory      nfs.Factory
	resourceStorage resources.Storage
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

	entries, err := t.queue.List(
		ctx,
		t.zonePolicy.UnavailableZones(),
		t.limit,
	)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		switch t.zonePolicy.State(entry.ZoneID) {
		case zones.Unavailable:
			continue
		case zones.Disabled:
			logging.Info(
				ctx,
				"Dropping deferred deletion of %v %v: zone %v is disabled",
				entry.Kind,
				entry.ID,
				entry.ZoneID,
			)
		case zones.Available:
			err := t.execute(ctx, entry)
			if err != nil {
				// The entry stays and is retried by the next run.
				logging.Warn(
					ctx,
					"Failed deferred deletion of %v %v in zone %v: %v",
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
	entry zones.DeletionEntry,
) error {

	live, err := t.isLiveResource(ctx, entry)
	if err != nil || live {
		return err
	}

	if entry.Kind == zones.DeletionKindFilesystem {
		if t.nfsFactory == nil {
			return errors.NewNonRetriableErrorf("nfs is not configured")
		}

		deleter, err := t.nfsFactory.NewDeleter(ctx, entry.ZoneID)
		if err != nil {
			return err
		}
		defer deleter.Close()

		return deleter.Delete(ctx, entry.ID, false /* force */)
	}

	// The zone is available, so its deleter is its client.
	deleter, err := t.nbsFactory.GetDeleter(ctx, entry.ZoneID)
	if err != nil {
		return err
	}

	payload := entry.Payload
	noSaveState := func() error { return nil }

	switch entry.Kind {
	case zones.DeletionKindDisk:
		if payload.FillGeneration != 0 {
			err = deleter.DeleteWithFillGeneration(
				ctx,
				entry.ID,
				payload.FillGeneration,
			)
		} else {
			err = deleter.Delete(ctx, entry.ID)
		}
	case zones.DeletionKindDiskWithoutCopyFallback:
		err = deleter.DeleteWithoutCopyFallback(ctx, entry.ID)
	case zones.DeletionKindCheckpoint:
		err = deleter.DeleteCheckpoint(
			ctx,
			payload.ResourceID,
			payload.CheckpointID,
		)
	case zones.DeletionKindPlacementGroup:
		err = deleter.DeletePlacementGroup(ctx, entry.ID)
	case zones.DeletionKindPlacementGroupMembership:
		err = deleter.RemoveDisksFromPlacementGroup(
			ctx,
			noSaveState,
			payload.ResourceID,
			payload.PlacementPartitionIndex,
			payload.DisksToRemove,
		)
	case zones.DeletionKindDiskUnfreeze:
		err = deleter.Unfreeze(ctx, noSaveState, entry.ID)
	default:
		return errors.NewNonRetriableErrorf(
			"unknown deferred deletion kind %q",
			entry.Kind,
		)
	}

	if nbs.IsNotFoundError(err) {
		return nil
	}

	return err
}

// A resource that was created again with the same ID after its deletion was
// queued must not be deleted.
func (t *collectDeletionQueueTask) isLiveResource(
	ctx context.Context,
	entry zones.DeletionEntry,
) (bool, error) {

	deleteTaskID := ""
	found := false

	switch entry.Kind {
	case zones.DeletionKindDisk, zones.DeletionKindDiskWithoutCopyFallback:
		meta, err := t.resourceStorage.GetDiskMeta(ctx, entry.ID)
		if err != nil {
			return false, err
		}
		if meta != nil {
			found, deleteTaskID = true, meta.DeleteTaskID
		}
	case zones.DeletionKindPlacementGroup:
		meta, err := t.resourceStorage.GetPlacementGroupMeta(ctx, entry.ID)
		if err != nil {
			return false, err
		}
		if meta != nil {
			found, deleteTaskID = true, meta.DeleteTaskID
		}
	case zones.DeletionKindFilesystem:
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
			"Dropping deferred deletion of %v %v in zone %v: the resource exists again",
			entry.Kind,
			entry.ID,
			entry.ZoneID,
		)
	}

	return live, nil
}
