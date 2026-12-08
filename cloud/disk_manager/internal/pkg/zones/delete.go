package zones

import (
	"context"
	"strings"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Tasks delete resources of a zone with the functions below instead of
// calling the client themselves. What a function does depends on the zone:
//   - available: the same client call;
//   - temporarily unavailable: the deletion is put into the deletion queue
//     and is made by its collector after the zone comes back;
//   - disabled: nothing, the resource is gone together with the zone.
//
// In the last two cases the function succeeds without calls to the zone, so
// the task goes on with its metadata.

func DeleteDisk(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		DeletionEntry{Kind: DeletionKindDisk, ID: diskID},
		func(client nbs.Client) error {
			return client.Delete(ctx, diskID)
		},
	)
}

// Returns only after the disk is really deleted. In a temporarily unavailable
// zone that is not possible, so the deletion is not queued: the function
// interrupts the task, which runs again until the zone comes back.
func DeleteDiskSync(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
) error {

	client, err := getClientOrWait(ctx, factory, zoneID, "delete disk "+diskID)
	if client == nil {
		return err
	}

	return client.DeleteSync(ctx, diskID)
}

// Rebases an overlay disk onto another base disk. In a disabled zone the
// overlay disk is gone together with the zone, so there is nothing to rebase.
// In a temporarily unavailable zone the disk will come back, so the function
// interrupts the task, which runs again until the zone comes back.
func RebaseOverlayDisk(
	ctx context.Context,
	factory nbs.Factory,
	saveState func() error,
	zoneID string,
	diskID string,
	baseDiskID string,
	targetBaseDiskID string,
) error {

	client, err := getClientOrWait(ctx, factory, zoneID, "rebase disk "+diskID)
	if client == nil {
		return err
	}

	return client.Rebase(ctx, saveState, diskID, baseDiskID, targetBaseDiskID)
}

func DeleteDiskWithFillGeneration(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
	fillGeneration uint64,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		DeletionEntry{
			Kind:    DeletionKindDisk,
			ID:      diskID,
			Payload: DeletionPayload{FillGeneration: fillGeneration},
		},
		func(client nbs.Client) error {
			return client.DeleteWithFillGeneration(ctx, diskID, fillGeneration)
		},
	)
}

func DeleteCheckpoint(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
	checkpointID string,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		DeletionEntry{
			Kind: DeletionKindCheckpoint,
			ID:   diskID + "/" + checkpointID,
			Payload: DeletionPayload{
				ResourceID:   diskID,
				CheckpointID: checkpointID,
			},
		},
		func(client nbs.Client) error {
			return client.DeleteCheckpoint(ctx, diskID, checkpointID)
		},
	)
}

func DeletePlacementGroup(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	groupID string,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		DeletionEntry{Kind: DeletionKindPlacementGroup, ID: groupID},
		func(client nbs.Client) error {
			return client.DeletePlacementGroup(ctx, groupID)
		},
	)
}

// Removal of disks from a group is a deletion. Addition is not: it needs the
// zone and fails without it.
func AlterPlacementGroupMembership(
	ctx context.Context,
	factory nbs.Factory,
	saveState func() error,
	zoneID string,
	groupID string,
	placementPartitionIndex uint32,
	disksToAdd []string,
	disksToRemove []string,
) error {

	alter := func(client nbs.Client) error {
		return client.AlterPlacementGroupMembership(
			ctx,
			saveState,
			groupID,
			placementPartitionIndex,
			disksToAdd,
			disksToRemove,
		)
	}

	if len(disksToAdd) != 0 {
		client, err := factory.GetClient(ctx, zoneID)
		if err != nil {
			return err
		}

		return alter(client)
	}

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		DeletionEntry{
			Kind: DeletionKindPlacementGroupMembership,
			ID:   groupID + "/" + strings.Join(disksToRemove, ","),
			Payload: DeletionPayload{
				ResourceID:              groupID,
				PlacementPartitionIndex: placementPartitionIndex,
				DisksToRemove:           disksToRemove,
			},
		},
		alter,
	)
}

// Not a deletion, but it is handled the same way: a cancelled task releases
// the freeze it has taken.
func UnfreezeDisk(
	ctx context.Context,
	factory nbs.Factory,
	saveState func() error,
	zoneID string,
	diskID string,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		DeletionEntry{Kind: DeletionKindDiskUnfreeze, ID: diskID},
		func(client nbs.Client) error {
			return client.Unfreeze(ctx, saveState, diskID)
		},
	)
}

func DeleteFilesystem(
	ctx context.Context,
	factory nfs.Factory,
	zoneID string,
	filesystemID string,
) error {

	client, err := factory.NewClient(ctx, zoneID)
	if err != nil {
		return deleteWithoutZone(
			ctx,
			factory,
			zoneID,
			DeletionEntry{Kind: DeletionKindFilesystem, ID: filesystemID},
			err,
		)
	}
	defer client.Close()

	return client.Delete(ctx, filesystemID, false /* force */)
}

////////////////////////////////////////////////////////////////////////////////

// Returns the client of an available zone. Returns no client and no error
// for a disabled zone: there is nothing to work with. For a temporarily
// unavailable zone returns the error that interrupts the task, so it runs
// again until the zone comes back.
func getClientOrWait(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	action string,
) (nbs.Client, error) {

	client, err := factory.GetClient(ctx, zoneID)
	if err == nil {
		return client, nil
	}

	state, ok := ZoneErrorState(err)
	if !ok {
		return nil, err
	}

	if state == Unavailable {
		logging.Warn(ctx, "Waiting to %v: %v", action, err)
		return nil, errors.NewInterruptExecutionError()
	}

	logging.Warn(ctx, "Not going to %v: %v", action, err)
	return nil, nil
}

func deleteWithNBS(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	entry DeletionEntry,
	call func(client nbs.Client) error,
) error {

	client, err := factory.GetClient(ctx, zoneID)
	if err != nil {
		return deleteWithoutZone(ctx, factory, zoneID, entry, err)
	}

	return call(client)
}

// Implemented by the client factories of this package.
type deletionQueueHolder interface {
	deletionQueue() DeletionQueue
}

// Handles a deletion whose client factory failed with err. Returns err as is,
// if it is not caused by the state of the zone.
func deleteWithoutZone(
	ctx context.Context,
	factory interface{},
	zoneID string,
	entry DeletionEntry,
	err error,
) error {

	state, ok := ZoneErrorState(err)
	if !ok {
		return err
	}

	if state != Unavailable {
		logging.Warn(
			ctx,
			"Skipping deletion of %v %v: %v",
			entry.Kind,
			entry.ID,
			err,
		)
		return nil
	}

	// Zone errors come only from the factories of this package, and they
	// hold the queue.
	var queue DeletionQueue
	if holder, ok := factory.(deletionQueueHolder); ok {
		queue = holder.deletionQueue()
	}
	if queue == nil {
		return errors.NewNonRetriableErrorf(
			"can't defer deletion of %v %v: no deletion queue: %w",
			entry.Kind,
			entry.ID,
			err,
		)
	}

	entry.ZoneID = zoneID
	putErr := queue.Put(ctx, entry)
	if putErr != nil {
		// The deletion never succeeds without being saved.
		return errors.NewRetriableError(putErr)
	}

	logging.Warn(ctx, "Deferred deletion of %v %v: %v", entry.Kind, entry.ID, err)
	return nil
}
