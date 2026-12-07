package zones

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Tasks delete resources of a zone with the functions below instead of
// calling the client themselves. In an available zone a function makes the
// same client call. In a disabled zone the resource is gone together with the
// zone, so the function succeeds without calls and the task goes on with its
// metadata.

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
		"disk "+diskID,
		func(client nbs.Client) error {
			return client.Delete(ctx, diskID)
		},
	)
}

// Returns only after the disk is really deleted.
func DeleteDiskSync(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		"disk "+diskID,
		func(client nbs.Client) error {
			return client.DeleteSync(ctx, diskID)
		},
	)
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
		"disk "+diskID,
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
		"checkpoint "+checkpointID+" of disk "+diskID,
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
		"placement group "+groupID,
		func(client nbs.Client) error {
			return client.DeletePlacementGroup(ctx, groupID)
		},
	)
}

func RemoveDisksFromPlacementGroup(
	ctx context.Context,
	factory nbs.Factory,
	saveState func() error,
	zoneID string,
	groupID string,
	placementPartitionIndex uint32,
	diskIDs []string,
) error {

	return deleteWithNBS(
		ctx,
		factory,
		zoneID,
		"disks from placement group "+groupID,
		func(client nbs.Client) error {
			return client.AlterPlacementGroupMembership(
				ctx,
				saveState,
				groupID,
				placementPartitionIndex,
				nil, // disksToAdd
				diskIDs,
			)
		},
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
		"freeze of disk "+diskID,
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
		if isDeletedWithZone(ctx, err, "filesystem "+filesystemID) {
			return nil
		}

		return err
	}
	defer client.Close()

	return client.Delete(ctx, filesystemID, false /* force */)
}

////////////////////////////////////////////////////////////////////////////////

func deleteWithNBS(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	resource string,
	call func(client nbs.Client) error,
) error {

	client, err := factory.GetClient(ctx, zoneID)
	if err != nil {
		if isDeletedWithZone(ctx, err, resource) {
			return nil
		}

		return err
	}

	return call(client)
}

// Tells by the error of a client factory that the resource does not need to
// be deleted: its zone is disabled.
func isDeletedWithZone(
	ctx context.Context,
	err error,
	resource string,
) bool {

	state, ok := ZoneErrorState(err)
	if !ok || state != Disabled {
		return false
	}

	logging.Warn(ctx, "Skipping deletion of %v: %v", resource, err)
	return true
}
