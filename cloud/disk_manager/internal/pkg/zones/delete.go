package zones

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Tasks delete resources of a zone with the functions below instead of
// calling the client themselves. What a function does depends on the zone:
//   - available: the same client call;
//   - disabled: nothing, the resource is gone together with the zone.
//
// In the last case the function succeeds without calls to the zone, so the
// task goes on with its metadata.

func DeleteDisk(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
) error {

	client, err := getClient(ctx, factory, zoneID, "delete disk "+diskID)
	if client == nil {
		return err
	}

	return client.Delete(ctx, diskID)
}

func DeleteDiskSync(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
) error {

	client, err := getClient(ctx, factory, zoneID, "delete disk "+diskID)
	if client == nil {
		return err
	}

	return client.DeleteSync(ctx, diskID)
}

// Rebases an overlay disk onto another base disk. In a disabled zone the
// overlay disk is gone together with the zone, so there is nothing to rebase.
func RebaseOverlayDisk(
	ctx context.Context,
	factory nbs.Factory,
	saveState func() error,
	zoneID string,
	diskID string,
	baseDiskID string,
	targetBaseDiskID string,
) error {

	client, err := getClient(ctx, factory, zoneID, "rebase disk "+diskID)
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

	client, err := getClient(ctx, factory, zoneID, "delete disk "+diskID)
	if client == nil {
		return err
	}

	return client.DeleteWithFillGeneration(ctx, diskID, fillGeneration)
}

func DeleteCheckpoint(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	diskID string,
	checkpointID string,
) error {

	client, err := getClient(
		ctx,
		factory,
		zoneID,
		"delete checkpoint "+checkpointID+" of disk "+diskID,
	)
	if client == nil {
		return err
	}

	return client.DeleteCheckpoint(ctx, diskID, checkpointID)
}

func DeletePlacementGroup(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	groupID string,
) error {

	client, err := getClient(
		ctx,
		factory,
		zoneID,
		"delete placement group "+groupID,
	)
	if client == nil {
		return err
	}

	return client.DeletePlacementGroup(ctx, groupID)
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

	var client nbs.Client
	var err error
	if len(disksToAdd) != 0 {
		client, err = factory.GetClient(ctx, zoneID)
	} else {
		client, err = getClient(
			ctx,
			factory,
			zoneID,
			"remove disks from placement group "+groupID,
		)
	}
	if client == nil {
		return err
	}

	return client.AlterPlacementGroupMembership(
		ctx,
		saveState,
		groupID,
		placementPartitionIndex,
		disksToAdd,
		disksToRemove,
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

	client, err := getClient(ctx, factory, zoneID, "unfreeze disk "+diskID)
	if client == nil {
		return err
	}

	return client.Unfreeze(ctx, saveState, diskID)
}

func DeleteFilesystem(
	ctx context.Context,
	factory nfs.Factory,
	zoneID string,
	filesystemID string,
) error {

	client, err := factory.NewClient(ctx, zoneID)
	if err != nil {
		return skipZoneError(ctx, "delete filesystem "+filesystemID, err)
	}
	defer client.Close()

	return client.Delete(ctx, filesystemID, false /* force */)
}

////////////////////////////////////////////////////////////////////////////////

// Returns the client of an available zone. Returns no client and no error
// for a zone that is not available: there is nothing to work with.
func getClient(
	ctx context.Context,
	factory nbs.Factory,
	zoneID string,
	action string,
) (nbs.Client, error) {

	client, err := factory.GetClient(ctx, zoneID)
	if err != nil {
		return nil, skipZoneError(ctx, action, err)
	}

	return client, nil
}

// Returns nil for an error caused by the state of the zone and err as is
// otherwise.
func skipZoneError(ctx context.Context, action string, err error) error {
	if !IsZoneError(err) {
		return err
	}

	logging.Warn(ctx, "Not going to %v: %v", action, err)
	return nil
}
