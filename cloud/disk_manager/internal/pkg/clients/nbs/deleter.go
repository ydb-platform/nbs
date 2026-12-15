package nbs

import (
	"context"
	"fmt"
	"strings"

	private_protos "github.com/ydb-platform/nbs/cloud/blockstore/private/api/protos"
	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Deleter of an available zone: deletes with the client of the zone.
type zoneDeleter struct {
	client *client
}

func (d *zoneDeleter) Delete(
	ctx context.Context,
	diskID string,
) (err error) {

	defer d.client.metrics.StatRequest("Delete")(&err)

	return d.client.destroyVolume(
		ctx,
		diskID,
		false, // sync
		0,     // fillGeneration
		false, // exactDiskIDMatch
	)
}

func (d *zoneDeleter) DeleteSync(
	ctx context.Context,
	diskID string,
) (err error) {

	defer d.client.metrics.StatRequest("DeleteSync")(&err)

	return d.client.destroyVolume(
		ctx,
		diskID,
		true,  // sync
		0,     // fillGeneration
		false, // exactDiskIDMatch
	)
}

func (d *zoneDeleter) DeleteWithFillGeneration(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
) (err error) {

	defer d.client.metrics.StatRequest("DeleteWithFillGeneration")(&err)

	return d.client.destroyVolume(
		ctx,
		diskID,
		false, // sync
		fillGeneration,
		false, // exactDiskIDMatch
	)
}

func (d *zoneDeleter) DeleteWithoutCopyFallback(
	ctx context.Context,
	diskID string,
) (err error) {

	defer d.client.metrics.StatRequest("DeleteWithoutCopyFallback")(&err)

	return d.client.destroyVolume(
		ctx,
		diskID,
		false, // sync
		0,     // fillGeneration
		true,  // exactDiskIDMatch
	)
}

func (d *zoneDeleter) DeleteCheckpoint(
	ctx context.Context,
	diskID string,
	checkpointID string,
) (err error) {

	defer d.client.metrics.StatRequest("DeleteCheckpoint")(&err)

	err = d.client.deleteCheckpoint(ctx, diskID, checkpointID)
	if IsNotFoundError(err) {
		return nil
	}
	return err
}

func (d *zoneDeleter) DeletePlacementGroup(
	ctx context.Context,
	groupID string,
) (err error) {

	defer d.client.metrics.StatRequest("DeletePlacementGroup")(&err)
	return d.client.destroyPlacementGroup(ctx, groupID)
}

// NBS has no separate request for removal of disks from a placement group: it
// is the same alteration of membership without added disks.
func (d *zoneDeleter) RemoveDisksFromPlacementGroup(
	ctx context.Context,
	saveState func() error,
	groupID string,
	placementPartitionIndex uint32,
	disksToRemove []string,
) error {

	return d.client.AlterPlacementGroupMembership(
		ctx,
		saveState,
		groupID,
		placementPartitionIndex,
		nil, // disksToAdd
		disksToRemove,
	)
}

func (d *zoneDeleter) Unfreeze(
	ctx context.Context,
	saveState func() error,
	diskID string,
) (err error) {

	defer d.client.metrics.StatRequest("Unfreeze")(&err)

	return d.client.updateVolume(ctx, saveState, diskID, func(volume *protos.TVolume) error {
		response := &private_protos.TModifyTagsResponse{}
		return d.client.executeAction(
			ctx,
			"ModifyTags",
			&private_protos.TModifyTagsRequest{
				DiskId:        diskID,
				TagsToAdd:     []string{},
				TagsToRemove:  []string{"read-only"},
				ConfigVersion: volume.ConfigVersion,
			},
			response,
			false, // exactDiskIDMatch
		)
	})
}

////////////////////////////////////////////////////////////////////////////////

// Deleter of a disabled zone. The resources of such a zone are permanently
// lost together with it, so there is nothing to delete: methods succeed
// without calls to the zone, and the task goes on with its metadata.
type disabledZoneDeleter struct {
	zoneID string
}

func (d *disabledZoneDeleter) Delete(
	ctx context.Context,
	diskID string,
) error {

	d.logWarn(ctx, "Not deleting disk %v", diskID)
	return nil
}

func (d *disabledZoneDeleter) DeleteSync(
	ctx context.Context,
	diskID string,
) error {

	d.logWarn(ctx, "Not deleting disk %v", diskID)
	return nil
}

func (d *disabledZoneDeleter) DeleteWithFillGeneration(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
) error {

	d.logWarn(ctx, "Not deleting disk %v", diskID)
	return nil
}

func (d *disabledZoneDeleter) DeleteWithoutCopyFallback(
	ctx context.Context,
	diskID string,
) error {

	d.logWarn(ctx, "Not deleting disk %v", diskID)
	return nil
}

func (d *disabledZoneDeleter) DeleteCheckpoint(
	ctx context.Context,
	diskID string,
	checkpointID string,
) error {

	d.logWarn(ctx, "Not deleting checkpoint %v of disk %v", checkpointID, diskID)
	return nil
}

func (d *disabledZoneDeleter) DeletePlacementGroup(
	ctx context.Context,
	groupID string,
) error {

	d.logWarn(ctx, "Not deleting placement group %v", groupID)
	return nil
}

func (d *disabledZoneDeleter) RemoveDisksFromPlacementGroup(
	ctx context.Context,
	saveState func() error,
	groupID string,
	placementPartitionIndex uint32,
	disksToRemove []string,
) error {

	d.logWarn(ctx, "Not removing disks from placement group %v", groupID)
	return nil
}

func (d *disabledZoneDeleter) Unfreeze(
	ctx context.Context,
	saveState func() error,
	diskID string,
) error {

	d.logWarn(ctx, "Not unfreezing disk %v", diskID)
	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (d *disabledZoneDeleter) logWarn(
	ctx context.Context,
	format string,
	args ...interface{},
) {

	format += fmt.Sprintf(": zone %v is disabled", d.zoneID)
	logging.Warn(ctx, format, args...)
}

////////////////////////////////////////////////////////////////////////////////

// Deleter of a temporarily unavailable zone. The resources of such a zone
// come back together with it, so a deletion is saved to the deletion queue
// and is made after that. Methods succeed without calls to the zone, and the
// task goes on with its metadata. A deletion never succeeds without being
// saved.
type unavailableZoneDeleter struct {
	zoneID string
	queue  zones.DeletionQueue
}

func (d *unavailableZoneDeleter) Delete(
	ctx context.Context,
	diskID string,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindDisk,
		ID:     diskID,
	})
}

func (d *unavailableZoneDeleter) DeleteSync(
	ctx context.Context,
	diskID string,
) error {

	logging.Warn(
		ctx,
		"Waiting to delete disk %v: zone %v is unavailable",
		diskID,
		d.zoneID,
	)
	return errors.NewInterruptExecutionError()
}

func (d *unavailableZoneDeleter) DeleteWithFillGeneration(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID:  d.zoneID,
		Kind:    zones.DeletionKindDisk,
		ID:      diskID,
		Payload: zones.DeletionPayload{FillGeneration: fillGeneration},
	})
}

func (d *unavailableZoneDeleter) DeleteWithoutCopyFallback(
	ctx context.Context,
	diskID string,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindDiskWithoutCopyFallback,
		ID:     diskID,
	})
}

func (d *unavailableZoneDeleter) DeleteCheckpoint(
	ctx context.Context,
	diskID string,
	checkpointID string,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindCheckpoint,
		ID:     diskID + "/" + checkpointID,
		Payload: zones.DeletionPayload{
			ResourceID:   diskID,
			CheckpointID: checkpointID,
		},
	})
}

func (d *unavailableZoneDeleter) DeletePlacementGroup(
	ctx context.Context,
	groupID string,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindPlacementGroup,
		ID:     groupID,
	})
}

func (d *unavailableZoneDeleter) RemoveDisksFromPlacementGroup(
	ctx context.Context,
	saveState func() error,
	groupID string,
	placementPartitionIndex uint32,
	disksToRemove []string,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindPlacementGroupMembership,
		ID:     groupID + "/" + strings.Join(disksToRemove, ","),
		Payload: zones.DeletionPayload{
			ResourceID:              groupID,
			PlacementPartitionIndex: placementPartitionIndex,
			DisksToRemove:           disksToRemove,
		},
	})
}

func (d *unavailableZoneDeleter) Unfreeze(
	ctx context.Context,
	saveState func() error,
	diskID string,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindDiskUnfreeze,
		ID:     diskID,
	})
}
