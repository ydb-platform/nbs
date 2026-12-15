package nfs

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Deleter of an available zone: deletes with the client of the zone.
type zoneDeleter struct {
	client *client
}

func (d *zoneDeleter) Close() error {
	return d.client.Close()
}

func (d *zoneDeleter) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) (err error) {

	defer d.client.metrics.StatRequest("DestroyFileStore")(&err)

	err = d.client.nfs.DestroyFileStore(
		d.client.withFilestoreControlRequestsTimeout(ctx),
		filesystemID,
		force,
	)
	return wrapError(err)
}

////////////////////////////////////////////////////////////////////////////////

// Deleter of a disabled zone. The filesystems of such a zone are permanently
// lost together with it, so there is nothing to delete: Delete succeeds
// without calls to the zone, and the task goes on with its metadata.
type disabledZoneDeleter struct {
	zoneID string
}

func (d *disabledZoneDeleter) Close() error {
	return nil
}

func (d *disabledZoneDeleter) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) error {

	logging.Warn(
		ctx,
		"Not deleting filesystem %v: zone %v is disabled",
		filesystemID,
		d.zoneID,
	)
	return nil
}

////////////////////////////////////////////////////////////////////////////////

// Deleter of a temporarily unavailable zone. The filesystems of such a zone
// come back together with it, so a deletion is saved to the deletion queue
// and is made after that. Delete succeeds without calls to the zone, and the
// task goes on with its metadata. A deletion never succeeds without being
// saved.
type unavailableZoneDeleter struct {
	zoneID string
	queue  zones.DeletionQueue
}

func (d *unavailableZoneDeleter) Close() error {
	return nil
}

// Tasks never force a deletion, so force is not saved.
func (d *unavailableZoneDeleter) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) error {

	return zones.DeferDeletion(ctx, d.queue, zones.DeletionEntry{
		ZoneID: d.zoneID,
		Kind:   zones.DeletionKindFilesystem,
		ID:     filesystemID,
	})
}
