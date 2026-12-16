package nfs

import (
	"context"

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
