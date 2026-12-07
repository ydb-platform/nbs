package zones

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Does not give clients for zones that are not available, see nbsFactory.
type nfsFactory struct {
	factory nfs.Factory
	policy  *Policy
	queue   DeletionQueue
}

// Deletions in temporarily unavailable zones are put into the queue.
func NewNFSFactory(
	factory nfs.Factory,
	policy *Policy,
	queue DeletionQueue,
) nfs.Factory {

	return &nfsFactory{
		factory: factory,
		policy:  policy,
		queue:   queue,
	}
}

func (f *nfsFactory) deletionQueue() DeletionQueue {
	return f.queue
}

func (f *nfsFactory) GetZones() []string {
	var zoneIDs []string
	for _, zoneID := range f.factory.GetZones() {
		if f.policy.IsAvailable(zoneID) {
			zoneIDs = append(zoneIDs, zoneID)
		}
	}

	return zoneIDs
}

func (f *nfsFactory) NewClient(
	ctx context.Context,
	zoneID string,
) (nfs.Client, error) {

	state := f.policy.State(zoneID)
	if state != Available {
		return nil, NewZoneError(zoneID, state)
	}

	return f.factory.NewClient(ctx, zoneID)
}

func (f *nfsFactory) NewClientFromDefaultZone(
	ctx context.Context,
) (nfs.Client, error) {

	zoneIDs := f.GetZones()
	if len(zoneIDs) == 0 {
		return nil, errors.NewNonRetriableErrorf("no available zones")
	}

	return f.factory.NewClient(ctx, zoneIDs[0])
}
