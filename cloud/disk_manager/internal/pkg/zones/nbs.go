package zones

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Does not give clients for zones that are not available: any attempt to
// work with such a zone fails right away with a zone error.
type nbsFactory struct {
	factory nbs.Factory
	policy  *Policy
	queue   DeletionQueue
}

// Deletions in temporarily unavailable zones are put into the queue.
func NewNBSFactory(
	factory nbs.Factory,
	policy *Policy,
	queue DeletionQueue,
) nbs.Factory {

	return &nbsFactory{
		factory: factory,
		policy:  policy,
		queue:   queue,
	}
}

func (f *nbsFactory) deletionQueue() DeletionQueue {
	return f.queue
}

func (f *nbsFactory) GetZones() []string {
	var zoneIDs []string
	for _, zoneID := range f.factory.GetZones() {
		if f.policy.IsAvailable(zoneID) {
			zoneIDs = append(zoneIDs, zoneID)
		}
	}

	return zoneIDs
}

func (f *nbsFactory) HasClient(zoneID string) bool {
	return f.policy.IsAvailable(zoneID) && f.factory.HasClient(zoneID)
}

func (f *nbsFactory) GetClient(
	ctx context.Context,
	zoneID string,
) (nbs.Client, error) {

	state := f.policy.State(zoneID)
	if state != Available {
		return nil, NewZoneError(zoneID, state)
	}

	return f.factory.GetClient(ctx, zoneID)
}

func (f *nbsFactory) GetClientFromDefaultZone(
	ctx context.Context,
) (nbs.Client, error) {

	zoneIDs := f.GetZones()
	if len(zoneIDs) == 0 {
		return nil, errors.NewNonRetriableErrorf("no available zones")
	}

	return f.factory.GetClient(ctx, zoneIDs[0])
}

func (f *nbsFactory) GetMultiZoneClient(
	srcZoneID string,
	dstZoneID string,
) (nbs.MultiZoneClient, error) {

	for _, zoneID := range []string{srcZoneID, dstZoneID} {
		state := f.policy.State(zoneID)
		if state != Available {
			return nil, NewZoneError(zoneID, state)
		}
	}

	return f.factory.GetMultiZoneClient(srcZoneID, dstZoneID)
}
