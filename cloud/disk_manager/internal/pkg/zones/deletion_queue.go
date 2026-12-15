package zones

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type DeletionKind string

const (
	DeletionKindDisk                     DeletionKind = "disk"
	DeletionKindDiskWithoutCopyFallback  DeletionKind = "disk_without_copy_fallback"
	DeletionKindCheckpoint               DeletionKind = "checkpoint"
	DeletionKindPlacementGroup           DeletionKind = "placement_group"
	DeletionKindPlacementGroupMembership DeletionKind = "placement_group_membership"
	DeletionKindDiskUnfreeze             DeletionKind = "disk_unfreeze"
	DeletionKindFilesystem               DeletionKind = "filesystem"
)

// Arguments of a deferred call that are not in the entry key.
type DeletionPayload struct {
	ResourceID              string   `json:"resource_id,omitempty"`
	CheckpointID            string   `json:"checkpoint_id,omitempty"`
	FillGeneration          uint64   `json:"fill_generation,omitempty"`
	PlacementPartitionIndex uint32   `json:"placement_partition_index,omitempty"`
	DisksToRemove           []string `json:"disks_to_remove,omitempty"`
}

// A deletion in a temporarily unavailable zone. It is made by the deletion
// queue collector after the zone comes back.
type DeletionEntry struct {
	ZoneID    string
	Kind      DeletionKind
	ID        string
	Payload   DeletionPayload
	CreatedAt time.Time
}

type DeletionQueue interface {
	// Overwrites an entry with the same zone, kind and ID.
	Put(ctx context.Context, entry DeletionEntry) error

	// Returns up to limit entries of zones not listed in excludedZones.
	List(
		ctx context.Context,
		excludedZones []string,
		limit uint64,
	) ([]DeletionEntry, error)

	Remove(ctx context.Context, entry DeletionEntry) error
}

////////////////////////////////////////////////////////////////////////////////

// Saves a deletion in a temporarily unavailable zone to the queue. The
// deletion never succeeds without being saved.
func DeferDeletion(
	ctx context.Context,
	queue DeletionQueue,
	entry DeletionEntry,
) error {

	if queue == nil {
		return errors.NewNonRetriableErrorf(
			"can't defer deletion of %v %v in zone %v: no deletion queue",
			entry.Kind,
			entry.ID,
			entry.ZoneID,
		)
	}

	err := queue.Put(ctx, entry)
	if err != nil {
		return errors.NewRetriableError(err)
	}

	logging.Warn(
		ctx,
		"Deferred deletion of %v %v: zone %v is unavailable",
		entry.Kind,
		entry.ID,
		entry.ZoneID,
	)
	return nil
}
