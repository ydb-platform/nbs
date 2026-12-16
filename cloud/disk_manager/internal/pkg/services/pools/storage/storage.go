package storage

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type BaseDisk struct {
	// Required params, needed to locate base disk in DB.
	ID      string
	ImageID string
	ZoneID  string

	// Optional params.
	SrcDisk             *types.Disk
	SrcDiskCheckpointID string
	CheckpointID        string
	CreateTaskID        string
	Size                uint64
	Units               uint64
	FreeSlots           uint64
	Ready               bool
}

type Slot struct {
	OverlayDisk     *types.Disk
	OverlayDiskKind types.DiskKind
	OverlayDiskSize uint64
	// When set, the slot is charged by bandwidth rather than by
	// OverlayDiskSize/OverlayDiskKind, without any oversubscription (see
	// computeAllottedUnits).
	ExpectedReadBandwidthMiBs uint64
}

type RebaseInfo struct {
	OverlayDisk      *types.Disk
	BaseDiskID       string
	TargetZoneID     string
	TargetBaseDiskID string
	SlotGeneration   uint64
}

type PoolInfo struct {
	ImageID       string
	ZoneID        string
	FreeUnits     uint64
	AcquiredUnits uint64
	Capacity      uint32
	ImageSize     uint64
	CreatedAt     time.Time
}

////////////////////////////////////////////////////////////////////////////////

// Used in tests and SRE tools.
type PoolConsistencyCorrection struct {
	ImageID               string `json:"image_id"`
	ZoneID                string `json:"zone_id"`
	SizeDiff              int64  `json:"size_diff"`
	FreeUnitsDiff         int64  `json:"free_units_diff"`
	AcquiredUnitsDiff     int64  `json:"acquired_units_diff"`
	BaseDisksInflightDiff int64  `json:"base_disks_inflight_diff"`
}

////////////////////////////////////////////////////////////////////////////////

type Storage interface {
	// Acquires slot for given |slot.OverlayDisk|.
	AcquireBaseDiskSlot(
		ctx context.Context,
		imageID string,
		slot Slot,
	) (BaseDisk, error)

	// Releases slot for given |overlayDisk|.
	// If all slots are released && base disk does not belong to any alive pool
	// => base disk will be deleted.
	ReleaseBaseDiskSlot(
		ctx context.Context,
		overlayDisk *types.Disk,
	) (baseDisk BaseDisk, err error)

	// Protects the source slot and selects an equivalent, ready checkpoint.
	// A pending pool returns an empty target ID. Commit and retry in that case.
	// Retrying with the same logical disk and destination reuses the slot.
	ReserveOverlayTransferTx(
		ctx context.Context,
		tx *persistence.Transaction,
		source *types.Disk,
		baseDiskID string,
		checkpointID string,
		targetCellID string,
	) (RebaseInfo, error)

	// Moves the slot on success or drops just the reservation on rollback.
	FinishOverlayTransferTx(
		ctx context.Context,
		tx *persistence.Transaction,
		info RebaseInfo,
		commit bool,
	) error

	// Returns RebaseInfo for base disk slot rebasing during relocation.
	// Overlay disk relocation contains two steps: RelocateOverlayDiskTx and
	// OverlayDiskRebased.
	// RelocateOverlayDiskTx starts relocation of base disk slot and drops old one
	// if it exists.
	RelocateOverlayDiskTx(
		ctx context.Context,
		tx *persistence.Transaction,
		overlayDisk *types.Disk,
		targetZoneID string,
	) (RebaseInfo, error)

	OverlayDiskRebasing(ctx context.Context, info RebaseInfo) error

	OverlayDiskRebasedTx(
		ctx context.Context,
		tx *persistence.Transaction,
		info RebaseInfo,
	) error

	OverlayDiskRebased(ctx context.Context, info RebaseInfo) error

	BaseDiskCreated(ctx context.Context, baseDisk BaseDisk) error

	BaseDiskCreationFailed(ctx context.Context, baseDisk BaseDisk) error

	// Returns base disks to schedule creation for.
	TakeBaseDisksToSchedule(ctx context.Context) ([]BaseDisk, error)

	BaseDisksScheduled(ctx context.Context, baseDisks []BaseDisk) error

	IsPoolConfigured(
		ctx context.Context,
		imageID string,
		zoneID string,
	) (bool, error)

	ConfigurePool(
		ctx context.Context,
		imageID string,
		zoneID string,
		capacity uint32,
		imageSize uint64,
	) error

	// Deletes pools of all kinds (ssd, hdd, ...) matching given |imageID|, |zoneID|.
	DeletePool(ctx context.Context, imageID string, zoneID string) error

	ImageDeleting(ctx context.Context, imageID string) error

	GetBaseDisksToDelete(ctx context.Context, limit uint64) ([]BaseDisk, error)

	BaseDisksDeleted(ctx context.Context, baseDisks []BaseDisk) error

	ClearDeletedBaseDisks(
		ctx context.Context,
		deletedBefore time.Time,
		limit int,
	) error

	ClearReleasedSlots(
		ctx context.Context,
		releasedBefore time.Time,
		limit int,
	) error

	// A nil srcDisk keeps image-based replacement semantics.
	RetireBaseDisk(
		ctx context.Context,
		baseDiskID string,
		srcDisk *types.Disk,
		useImageSize uint64,
	) ([]RebaseInfo, error)

	// Retire the disk identified by baseDiskID, using that same disk as source
	// for newly generated replacements. Resolve that disk's ID and zone
	// inside the retirement transaction.
	// Requires HoldBaseDisksWithInflightDependents on this storage instance.
	RetireBaseDiskUsingBaseDiskAsSource(
		ctx context.Context,
		baseDiskID string,
		useImageSize uint64,
	) ([]RebaseInfo, error)

	IsBaseDiskRetired(ctx context.Context, baseDiskID string) (bool, error)

	ListBaseDisks(
		ctx context.Context,
		imageID string,
		zoneID string,
	) ([]BaseDisk, error)

	// Locks pool deletion.
	LockPool(
		ctx context.Context,
		imageID string,
		zoneID string,
		lockID string,
	) (bool, error)

	UnlockPool(
		ctx context.Context,
		imageID string,
		zoneID string,
		lockID string,
	) error

	GetReadyPoolInfos(ctx context.Context) ([]PoolInfo, error)

	// Used in tests and SRE tools.
	CheckPoolsConsistency(
		ctx context.Context,
	) ([]PoolConsistencyCorrection, error)

	// Used in tests and SRE tools.
	CheckBaseDisksConsistency(ctx context.Context) error

	// Used in tests and SRE tools.
	CheckBaseDiskSlotReleased(ctx context.Context, overlayDiskID string) error

	// Used in tests and SRE tools.
	// Checks that slots of all overlay disks with ids prefixed by
	// |overlayDiskIDPrefix| are released. The prefix should not be empty.
	CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(
		ctx context.Context,
		overlayDiskIDPrefix string,
	) error

	// Used in tests and SRE tools.
	// Executes both CheckPoolsConsistency and CheckBaseDisksConsistency.
	CheckConsistency(ctx context.Context) error

	// Returns base disks with imageID and zoneID that belong to a pool,
	// have zero active units, have been idle longer than |idleDuration|.
	GetIdleBaseDisks(
		ctx context.Context,
		imageID string,
		zoneID string,
		idleDuration time.Duration,
		limit uint64,
	) ([]BaseDisk, error)

	InitializeIdleTimestamps(ctx context.Context) error
}
