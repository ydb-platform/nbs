package zones

import (
	"context"
	"strings"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Gives a stub client for zones that are not available.
type nbsFactory struct {
	factory nbs.Factory
	policy  *Policy
	queue   DeletionQueue
}

// The queue is used only for temporarily unavailable zones.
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
		return &nbsClient{zoneID: zoneID, state: state, queue: f.queue}, nil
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

////////////////////////////////////////////////////////////////////////////////

// Client of a zone that is not available. Calls that release resources
// succeed: in a disabled zone the resources are gone together with it, in a
// temporarily unavailable zone the calls are queued. Every other call fails
// with a zone error.
//
// Every method is implemented explicitly, so a new method of nbs.Client
// does not compile until its group is chosen here.
type nbsClient struct {
	zoneID string
	state  State
	queue  DeletionQueue
}

func (c *nbsClient) release(
	ctx context.Context,
	method string,
	entry DeletionEntry,
) error {

	return release(ctx, c.queue, c.zoneID, c.state, "NBS "+method, entry)
}

func (c *nbsClient) fail() error {
	return NewZoneError(c.zoneID, c.state)
}

////////////////////////////////////////////////////////////////////////////////
// Releasing calls.

func (c *nbsClient) Delete(ctx context.Context, diskID string) error {
	return c.release(ctx, "Delete", DeletionEntry{
		Kind: DeletionKindDisk,
		ID:   diskID,
	})
}

func (c *nbsClient) DeleteSync(ctx context.Context, diskID string) error {
	return c.release(ctx, "DeleteSync", DeletionEntry{
		Kind: DeletionKindDisk,
		ID:   diskID,
	})
}

func (c *nbsClient) DeleteWithFillGeneration(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
) error {

	return c.release(ctx, "DeleteWithFillGeneration", DeletionEntry{
		Kind:    DeletionKindDisk,
		ID:      diskID,
		Payload: DeletionPayload{FillGeneration: fillGeneration},
	})
}

func (c *nbsClient) DeleteCheckpoint(
	ctx context.Context,
	diskID string,
	checkpointID string,
) error {

	return c.release(ctx, "DeleteCheckpoint", DeletionEntry{
		Kind: DeletionKindCheckpoint,
		ID:   diskID + "/" + checkpointID,
		Payload: DeletionPayload{
			ResourceID:   diskID,
			CheckpointID: checkpointID,
		},
	})
}

func (c *nbsClient) DeleteCheckpointData(
	ctx context.Context,
	diskID string,
	checkpointID string,
) error {

	return c.release(ctx, "DeleteCheckpointData", DeletionEntry{
		Kind: DeletionKindCheckpointData,
		ID:   diskID + "/" + checkpointID,
		Payload: DeletionPayload{
			ResourceID:   diskID,
			CheckpointID: checkpointID,
		},
	})
}

func (c *nbsClient) DeletePlacementGroup(
	ctx context.Context,
	groupID string,
) error {

	return c.release(ctx, "DeletePlacementGroup", DeletionEntry{
		Kind: DeletionKindPlacementGroup,
		ID:   groupID,
	})
}

// Only removal of disks from a group releases resources.
func (c *nbsClient) AlterPlacementGroupMembership(
	ctx context.Context,
	saveState func() error,
	groupID string,
	placementPartitionIndex uint32,
	disksToAdd []string,
	disksToRemove []string,
) error {

	if len(disksToAdd) != 0 {
		return c.fail()
	}

	return c.release(ctx, "AlterPlacementGroupMembership", DeletionEntry{
		Kind: DeletionKindPlacementGroupMembership,
		ID:   groupID + "/" + strings.Join(disksToRemove, ","),
		Payload: DeletionPayload{
			ResourceID:              groupID,
			PlacementPartitionIndex: placementPartitionIndex,
			DisksToRemove:           disksToRemove,
		},
	})
}

func (c *nbsClient) Unfreeze(
	ctx context.Context,
	saveState func() error,
	diskID string,
) error {

	return c.release(ctx, "Unfreeze", DeletionEntry{
		Kind: DeletionKindDiskUnfreeze,
		ID:   diskID,
	})
}

////////////////////////////////////////////////////////////////////////////////
// Service calls.

func (c *nbsClient) ZoneID() string {
	return c.zoneID
}

// Cluster capacity collection walks over all configured cells and must not
// fail because of one of them.
func (c *nbsClient) GetClusterCapacity(
	ctx context.Context,
) ([]nbs.ClusterCapacityInfo, error) {

	return nil, nil
}

////////////////////////////////////////////////////////////////////////////////
// Failing calls.

func (c *nbsClient) Ping(ctx context.Context) error {
	return c.fail()
}

func (c *nbsClient) Create(ctx context.Context, params nbs.CreateDiskParams) error {
	return c.fail()
}

func (c *nbsClient) CreateProxyOverlayDisk(
	ctx context.Context,
	diskID string,
	baseDiskID string,
	baseDiskCheckpointID string,
) (bool, error) {

	return false, c.fail()
}

func (c *nbsClient) CreateCheckpoint(
	ctx context.Context,
	params nbs.CheckpointParams,
) error {

	return c.fail()
}

func (c *nbsClient) GetCheckpointStatus(
	ctx context.Context,
	diskID string,
	checkpointID string,
) (nbs.CheckpointStatus, error) {

	return 0, c.fail()
}

func (c *nbsClient) EnsureCheckpointReady(
	ctx context.Context,
	diskID string,
	checkpointID string,
) error {

	return c.fail()
}

func (c *nbsClient) Resize(
	ctx context.Context,
	saveState func() error,
	diskID string,
	size uint64,
) error {

	return c.fail()
}

func (c *nbsClient) Alter(
	ctx context.Context,
	saveState func() error,
	diskID string,
	cloudID string,
	folderID string,
) error {

	return c.fail()
}

func (c *nbsClient) Rebase(
	ctx context.Context,
	saveState func() error,
	diskID string,
	baseDiskID string,
	targetBaseDiskID string,
) error {

	return c.fail()
}

func (c *nbsClient) Assign(ctx context.Context, params nbs.AssignDiskParams) error {
	return c.fail()
}

func (c *nbsClient) Unassign(ctx context.Context, diskID string) error {
	return c.fail()
}

func (c *nbsClient) DescribeModel(
	ctx context.Context,
	blocksCount uint64,
	blockSize uint32,
	kind types.DiskKind,
	tabletVersion uint32,
) (nbs.DiskModel, error) {

	return nbs.DiskModel{}, c.fail()
}

func (c *nbsClient) Describe(
	ctx context.Context,
	diskID string,
) (nbs.DiskParams, error) {

	return nbs.DiskParams{}, c.fail()
}

func (c *nbsClient) ListDiskStates(ctx context.Context) ([]nbs.DiskState, error) {
	return nil, c.fail()
}

func (c *nbsClient) CreatePlacementGroup(
	ctx context.Context,
	groupID string,
	placementStrategy types.PlacementStrategy,
	placementPartitionCount uint32,
) error {

	return c.fail()
}

func (c *nbsClient) ListPlacementGroups(ctx context.Context) ([]string, error) {
	return nil, c.fail()
}

func (c *nbsClient) DescribePlacementGroup(
	ctx context.Context,
	groupID string,
) (nbs.PlacementGroup, error) {

	return nbs.PlacementGroup{}, c.fail()
}

func (c *nbsClient) MountRO(
	ctx context.Context,
	diskID string,
	encryption *types.EncryptionDesc,
) (nbs.Session, error) {

	return nil, c.fail()
}

func (c *nbsClient) MountLocalRO(
	ctx context.Context,
	diskID string,
	encryption *types.EncryptionDesc,
) (nbs.Session, error) {

	return nil, c.fail()
}

func (c *nbsClient) MountRW(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
	fillSeqNumber uint64,
	encryption *types.EncryptionDesc,
) (nbs.Session, error) {

	return nil, c.fail()
}

func (c *nbsClient) GetChangedBlocks(
	ctx context.Context,
	diskID string,
	startIndex uint64,
	blockCount uint32,
	baseCheckpointID string,
	checkpointID string,
	ignoreBaseDisk bool,
) ([]byte, error) {

	return nil, c.fail()
}

func (c *nbsClient) GetCheckpointSize(
	ctx context.Context,
	saveState func(blockIndex uint64, checkpointSize uint64) error,
	diskID string,
	checkpointID string,
	milestoneBlockIndex uint64,
	milestoneCheckpointSize uint64,
) error {

	return c.fail()
}

func (c *nbsClient) GetChangedBytes(
	ctx context.Context,
	diskID string,
	baseCheckpointID string,
	checkpointID string,
	ignoreBaseDisk bool,
	maxSizeBytes uint64,
) (uint64, error) {

	return 0, c.fail()
}

func (c *nbsClient) Stat(ctx context.Context, diskID string) (nbs.DiskStats, error) {
	return nbs.DiskStats{}, c.fail()
}

func (c *nbsClient) ModifyTags(
	ctx context.Context,
	saveState func() error,
	diskID string,
	tagsToAdd []string,
	tagsToRemove []string,
) error {

	return c.fail()
}

func (c *nbsClient) Freeze(
	ctx context.Context,
	saveState func() error,
	diskID string,
) error {

	return c.fail()
}

func (c *nbsClient) ScanDisk(
	ctx context.Context,
	diskID string,
	batchSize uint32,
) error {

	return c.fail()
}

func (c *nbsClient) GetScanDiskStatus(
	ctx context.Context,
	diskID string,
) (nbs.ScanDiskStatus, error) {

	return nbs.ScanDiskStatus{}, c.fail()
}

func (c *nbsClient) FinishFillDisk(
	ctx context.Context,
	saveState func() error,
	diskID string,
	fillGeneration uint64,
) error {

	return c.fail()
}

func (c *nbsClient) QueryAvailableStorage(
	ctx context.Context,
	agentIDs []string,
) ([]nbs.AvailableStorageInfo, error) {

	return nil, c.fail()
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that nbsClient implements nbs.Client.
func assertNBSClientIsClient(arg *nbsClient) nbs.Client {
	return arg
}
