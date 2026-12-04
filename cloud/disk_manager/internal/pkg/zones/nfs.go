package zones

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Gives a stub client for zones that are not available.
type nfsFactory struct {
	factory nfs.Factory
	policy  *Policy
	queue   DeletionQueue
}

// The queue is used only for temporarily unavailable zones.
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
		return &nfsClient{zoneID: zoneID, state: state, queue: f.queue}, nil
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

////////////////////////////////////////////////////////////////////////////////

// Client of a zone that is not available, see nbsClient.
type nfsClient struct {
	zoneID string
	state  State
	queue  DeletionQueue
}

func (c *nfsClient) release(
	ctx context.Context,
	method string,
	entry DeletionEntry,
) error {

	return release(ctx, c.queue, c.zoneID, c.state, "NFS "+method, entry)
}

func (c *nfsClient) fail() error {
	return NewZoneError(c.zoneID, c.state)
}

////////////////////////////////////////////////////////////////////////////////
// Releasing calls.

func (c *nfsClient) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) error {

	return c.release(ctx, "Delete", DeletionEntry{
		Kind: DeletionKindFilesystem,
		ID:   filesystemID,
	})
}

func (c *nfsClient) DestroyCheckpoint(
	ctx context.Context,
	filesystemID string,
	checkpointID string,
) error {

	return c.release(ctx, "DestroyCheckpoint", DeletionEntry{
		Kind: DeletionKindFilesystemCheckpoint,
		ID:   filesystemID + "/" + checkpointID,
		Payload: DeletionPayload{
			ResourceID:   filesystemID,
			CheckpointID: checkpointID,
		},
	})
}

func (c *nfsClient) UnfreezeTablet(
	ctx context.Context,
	filesystemID string,
) error {

	return c.release(ctx, "UnfreezeTablet", DeletionEntry{
		Kind: DeletionKindFilesystemUnfreeze,
		ID:   filesystemID,
	})
}

////////////////////////////////////////////////////////////////////////////////
// Service calls.

func (c *nfsClient) Close() error {
	return nil
}

func (c *nfsClient) ZoneID() string {
	return c.zoneID
}

////////////////////////////////////////////////////////////////////////////////
// Failing calls.

func (c *nfsClient) Create(
	ctx context.Context,
	filesystemID string,
	params nfs.CreateFilesystemParams,
) error {

	return c.fail()
}

func (c *nfsClient) Resize(
	ctx context.Context,
	filesystemID string,
	size uint64,
) error {

	return c.fail()
}

func (c *nfsClient) EnableDirectoryCreationInShards(
	ctx context.Context,
	filesystemID string,
	shardCount uint32,
) error {

	return c.fail()
}

func (c *nfsClient) GetFileSystemTopology(
	ctx context.Context,
	filesystemID string,
) (nfs.FilesystemTopology, error) {

	return nfs.FilesystemTopology{}, c.fail()
}

func (c *nfsClient) GetStorageStats(
	ctx context.Context,
	filesystemID string,
) (nfs.StorageStats, error) {

	return nfs.StorageStats{}, c.fail()
}

func (c *nfsClient) DescribeModel(
	ctx context.Context,
	blocksCount uint64,
	blockSize uint32,
	kind types.FilesystemKind,
) (nfs.FilesystemModel, error) {

	return nfs.FilesystemModel{}, c.fail()
}

func (c *nfsClient) CreateSession(
	ctx context.Context,
	fileSystemID string,
	checkpointID string,
	readonly bool,
) (nfs.Session, error) {

	return nil, c.fail()
}

func (c *nfsClient) CreateSessionWithClientID(
	ctx context.Context,
	fileSystemID string,
	clientID string,
	checkpointID string,
	readonly bool,
) (nfs.Session, error) {

	return nil, c.fail()
}

func (c *nfsClient) FreezeTablet(ctx context.Context, filesystemID string) error {
	return c.fail()
}

func (c *nfsClient) UnsafeCreateNode(
	ctx context.Context,
	filesystemID string,
	node nfs.Node,
) error {

	return c.fail()
}

func (c *nfsClient) UnsafeCreateNodeRef(
	ctx context.Context,
	filesystemID string,
	parentNodeID uint64,
	name string,
	childID uint64,
	shardID string,
	shardNodeName string,
) error {

	return c.fail()
}

func (c *nfsClient) ConfigureAsShard(
	ctx context.Context,
	filesystemID string,
	params nfs.ConfigureAsShardParams,
) error {

	return c.fail()
}

func (c *nfsClient) ConfigureShards(
	ctx context.Context,
	filesystemID string,
	params nfs.ConfigureShardsParams,
) error {

	return c.fail()
}

func (c *nfsClient) SetQuota(
	ctx context.Context,
	filesystemID string,
	name string,
	maxBytes uint64,
	maxNodes uint64,
) error {

	return c.fail()
}

func (c *nfsClient) DeleteQuota(
	ctx context.Context,
	filesystemID string,
	name string,
) error {

	return c.fail()
}

func (c *nfsClient) ListQuotas(
	ctx context.Context,
	filesystemID string,
) ([]nfs.Quota, error) {

	return nil, c.fail()
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that nfsClient implements nfs.Client.
func assertNFSClientIsClient(arg *nfsClient) nfs.Client {
	return arg
}
