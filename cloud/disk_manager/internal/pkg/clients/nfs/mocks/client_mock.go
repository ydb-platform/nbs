package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

type ClientMock struct {
	mock.Mock
}

func (c *ClientMock) Close() error {
	args := c.Called()
	return args.Error(0)
}

func (c *ClientMock) ZoneID() string {
	args := c.Called()
	return args.String(0)
}

func (c *ClientMock) Create(
	ctx context.Context,
	filesystemID string,
	params nfs.CreateFilesystemParams,
) error {

	args := c.Called(ctx, filesystemID, params)
	return args.Error(0)
}

func (c *ClientMock) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) error {

	args := c.Called(ctx, filesystemID, force)
	return args.Error(0)
}

func (c *ClientMock) Resize(
	ctx context.Context,
	filesystemID string,
	size uint64,
) error {

	args := c.Called(ctx, filesystemID, size)
	return args.Error(0)
}

func (c *ClientMock) EnableDirectoryCreationInShards(
	ctx context.Context,
	filesystemID string,
	shardCount uint32,
) error {
	args := c.Called(ctx, filesystemID, shardCount)
	return args.Error(0)
}

func (c *ClientMock) FilesystemExists(
	ctx context.Context,
	filesystemID string,
) (bool, error) {

	args := c.Called(ctx, filesystemID)
	return args.Bool(0), args.Error(1)
}

func (c *ClientMock) GetFileSystemTopology(
	ctx context.Context,
	filesystemID string,
) (nfs.FilesystemTopology, error) {

	args := c.Called(ctx, filesystemID)
	res, _ := args.Get(0).(nfs.FilesystemTopology)
	return res, args.Error(1)
}

func (c *ClientMock) GetStorageStats(
	ctx context.Context,
	filesystemID string,
) (nfs.StorageStats, error) {

	args := c.Called(ctx, filesystemID)
	res, _ := args.Get(0).(nfs.StorageStats)
	return res, args.Error(1)
}

func (c *ClientMock) DescribeModel(
	ctx context.Context,
	blocksCount uint64,
	blockSize uint32,
	kind types.FilesystemKind,
) (nfs.FilesystemModel, error) {

	args := c.Called(ctx, blocksCount, blockSize, kind)
	res, _ := args.Get(0).(nfs.FilesystemModel)

	return res, args.Error(1)
}

func (c *ClientMock) DestroyCheckpoint(
	ctx context.Context,
	filesystemID string,
	checkpointID string,
) error {

	args := c.Called(ctx, filesystemID, checkpointID)
	return args.Error(0)
}

func (c *ClientMock) CreateSession(
	ctx context.Context,
	fileSystemID string,
	checkpointID string,
	readonly bool,
) (nfs.Session, error) {

	args := c.Called(ctx, fileSystemID, checkpointID, readonly)
	res, _ := args.Get(0).(nfs.Session)
	return res, args.Error(1)
}

func (c *ClientMock) CreateSessionWithClientID(
	ctx context.Context,
	fileSystemID string,
	clientID string,
	checkpointID string,
	readonly bool,
) (nfs.Session, error) {

	args := c.Called(ctx, fileSystemID, clientID, checkpointID, readonly)
	res, _ := args.Get(0).(nfs.Session)
	return res, args.Error(1)
}

func (c *ClientMock) FreezeTablet(
	ctx context.Context,
	filesystemID string,
) error {

	args := c.Called(ctx, filesystemID)
	return args.Error(0)
}

func (c *ClientMock) UnfreezeTablet(
	ctx context.Context,
	filesystemID string,
) error {

	args := c.Called(ctx, filesystemID)
	return args.Error(0)
}

func (c *ClientMock) UnsafeCreateNode(
	ctx context.Context,
	filesystemID string,
	node nfs.Node,
) error {

	args := c.Called(ctx, filesystemID, node)
	return args.Error(0)
}

func (c *ClientMock) UnsafeCreateNodeRef(
	ctx context.Context,
	filesystemID string,
	parentNodeID uint64,
	name string,
	childID uint64,
	shardID string,
	shardNodeName string,
) error {

	args := c.Called(
		ctx,
		filesystemID,
		parentNodeID,
		name,
		childID,
		shardID,
		shardNodeName,
	)
	return args.Error(0)
}

func (c *ClientMock) ConfigureAsShard(
	ctx context.Context,
	filesystemID string,
	params nfs.ConfigureAsShardParams,
) error {

	args := c.Called(ctx, filesystemID, params)
	return args.Error(0)
}

func (c *ClientMock) ConfigureShards(
	ctx context.Context,
	filesystemID string,
	params nfs.ConfigureShardsParams,
) error {

	args := c.Called(ctx, filesystemID, params)
	return args.Error(0)
}

func (c *ClientMock) CreateQuota(
	ctx context.Context,
	filesystemID string,
	name string,
	maxBytes uint64,
	maxNodes uint64,
) error {

	args := c.Called(ctx, filesystemID, name, maxBytes, maxNodes)
	return args.Error(0)
}

func (c *ClientMock) UpdateQuota(
	ctx context.Context,
	filesystemID string,
	name string,
	maxBytes uint64,
	maxNodes uint64,
) error {

	args := c.Called(ctx, filesystemID, name, maxBytes, maxNodes)
	return args.Error(0)
}

func (c *ClientMock) DeleteQuota(
	ctx context.Context,
	filesystemID string,
	name string,
) error {

	args := c.Called(ctx, filesystemID, name)
	return args.Error(0)
}

func (c *ClientMock) ListQuotas(
	ctx context.Context,
	filesystemID string,
) ([]nfs.Quota, error) {

	args := c.Called(ctx, filesystemID)
	res, _ := args.Get(0).([]nfs.Quota)
	return res, args.Error(1)
}

////////////////////////////////////////////////////////////////////////////////

func NewClientMock() *ClientMock {
	return &ClientMock{}
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that ClientMock implements Client.
func assertClientMockIsClient(arg *ClientMock) nfs.Client {
	return arg
}
