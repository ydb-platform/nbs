package nfs

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
)

////////////////////////////////////////////////////////////////////////////////

type CreateFilesystemParams struct {
	FolderID    string
	CloudID     string
	BlockSize   uint32
	BlocksCount uint64
	Kind        types.FilesystemKind
	ShardCount  uint32

	// Never derive the shard count from the filesystem size, neither upon
	// creation nor upon resize. Fast shards are not affected.
	DisableAutomaticShardCreation bool
}

type FilesystemPerformanceProfile struct {
	MaxReadBandwidth  uint64
	MaxReadIops       uint32
	MaxWriteBandwidth uint64
	MaxWriteIops      uint32
}

type FilesystemModel struct {
	BlockSize          uint32
	BlocksCount        uint64
	ChannelsCount      uint32
	Kind               types.FilesystemKind
	PerformanceProfile FilesystemPerformanceProfile
}

type ShardInfo struct {
	Type     uint32
	RoleMask uint32
	ShardID  string
	TabletID uint64
}

type FilesystemTopology struct {
	ShardFileSystemIDs                     []string
	ShardTopology                          []ShardInfo
	ShardNo                                uint32
	DirectoryCreationInShardsEnabled       bool
	StrictFileSystemSizeEnforcementEnabled bool
	MaxShardCount                          uint32
	ForceDirectoryCreationInShards         bool
	CompressNodeRef                        bool
	MainFileSystemID                       string
	// See CreateFilesystemParams.DisableAutomaticShardCreation.
	AutomaticShardCreationDisabled bool
}

type StorageStats struct {
	UsedNodesCount   uint64
	UsedBlocksCount  uint64
	TotalBlocksCount uint64
}

type ConfigureAsShardParams struct {
	ShardNo                                uint32
	ShardFileSystemIDs                     []string
	MainFileSystemID                       string
	DirectoryCreationInShardsEnabled       bool
	StrictFileSystemSizeEnforcementEnabled bool
	ForceDirectoryCreationInShards         bool
}

type ConfigureShardsParams struct {
	ShardFileSystemIDs                     []string
	Force                                  bool
	DirectoryCreationInShardsEnabled       bool
	StrictFileSystemSizeEnforcementEnabled bool
	ForceDirectoryCreationInShards         bool
	// ConfigureShards overwrites the flags of the filesystem: pass
	// FilesystemTopology.AutomaticShardCreationDisabled back, otherwise the
	// filesystem loses its opt-out of automatic shard creation.
	AutomaticShardCreationDisabled bool
}

type Quota struct {
	QuotaID   uint32
	Name      string
	MaxBytes  uint64
	MaxNodes  uint64
	UsedBytes uint64
	UsedNodes uint64
}

////////////////////////////////////////////////////////////////////////////////

type Session interface {
	ListNodes(
		ctx context.Context,
		parentNodeID uint64,
		cookie string,
		maxBytes uint32,
		unsafe bool,
	) ([]Node, string, error)

	CreateCheckpoint(
		ctx context.Context,
		filesystemID string,
		checkpointID string,
		nodeID uint64,
	) error

	CreateNode(
		ctx context.Context,
		node Node,
	) (uint64, error)

	CreateNodeIdempotent(
		ctx context.Context,
		node Node,
	) (uint64, error)

	ReadLink(
		ctx context.Context,
		nodeID uint64,
	) ([]byte, error)

	GetNodeAttr(
		ctx context.Context,
		parentNodeID uint64,
		name string,
	) (Node, error)

	UnlinkNode(
		ctx context.Context,
		parentNodeID uint64,
		name string,
		unlinkDirectory bool,
	) error

	SetSession(nfsSession nfs_client.Session)

	GetID() string

	Close(ctx context.Context) error
}

////////////////////////////////////////////////////////////////////////////////

type Client interface {
	Close() error

	ZoneID() string

	Create(
		ctx context.Context,
		filesystemID string,
		params CreateFilesystemParams,
	) error

	Delete(ctx context.Context, filesystemID string, force bool) error

	Resize(ctx context.Context, filesystemID string, size uint64) error

	EnableDirectoryCreationInShards(
		ctx context.Context,
		filesystemID string,
		shardCount uint32,
	) error

	GetFileSystemTopology(
		ctx context.Context,
		filesystemID string,
	) (FilesystemTopology, error)

	// Returns fresh stats, including shards when querying the main filesystem.
	GetStorageStats(
		ctx context.Context,
		filesystemID string,
	) (StorageStats, error)

	DescribeModel(
		ctx context.Context,
		blocksCount uint64,
		blockSize uint32,
		kind types.FilesystemKind,
	) (FilesystemModel, error)

	DestroyCheckpoint(
		ctx context.Context,
		filesystemID string,
		checkpointID string,
	) error

	CreateSession(
		ctx context.Context,
		fileSystemID string,
		checkpointID string,
		readonly bool,
	) (Session, error)

	CreateSessionWithClientID(
		ctx context.Context,
		fileSystemID string,
		clientID string,
		checkpointID string,
		readonly bool,
	) (Session, error)

	FreezeTablet(ctx context.Context, filesystemID string) error

	UnfreezeTablet(ctx context.Context, filesystemID string) error

	UnsafeCreateNode(
		ctx context.Context,
		filesystemID string,
		node Node,
	) error

	UnsafeCreateNodeRef(
		ctx context.Context,
		filesystemID string,
		parentNodeID uint64,
		name string,
		childID uint64,
		shardID string,
		shardNodeName string,
	) error

	ConfigureAsShard(
		ctx context.Context,
		filesystemID string,
		params ConfigureAsShardParams,
	) error

	ConfigureShards(
		ctx context.Context,
		filesystemID string,
		params ConfigureShardsParams,
	) error

	SetQuota(
		ctx context.Context,
		filesystemID string,
		name string,
		maxBytes uint64,
		maxNodes uint64,
	) error

	DeleteQuota(ctx context.Context, filesystemID string, name string) error

	ListQuotas(ctx context.Context, filesystemID string) ([]Quota, error)
}

////////////////////////////////////////////////////////////////////////////////

type Factory interface {
	NewClient(ctx context.Context, zoneID string) (Client, error)

	// Returns client from default zone. Use it carefully.
	NewClientFromDefaultZone(ctx context.Context) (Client, error)
}
