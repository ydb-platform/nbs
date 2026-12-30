package nfs

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/gofrs/uuid"
	"github.com/golang/protobuf/jsonpb"
	"github.com/golang/protobuf/proto"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	fastshard_protos "github.com/ydb-platform/nbs/cloud/fastshard/public/api/protos"
	private_protos "github.com/ydb-platform/nbs/cloud/filestore/private/api/protos"
	"github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
	coreprotos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func getClientID() string {
	return fmt.Sprintf("disk-manager-%v", uuid.Must(uuid.NewV4()))
}

////////////////////////////////////////////////////////////////////////////////

const (
	maxConsecutiveRetries = 3

	// NKikimrScheme::StatusPathDoesNotExist is defined in
	// contrib/ydb/core/protos/flat_tx_scheme.proto.
	schemeShardPathDoesNotExistStatus = 2
)

func getStorageMediaKind(
	kind types.FilesystemKind,
) (coreprotos.EStorageMediaKind, error) {

	switch kind {
	case types.FilesystemKind_FILESYSTEM_KIND_SSD:
		return coreprotos.EStorageMediaKind_STORAGE_MEDIA_SSD, nil
	case types.FilesystemKind_FILESYSTEM_KIND_HDD:
		return coreprotos.EStorageMediaKind_STORAGE_MEDIA_HDD, nil
	default:
		return 0, errors.NewNonRetriableErrorf(
			"unknown fs kind %v",
			kind,
		)
	}
}

func wrapError(err error) error {
	var clientErr *nfs_client.ClientError
	if errors.As(err, &clientErr) {
		if clientErr.IsRetriable() {
			return errors.NewRetriableError(err)
		}
	}

	return err
}

func isSessionInvalidError(err error) bool {
	var clientErr *nfs_client.ClientError
	if errors.As(err, &clientErr) {
		if clientErr.Code == nfs_client.E_FS_INVALID_SESSION {
			return true
		}
	}

	return false
}

func isAbortedError(err error) bool {
	var clientErr *nfs_client.ClientError
	if errors.As(err, &clientErr) {
		if clientErr.Code == nfs_client.E_ABORTED {
			return true
		}
	}

	return false
}

func isNotFoundError(err error) bool {
	var clientErr *nfs_client.ClientError
	if errors.As(err, &clientErr) {
		// TODO: remove support for PathDoesNotExist
		if clientErr.Facility() == nfs_client.FACILITY_SCHEMESHARD &&
			clientErr.Status() == schemeShardPathDoesNotExistStatus {
			return true
		}
		if clientErr.Code == nfs_client.E_NOT_FOUND {
			return true
		}
	}

	return false
}

func IsEnoEntError(err error) bool {
	var clientErr *nfs_client.ClientError
	if errors.As(err, &clientErr) {
		if clientErr.Code == nfs_client.E_FS_NOENT {
			return true
		}
	}

	return false
}

func isAlreadyExistsError(err error) bool {
	var clientErr *nfs_client.ClientError
	if errors.As(err, &clientErr) {
		if clientErr.Code == nfs_client.E_FS_EXIST {
			return true
		}
	}

	return false
}

func setupStderrLogger(ctx context.Context) context.Context {
	return logging.SetLogger(
		ctx,
		logging.NewStderrLogger(logging.DebugLevel),
	)
}

////////////////////////////////////////////////////////////////////////////////

type client struct {
	nfs                    nfs_client.ClientInterface
	metrics                client_metrics.Metrics
	sessionMetricsRegistry metrics.Registry
	zoneID                 string
	// Zero means default client timeouts are used.
	filestoreControlRequestsTimeout time.Duration
}

func NewClient(
	nfs nfs_client.ClientInterface,
	metrics client_metrics.Metrics,
	sessionMetricsRegistry metrics.Registry,
	zoneID string,
) Client {

	return &client{
		nfs:                    nfs,
		metrics:                metrics,
		sessionMetricsRegistry: sessionMetricsRegistry,
		zoneID:                 zoneID,
	}
}

////////////////////////////////////////////////////////////////////////////////

func (c *client) updateFilestore(
	ctx context.Context,
	filesystemID string,
	updateFunc func(
		filestore *protos.TFileStore,
	) error,
) error {

	retries := 0
	for {
		filestore, err := c.nfs.GetFileStoreInfo(ctx, filesystemID)
		if err != nil {
			return wrapError(err)
		}

		if filestore.BlockSize == 0 {
			return errors.NewNonRetriableErrorf(
				"invalid filestore config %v",
				filestore,
			)
		}

		err = updateFunc(filestore)

		if err != nil {
			if !isAbortedError(err) {
				return wrapError(err)
			}

			if retries == maxConsecutiveRetries {
				return errors.NewRetriableError(err)
			}

			retries++
			continue
		}

		return nil
	}
}

func (c *client) ZoneID() string {
	return c.zoneID
}

func (c *client) Close() error {
	return c.nfs.Close()
}

func getFastShardStorageKind(
	kind types.FilesystemFastshardKind,
) (*fastshard_protos.EFastShardStorageKind, error) {

	var result fastshard_protos.EFastShardStorageKind

	switch kind {
	case types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONE:
		return nil, nil
	case types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONREPL:
		result = fastshard_protos.EFastShardStorageKind_FAST_SHARD_STORAGE_NONREPL
	case types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_QUORUM_MIRROR:
		result = fastshard_protos.EFastShardStorageKind_FAST_SHARD_STORAGE_QUORUM_MIRROR
	default:
		return nil, errors.NewNonRetriableErrorf(
			"unknown fastshard kind %v",
			kind,
		)
	}

	return &result, nil
}

func (c *client) withFilestoreControlRequestsTimeout(
	ctx context.Context,
) context.Context {

	return nfs_client.WithRequestTimeout(ctx, c.filestoreControlRequestsTimeout)
}

func (c *client) Create(
	ctx context.Context,
	filesystemID string,
	params CreateFilesystemParams,
) (err error) {

	defer c.metrics.StatRequest("CreateFileStore")(&err)

	mediaKind, err := getStorageMediaKind(params.Kind)
	if err != nil {
		return err
	}

	fastShardStorageKind, err := getFastShardStorageKind(
		params.FastshardKind,
	)
	if err != nil {
		return err
	}

	err = c.nfs.CreateFileStore(
		c.withFilestoreControlRequestsTimeout(ctx),
		filesystemID,
		&nfs_client.CreateFileStoreOpts{
			FolderID:             params.FolderID,
			CloudID:              params.CloudID,
			BlockSize:            params.BlockSize,
			BlocksCount:          params.BlocksCount,
			StorageMediaKind:     mediaKind,
			ShardCount:           params.ShardCount,
			FastShardStorageKind: fastShardStorageKind,
		},
	)

	return wrapError(err)
}

func (c *client) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) (err error) {

	defer c.metrics.StatRequest("DestroyFileStore")(&err)

	err = c.nfs.DestroyFileStore(
		c.withFilestoreControlRequestsTimeout(ctx),
		filesystemID,
		force,
	)
	return wrapError(err)
}

func (c *client) Resize(
	ctx context.Context,
	filesystemID string,
	size uint64,
) (err error) {

	defer c.metrics.StatRequest("ResizeFileStore")(&err)

	updateFunc := func(filestore *protos.TFileStore) error {
		if size%uint64(filestore.BlockSize) != 0 {
			return errors.NewNonRetriableErrorf(
				"size %v should be divisible by filestore.BlockSize %v",
				size,
				filestore.BlockSize,
			)
		}

		newBlocksCount := size / uint64(filestore.BlockSize)

		// so far no need in checkpoint; resize is race safe as we cannot reduce space
		return c.nfs.ResizeFileStore(
			c.withFilestoreControlRequestsTimeout(ctx),
			filesystemID,
			newBlocksCount,
			filestore.ConfigVersion,
		)
	}

	return c.updateFilestore(ctx, filesystemID, updateFunc)
}

func (c *client) EnableDirectoryCreationInShards(
	ctx context.Context,
	filesystemID string,
	shardCount uint32,
) (err error) {

	defer c.metrics.StatRequest("EnableDirectoryCreationInShards")(&err)
	updateFunc := func(filestore *protos.TFileStore) error {
		return c.nfs.EnableDirectoryCreationInShards(
			ctx,
			filesystemID,
			filestore.BlocksCount,
			filestore.ConfigVersion,
			shardCount,
		)
	}

	return c.updateFilestore(ctx, filesystemID, updateFunc)
}

func (c *client) DescribeModel(
	ctx context.Context,
	blocksCount uint64,
	blockSize uint32,
	kind types.FilesystemKind,
) (_ FilesystemModel, err error) {

	defer c.metrics.StatRequest("DescribeFileStoreModel")(&err)

	mediaKind, err := getStorageMediaKind(kind)
	if err != nil {
		return FilesystemModel{}, err
	}

	model, err := c.nfs.DescribeFileStoreModel(
		ctx,
		blocksCount,
		blockSize,
		mediaKind,
	)
	if err != nil {
		return FilesystemModel{}, wrapError(err)
	}

	return FilesystemModel{
		BlockSize:     model.BlockSize,
		BlocksCount:   model.BlocksCount,
		ChannelsCount: model.ChannelsCount,
		Kind:          kind,
		PerformanceProfile: FilesystemPerformanceProfile{
			MaxReadBandwidth:  model.PerformanceProfile.MaxReadBandwidth,
			MaxReadIops:       model.PerformanceProfile.MaxReadIops,
			MaxWriteBandwidth: model.PerformanceProfile.MaxWriteBandwidth,
			MaxWriteIops:      model.PerformanceProfile.MaxWriteIops,
		},
	}, nil
}

func (c *client) DestroyCheckpoint(
	ctx context.Context,
	filesystemID string,
	checkpointID string,
) (err error) {

	defer c.metrics.StatRequest("DestroyCheckpoint")(&err)

	return wrapError(
		c.nfs.DestroyCheckpoint(
			ctx,
			filesystemID,
			checkpointID,
		),
	)
}

func (c *client) CreateSession(
	ctx context.Context,
	fileSystemID string,
	checkpointID string,
	readonly bool,
) (Session, error) {

	return c.CreateSessionWithClientID(
		ctx,
		fileSystemID,
		getClientID(),
		checkpointID,
		readonly,
	)
}

func (c *client) CreateSessionWithClientID(
	ctx context.Context,
	fileSystemID string,
	clientID string,
	checkpointID string,
	readonly bool,
) (_ Session, err error) {

	defer c.metrics.StatRequest("CreateSession")(&err)

	s, err := c.nfs.CreateSession(
		ctx,
		fileSystemID,
		clientID,
		checkpointID,
		readonly,
	)
	if err != nil {
		return nil, wrapError(err)
	}

	metrics := client_metrics.NewSessionMetrics(
		c.sessionMetricsRegistry,
		map[string]string{
			"filesystem": fileSystemID,
			"checkpoint": checkpointID,
		},
	)

	return NewSessionWithReEstablish(
		&sessionWithMetrics{
			nfs:     c.nfs,
			session: s,
			metrics: metrics,
		},
		c.nfs,
		fileSystemID,
		clientID,
		checkpointID,
		readonly,
	), nil
}

func (c *client) executeAction(
	ctx context.Context,
	action string,
	request proto.Message,
	response proto.Message,
) error {

	input, err := new(jsonpb.Marshaler).MarshalToString(request)
	if err != nil {
		return errors.NewNonRetriableErrorf(
			"failed to marshal request: %v",
			err,
		)
	}

	output, err := c.nfs.ExecuteAction(ctx, action, []byte(input))
	if err != nil {
		return wrapError(err)
	}

	unmarshaler := jsonpb.Unmarshaler{AllowUnknownFields: true}
	err = unmarshaler.Unmarshal(
		bytes.NewReader(output),
		response,
	)
	if err != nil {
		return errors.NewNonRetriableErrorf(
			"failed to unmarshal response: %v",
			err,
		)
	}

	return nil
}

func checkActionError(errorProto *coreprotos.TError) error {
	if errorProto != nil && errorProto.Code != 0 {
		return wrapError(&nfs_client.ClientError{
			Code:    uint32(errorProto.Code),
			Message: errorProto.Message,
		})
	}

	return nil
}

func (c *client) FilesystemExists(
	ctx context.Context,
	filesystemID string,
) (_ bool, err error) {

	defer c.metrics.StatRequest("GetFileStoreInfo")(&err)

	_, err = c.nfs.GetFileStoreInfo(ctx, filesystemID)
	if isNotFoundError(err) {
		return false, nil
	}

	if err != nil {
		return false, wrapError(err)
	}

	return true, nil
}

func (c *client) GetFileSystemTopology(
	ctx context.Context,
	filesystemID string,
) (_ FilesystemTopology, err error) {

	defer c.metrics.StatRequest("GetFileSystemTopology")(&err)

	response := &private_protos.TGetFileSystemTopologyResponse{}
	err = c.executeAction(
		ctx,
		"getfilesystemtopology",
		&private_protos.TGetFileSystemTopologyRequest{
			FileSystemId: filesystemID,
		},
		response,
	)
	if err != nil {
		return FilesystemTopology{}, err
	}

	err = checkActionError(response.Error)
	if err != nil {
		return FilesystemTopology{}, err
	}

	var shardTopology []ShardInfo
	for _, shard := range response.GetShardTopology().GetShards() {
		shardTopology = append(shardTopology, ShardInfo{
			Type:     uint32(shard.GetType()),
			RoleMask: shard.GetRoleMask(),
			ShardID:  shard.GetShardId(),
			TabletID: shard.GetTabletId(),
		})
	}

	return FilesystemTopology{
		ShardFileSystemIDs:                     response.ShardFileSystemIds,
		ShardTopology:                          shardTopology,
		ShardNo:                                response.ShardNo,
		DirectoryCreationInShardsEnabled:       response.DirectoryCreationInShardsEnabled,
		StrictFileSystemSizeEnforcementEnabled: response.StrictFileSystemSizeEnforcementEnabled,
		MaxShardCount:                          response.MaxShardCount,
		ForceDirectoryCreationInShards:         response.ForceDirectoryCreationInShards,
		CompressNodeRef:                        response.CompressNodeRef,
		MainFileSystemID:                       response.MainFileSystemId,
	}, nil
}

func (c *client) GetStorageStats(
	ctx context.Context,
	filesystemID string,
) (_ StorageStats, err error) {

	defer c.metrics.StatRequest("GetStorageStats")(&err)

	response := &private_protos.TGetStorageStatsResponse{}
	err = c.executeAction(
		ctx,
		"getstoragestats",
		&private_protos.TGetStorageStatsRequest{
			FileSystemId: filesystemID,
		},
		response,
	)
	if err != nil {
		return StorageStats{}, err
	}

	err = checkActionError(response.Error)
	if err != nil {
		return StorageStats{}, err
	}

	stats := response.GetStats()
	return StorageStats{
		UsedNodesCount:   stats.GetUsedNodesCount(),
		UsedBlocksCount:  stats.GetUsedBlocksCount(),
		TotalBlocksCount: stats.GetTotalBlocksCount(),
	}, nil
}

func (c *client) changeTabletState(
	ctx context.Context,
	filesystemID string,
	frozen bool,
) error {

	response := &private_protos.TUnsafeChangeTabletStateResponse{}
	err := c.executeAction(
		ctx,
		"unsafechangetabletstate",
		&private_protos.TUnsafeChangeTabletStateRequest{
			FileSystemId: filesystemID,
			Frozen:       proto.Bool(frozen),
		},
		response,
	)
	if err != nil {
		return err
	}

	return checkActionError(response.Error)
}

func (c *client) FreezeTablet(
	ctx context.Context,
	filesystemID string,
) (err error) {

	defer c.metrics.StatRequest("FreezeTablet")(&err)

	return c.changeTabletState(ctx, filesystemID, true)
}

func (c *client) UnfreezeTablet(
	ctx context.Context,
	filesystemID string,
) (err error) {

	defer c.metrics.StatRequest("UnfreezeTablet")(&err)

	return c.changeTabletState(ctx, filesystemID, false)
}

func getUnsafeCreateNodeType(nodeType nfs_client.NodeType) uint32 {
	if nodeType == NODE_KIND_SYMLINK {
		return uint32(NODE_KIND_LINK)
	}

	return uint32(nodeType)
}

func (c *client) UnsafeCreateNode(
	ctx context.Context,
	filesystemID string,
	node Node,
) (err error) {

	defer c.metrics.StatRequest("UnsafeCreateNode")(&err)

	response := &private_protos.TUnsafeCreateNodeResponse{}
	err = c.executeAction(
		ctx,
		"unsafecreatenode",
		&private_protos.TUnsafeCreateNodeRequest{
			FileSystemId: filesystemID,
			SymLink:      []byte(node.LinkTarget),
			Node: &protos.TNodeAttr{
				Id:    node.NodeID,
				Type:  getUnsafeCreateNodeType(node.Type),
				Mode:  node.Mode,
				Uid:   node.UID,
				Gid:   node.GID,
				ATime: node.Atime,
				MTime: node.Mtime,
				CTime: node.Ctime,
				Size:  node.Size,
				Links: node.Links,
				DevId: node.DevID,
			},
		},
		response,
	)
	if err != nil {
		if isAlreadyExistsError(err) {
			return nil
		}

		return err
	}

	return checkActionError(response.Error)
}

func (c *client) UnsafeCreateNodeRef(
	ctx context.Context,
	filesystemID string,
	parentNodeID uint64,
	name string,
	childID uint64,
	shardID string,
	shardNodeName string,
) (err error) {

	defer c.metrics.StatRequest("UnsafeCreateNodeRef")(&err)

	response := &private_protos.TUnsafeCreateNodeRefResponse{}
	err = c.executeAction(
		ctx,
		"unsafecreatenoderef",
		&private_protos.TUnsafeCreateNodeRefRequest{
			FileSystemId:  filesystemID,
			ParentId:      parentNodeID,
			Name:          []byte(name),
			ChildId:       childID,
			ShardId:       shardID,
			ShardNodeName: shardNodeName,
		},
		response,
	)
	if err != nil {
		if isAlreadyExistsError(err) {
			return nil
		}

		return err
	}

	return checkActionError(response.Error)
}

func (c *client) ConfigureAsShard(
	ctx context.Context,
	filesystemID string,
	params ConfigureAsShardParams,
) (err error) {

	defer c.metrics.StatRequest("ConfigureAsShard")(&err)

	response := &private_protos.TConfigureAsShardResponse{}
	err = c.executeAction(
		ctx,
		"configureasshard",
		&private_protos.TConfigureAsShardRequest{
			FileSystemId:                           filesystemID,
			ShardNo:                                params.ShardNo,
			ShardFileSystemIds:                     params.ShardFileSystemIDs,
			MainFileSystemId:                       params.MainFileSystemID,
			DirectoryCreationInShardsEnabled:       params.DirectoryCreationInShardsEnabled,
			StrictFileSystemSizeEnforcementEnabled: params.StrictFileSystemSizeEnforcementEnabled,
			ForceDirectoryCreationInShards:         params.ForceDirectoryCreationInShards,
		},
		response,
	)
	if err != nil {
		return err
	}

	return checkActionError(response.Error)
}

func (c *client) ConfigureShards(
	ctx context.Context,
	filesystemID string,
	params ConfigureShardsParams,
) (err error) {

	defer c.metrics.StatRequest("ConfigureShards")(&err)

	response := &private_protos.TConfigureShardsResponse{}
	err = c.executeAction(
		ctx,
		"configureshards",
		&private_protos.TConfigureShardsRequest{
			FileSystemId:                           filesystemID,
			ShardFileSystemIds:                     params.ShardFileSystemIDs,
			Force:                                  params.Force,
			DirectoryCreationInShardsEnabled:       params.DirectoryCreationInShardsEnabled,
			StrictFileSystemSizeEnforcementEnabled: params.StrictFileSystemSizeEnforcementEnabled,
			ForceDirectoryCreationInShards:         params.ForceDirectoryCreationInShards,
		},
		response,
	)
	if err != nil {
		return err
	}

	return checkActionError(response.Error)
}

func (c *client) CreateQuota(
	ctx context.Context,
	filesystemID string,
	name string,
	maxBytes uint64,
	maxNodes uint64,
) (err error) {

	defer c.metrics.StatRequest("CreateQuota")(&err)

	_, err = c.nfs.CreateQuota(ctx, filesystemID, name, maxBytes, maxNodes)
	return wrapError(err)
}

func (c *client) UpdateQuota(
	ctx context.Context,
	filesystemID string,
	name string,
	maxBytes uint64,
	maxNodes uint64,
) (err error) {

	defer c.metrics.StatRequest("UpdateQuota")(&err)

	_, err = c.nfs.UpdateQuota(ctx, filesystemID, name, maxBytes, maxNodes)
	return wrapError(err)
}

func (c *client) DeleteQuota(
	ctx context.Context,
	filesystemID string,
	name string,
) (err error) {

	defer c.metrics.StatRequest("DeleteQuota")(&err)

	err = c.nfs.DeleteQuota(ctx, filesystemID, name)
	if isNotFoundError(err) {
		return nil
	}

	return wrapError(err)
}

func (c *client) ListQuotas(
	ctx context.Context,
	filesystemID string,
) (_ []Quota, err error) {

	defer c.metrics.StatRequest("ListQuotas")(&err)

	quotas, usages, err := c.nfs.ListQuotas(ctx, filesystemID)
	if err != nil {
		return nil, wrapError(err)
	}

	usageByQuotaID := make(map[uint32]*protos.TQuotaUsage, len(usages))
	for _, usage := range usages {
		usageByQuotaID[usage.GetQuotaId()] = usage
	}

	result := make([]Quota, 0, len(quotas))
	for _, quota := range quotas {
		usage := usageByQuotaID[quota.GetQuotaId()]
		result = append(result, Quota{
			QuotaID:   quota.GetQuotaId(),
			Name:      quota.GetName(),
			MaxBytes:  quota.GetMaxBytes(),
			MaxNodes:  quota.GetMaxNodes(),
			UsedBytes: usage.GetUsedBytes(),
			UsedNodes: usage.GetUsedNodes(),
		})
	}

	return result, nil
}
