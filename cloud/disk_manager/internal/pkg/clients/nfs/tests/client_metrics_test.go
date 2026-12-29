package tests

import (
	"bytes"
	"context"
	"testing"

	"github.com/golang/protobuf/jsonpb"
	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	client_metrics_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	private_protos "github.com/ydb-platform/nbs/cloud/filestore/private/api/protos"
	protos "github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
	nfs_client_mocks "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client/mocks"
	"github.com/ydb-platform/nbs/cloud/storage/core/go/protoutil"
	coreprotos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	metrics_mocks "github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func setupRequestMocks(
	registryMock *metrics_mocks.RegistryMock,
	requestName string,
	expectSuccess bool,
) {

	tags := map[string]string{"request": requestName}

	errorsCounter := registryMock.GetCounter(
		"errors",
		tags,
	)
	countCounter := registryMock.GetCounter(
		"count",
		tags,
	)
	timeTimer := registryMock.GetDurationHistogram(
		"time",
		tags,
		nil,
	)

	if expectSuccess {
		countCounter.On("Inc").Once()
		timeTimer.On("RecordDuration", mock.Anything).Once()
	} else {
		errorsCounter.On("Inc").Once()
	}
}

func marshalActionResponse(t *testing.T, response proto.Message) []byte {
	t.Helper()

	output, err := new(jsonpb.Marshaler).MarshalToString(response)
	require.NoError(t, err)
	return []byte(output)
}

func matchesActionRequest(message proto.Message) interface{} {
	return mock.MatchedBy(func(input []byte) bool {
		actual := proto.Clone(message)
		actual.Reset()
		err := new(jsonpb.Unmarshaler).Unmarshal(
			bytes.NewReader(input),
			actual,
		)
		return err == nil && proto.Equal(message, actual)
	})
}

func newTestClient(
	nfsMock nfs_client.ClientInterface,
	registryMock *metrics_mocks.RegistryMock,
) nfs.Client {

	return nfs.NewClient(
		nfsMock,
		client_metrics.NewClientMetrics(registryMock),
		registryMock,
		"test-zone",
	)
}

func newTestSession(
	nfsMock nfs_client.ClientInterface,
	registryMock *metrics_mocks.RegistryMock,
	nfsSession nfs_client.Session,
) nfs.Session {

	return nfs.NewSession(
		nfsMock,
		nfsSession,
		client_metrics.NewClientMetrics(registryMock),
	)
}

////////////////////////////////////////////////////////////////////////////////

func newTestClientWithMetricsMock(
	nfsMock nfs_client.ClientInterface,
	metricsMock *client_metrics_mocks.MetricsMock,
) nfs.Client {

	return nfs.NewClient(
		nfsMock,
		metricsMock,
		nil,
		"test-zone",
	)
}

func newTestSessionWithMetricsMock(
	nfsMock nfs_client.ClientInterface,
	metricsMock *client_metrics_mocks.MetricsMock,
	nfsSession nfs_client.Session,
) nfs.Session {

	return nfs.NewSession(
		nfsMock,
		nfsSession,
		metricsMock,
	)
}

////////////////////////////////////////////////////////////////////////////////

var testError = assert.AnError

var testNfsClientError = &nfs_client.ClientError{
	Code:    nfs_client.E_REJECTED,
	Message: "test nfs client error",
}

var testNfsClientNonRetriableError = &nfs_client.ClientError{
	Code:    nfs_client.E_ARGUMENT,
	Message: "test nfs client non-retriable error",
}

var retriableError = task_errors.NewRetriableError(testNfsClientError)

////////////////////////////////////////////////////////////////////////////////

func TestClientCreateFileStoreSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateFileStore", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateFileStore", mock.Anything, "fs-1", mock.Anything).
		Return(nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.Create(ctx, "fs-1", nfs.CreateFilesystemParams{
		Kind:        types.FilesystemKind_FILESYSTEM_KIND_SSD,
		BlockSize:   4096,
		BlocksCount: 100,
	})
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientFreezeTabletSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "FreezeTablet", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"unsafechangetabletstate",
		matchesActionRequest(
			&private_protos.TUnsafeChangeTabletStateRequest{
				FileSystemId: "fs-1",
				Frozen:       proto.Bool(true),
			},
		),
	).Return(
		marshalActionResponse(
			t,
			&private_protos.TUnsafeChangeTabletStateResponse{},
		),
		nil,
	).Once()

	c := newTestClient(nfsMock, registryMock)
	err := c.FreezeTablet(ctx, "fs-1")
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientFreezeTabletError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "FreezeTablet", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"unsafechangetabletstate",
		mock.Anything,
	).Return(nil, testError).Once()

	c := newTestClient(nfsMock, registryMock)
	err := c.FreezeTablet(ctx, "fs-1")
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientUnfreezeTabletSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "UnfreezeTablet", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"unsafechangetabletstate",
		matchesActionRequest(
			&private_protos.TUnsafeChangeTabletStateRequest{
				FileSystemId: "fs-1",
				Frozen:       proto.Bool(false),
			},
		),
	).Return(
		marshalActionResponse(
			t,
			&private_protos.TUnsafeChangeTabletStateResponse{},
		),
		nil,
	).Once()

	c := newTestClient(nfsMock, registryMock)
	err := c.UnfreezeTablet(ctx, "fs-1")
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientUnfreezeTabletError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "UnfreezeTablet", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"unsafechangetabletstate",
		mock.Anything,
	).Return(nil, testError).Once()

	c := newTestClient(nfsMock, registryMock)
	err := c.UnfreezeTablet(ctx, "fs-1")
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientGetFileSystemTopologySuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "GetFileSystemTopology", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getfilesystemtopology",
		matchesActionRequest(
			&private_protos.TGetFileSystemTopologyRequest{
				FileSystemId: "fs-1",
			},
		),
	).Return(
		marshalActionResponse(
			t,
			&private_protos.TGetFileSystemTopologyResponse{
				ShardFileSystemIds:                     []string{"fs-1_s1", "fs-1_s2"},
				ShardNo:                                1,
				DirectoryCreationInShardsEnabled:       true,
				StrictFileSystemSizeEnforcementEnabled: true,
				MaxShardCount:                          10,
				ForceDirectoryCreationInShards:         true,
				ShardTopology: &private_protos.TShardTopology{
					Shards: []*private_protos.TShardTopology_TShardInfo{
						{
							Type:     private_protos.TShardTopology_E_FASTSHARD,
							RoleMask: protoutil.ProtoFlag(private_protos.TShardTopology_E_FILE),
							ShardId:  "fs-1_s1",
							TabletId: 1,
						},
						{
							Type:     private_protos.TShardTopology_E_ORDINARY,
							RoleMask: protoutil.ProtoFlag(private_protos.TShardTopology_E_DIRECTORY),
							ShardId:  "fs-1_s2",
						},
					},
				},
				CompressNodeRef:  true,
				MainFileSystemId: "fs-1",
			},
		),
		nil,
	).Once()

	c := newTestClient(nfsMock, registryMock)
	topology, err := c.GetFileSystemTopology(ctx, "fs-1")
	require.NoError(t, err)
	require.Equal(t, nfs.FilesystemTopology{
		ShardFileSystemIDs: []string{"fs-1_s1", "fs-1_s2"},
		ShardTopology: []nfs.ShardInfo{
			{
				Type:     uint32(private_protos.TShardTopology_E_FASTSHARD),
				RoleMask: protoutil.ProtoFlag(private_protos.TShardTopology_E_FILE),
				ShardID:  "fs-1_s1",
				TabletID: 1,
			},
			{
				Type:     uint32(private_protos.TShardTopology_E_ORDINARY),
				RoleMask: protoutil.ProtoFlag(private_protos.TShardTopology_E_DIRECTORY),
				ShardID:  "fs-1_s2",
			},
		},
		ShardNo:                                1,
		DirectoryCreationInShardsEnabled:       true,
		StrictFileSystemSizeEnforcementEnabled: true,
		MaxShardCount:                          10,
		ForceDirectoryCreationInShards:         true,
		CompressNodeRef:                        true,
		MainFileSystemID:                       "fs-1",
	}, topology)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientGetFileSystemTopologyError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "GetFileSystemTopology", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getfilesystemtopology",
		mock.Anything,
	).Return(nil, testError).Once()

	c := newTestClient(nfsMock, registryMock)
	topology, err := c.GetFileSystemTopology(ctx, "fs-1")
	require.ErrorIs(t, err, testError)
	require.Equal(t, nfs.FilesystemTopology{}, topology)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientGetStorageStatsSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "GetStorageStats", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getstoragestats",
		matchesActionRequest(
			&private_protos.TGetStorageStatsRequest{
				FileSystemId: "fs-1",
			},
		),
	).Return(
		marshalActionResponse(
			t,
			&private_protos.TGetStorageStatsResponse{
				Stats: &private_protos.TStorageStats{
					UsedNodesCount:   42,
					UsedBlocksCount:  100,
					TotalBlocksCount: 1024,
				},
			},
		),
		nil,
	).Once()

	c := newTestClient(nfsMock, registryMock)
	stats, err := c.GetStorageStats(ctx, "fs-1")
	require.NoError(t, err)
	require.Equal(t, nfs.StorageStats{
		UsedNodesCount:   42,
		UsedBlocksCount:  100,
		TotalBlocksCount: 1024,
	}, stats)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientGetStorageStatsError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "GetStorageStats", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getstoragestats",
		mock.Anything,
	).Return(nil, testError).Once()

	c := newTestClient(nfsMock, registryMock)
	stats, err := c.GetStorageStats(ctx, "fs-1")
	require.ErrorIs(t, err, testError)
	require.Equal(t, nfs.StorageStats{}, stats)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientCreateFileStoreError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateFileStore", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateFileStore", mock.Anything, "fs-1", mock.Anything).
		Return(testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.Create(ctx, "fs-1", nfs.CreateFilesystemParams{
		Kind:        types.FilesystemKind_FILESYSTEM_KIND_SSD,
		BlockSize:   4096,
		BlocksCount: 100,
	})
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDestroyFileStoreSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DestroyFileStore", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyFileStore", mock.Anything, "fs-1", false).
		Return(nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.Delete(ctx, "fs-1", false)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDestroyFileStoreError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DestroyFileStore", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyFileStore", mock.Anything, "fs-1", false).
		Return(testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.Delete(ctx, "fs-1", false)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientResizeFileStoreSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ResizeFileStore", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, "fs-1").
		Return(&protos.TFileStore{
			BlockSize:     4096,
			ConfigVersion: 1,
		}, nil)
	nfsMock.On("ResizeFileStore", mock.Anything, "fs-1", uint64(2), uint32(1)).
		Return(nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.Resize(ctx, "fs-1", 8192)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientResizeFileStoreGetFileStoreInfoError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ResizeFileStore", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, "fs-1").
		Return(nil, testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.Resize(ctx, "fs-1", 8192)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDescribeFileStoreModelSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DescribeFileStoreModel", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"DescribeFileStoreModel",
		mock.Anything,
		uint64(100),
		uint32(4096),
		coreprotos.EStorageMediaKind_STORAGE_MEDIA_SSD,
	).Return(&protos.TFileStoreModel{
		BlockSize:   4096,
		BlocksCount: 100,
		PerformanceProfile: &protos.TFileStorePerformanceProfile{
			MaxReadBandwidth: 100,
			MaxReadIops:      200,
		},
	}, nil)

	c := newTestClient(nfsMock, registryMock)

	model, err := c.DescribeModel(
		ctx,
		100,
		4096,
		types.FilesystemKind_FILESYSTEM_KIND_SSD,
	)
	require.NoError(t, err)
	require.Equal(t, uint32(4096), model.BlockSize)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDescribeFileStoreModelError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DescribeFileStoreModel", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"DescribeFileStoreModel",
		mock.Anything,
		uint64(100),
		uint32(4096),
		coreprotos.EStorageMediaKind_STORAGE_MEDIA_SSD,
	).Return(nil, testError)

	c := newTestClient(nfsMock, registryMock)

	_, err := c.DescribeModel(
		ctx,
		100,
		4096,
		types.FilesystemKind_FILESYSTEM_KIND_SSD,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDestroyCheckpointSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DestroyCheckpoint", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyCheckpoint", mock.Anything, "fs-1", "cp-1").
		Return(nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.DestroyCheckpoint(ctx, "fs-1", "cp-1")
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDestroyCheckpointError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DestroyCheckpoint", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyCheckpoint", mock.Anything, "fs-1", "cp-1").
		Return(testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.DestroyCheckpoint(ctx, "fs-1", "cp-1")
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientEnableDirectoryCreationInShardsSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "EnableDirectoryCreationInShards", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, "fs-1").Return(
		&protos.TFileStore{
			BlockSize:     4096,
			BlocksCount:   100,
			ConfigVersion: 1,
		},
		nil,
	)
	nfsMock.On(
		"EnableDirectoryCreationInShards",
		mock.Anything,
		"fs-1",
		uint64(100),
		uint32(1),
		uint32(1),
	).Return(nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.EnableDirectoryCreationInShards(ctx, "fs-1", 1)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientEnableDirectoryCreationInShardsError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "EnableDirectoryCreationInShards", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, "fs-1").
		Return(&protos.TFileStore{
			BlockSize:     4096,
			BlocksCount:   100,
			ConfigVersion: 1,
		}, nil)
	nfsMock.On(
		"EnableDirectoryCreationInShards",
		mock.Anything,
		"fs-1",
		uint64(100),
		uint32(1),
		uint32(1),
	).Return(testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.EnableDirectoryCreationInShards(ctx, "fs-1", 1)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientCreateSessionSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateSession", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateSession", mock.Anything, "fs-1", mock.Anything, "cp-1", true).
		Return(nfs_client.Session{
			SessionID:    "session-1",
			SessionSeqNo: 1,
			FileSystemID: "fs-1",
			CheckpointId: "cp-1",
		}, nil)

	c := newTestClient(nfsMock, registryMock)

	s, err := c.CreateSession(ctx, "fs-1", "cp-1", true)
	require.NoError(t, err)
	require.NotNil(t, s)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientCreateSessionError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateSession", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateSession", mock.Anything, "fs-1", mock.Anything, "cp-1", true).
		Return(nfs_client.Session{}, testError)

	c := newTestClient(nfsMock, registryMock)

	_, err := c.CreateSession(ctx, "fs-1", "cp-1", true)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

////////////////////////////////////////////////////////////////////////////////

var testSession = nfs_client.Session{
	SessionID:    "session-1",
	SessionSeqNo: 1,
	FileSystemID: "fs-1",
	CheckpointId: "cp-1",
}

func TestSessionCreateCheckpointSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateCheckpoint", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateCheckpoint",
		mock.Anything,
		testSession,
		"fs-1",
		mock.Anything,
	).Return(nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	err := s.CreateCheckpoint(ctx, "fs-1", "cp-1", 42)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionCreateCheckpointError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateCheckpoint", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateCheckpoint",
		mock.Anything,
		testSession,
		"fs-1",
		mock.Anything,
	).Return(testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	err := s.CreateCheckpoint(ctx, "fs-1", "cp-1", 42)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionDestroySessionSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DestroySession", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroySession", mock.Anything, testSession).
		Return(nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	err := s.Close(ctx)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionDestroySessionError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DestroySession", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroySession", mock.Anything, testSession).
		Return(testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	err := s.Close(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionListNodesSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ListNodes", true)

	expectedNodes := []nfs_client.Node{
		{NodeID: 1, Name: "a"},
		{NodeID: 2, Name: "b"},
	}

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ListNodes",
		mock.Anything,
		testSession,
		uint64(0),
		"",
		uint32(1024),
		false,
	).Return(expectedNodes, "next", nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	nodes, cookie, err := s.ListNodes(ctx, 0, "", 1024, false)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	require.Equal(t, "next", cookie)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionListNodesError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ListNodes", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ListNodes",
		mock.Anything,
		testSession,
		uint64(0),
		"",
		uint32(1024),
		false,
	).Return(nil, "", testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	_, _, err := s.ListNodes(ctx, 0, "", 1024, false)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionCreateNodeSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateNode", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateNode", mock.Anything, testSession, mock.Anything).
		Return(uint64(42), nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	nodeID, err := s.CreateNode(ctx, nfs.Node{Name: "test"})
	require.NoError(t, err)
	require.Equal(t, uint64(42), nodeID)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionCreateNodeError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateNode", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateNode", mock.Anything, testSession, mock.Anything).
		Return(uint64(0), testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	_, err := s.CreateNode(ctx, nfs.Node{Name: "test"})
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionReadLinkSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ReadLink", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("ReadLink", mock.Anything, testSession, uint64(42)).
		Return([]byte("/target"), nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	data, err := s.ReadLink(ctx, 42)
	require.NoError(t, err)
	require.Equal(t, []byte("/target"), data)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionReadLinkError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ReadLink", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("ReadLink", mock.Anything, testSession, uint64(42)).
		Return(nil, testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	_, err := s.ReadLink(ctx, 42)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionGetNodeAttrSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "GetNodeAttr", true)

	expectedNode := nfs_client.Node{NodeID: 42, Name: "testfile"}

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetNodeAttr", mock.Anything, testSession, uint64(1), "testfile").
		Return(expectedNode, nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	node, err := s.GetNodeAttr(ctx, 1, "testfile")
	require.NoError(t, err)
	require.Equal(t, uint64(42), node.NodeID)
	require.Equal(t, "testfile", node.Name)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionGetNodeAttrError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "GetNodeAttr", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetNodeAttr", mock.Anything, testSession, uint64(1), "testfile").
		Return(nfs_client.Node{}, testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	_, err := s.GetNodeAttr(ctx, 1, "testfile")
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

////////////////////////////////////////////////////////////////////////////////

func TestClientCreateFileStoreWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateFileStore").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateFileStore", mock.Anything, mock.Anything, mock.Anything).
		Return(testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.Create(ctx, "fs-1", nfs.CreateFilesystemParams{
		Kind:        types.FilesystemKind_FILESYSTEM_KIND_SSD,
		BlockSize:   4096,
		BlocksCount: 100,
	})
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientTabletStateWrappedErrors(t *testing.T) {
	testCases := []struct {
		name       string
		metricName string
		call       func(nfs.Client) error
	}{
		{
			name:       "freeze",
			metricName: "FreezeTablet",
			call: func(client nfs.Client) error {
				return client.FreezeTablet(context.Background(), "fs-1")
			},
		},
		{
			name:       "unfreeze",
			metricName: "UnfreezeTablet",
			call: func(client nfs.Client) error {
				return client.UnfreezeTablet(context.Background(), "fs-1")
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			metricsMock := client_metrics_mocks.NewMetricsMock()
			metricsMock.On(
				"StatRequest",
				testCase.metricName,
			).Return(func(err *error) {
				require.Error(t, *err)
				var clientErr *nfs_client.ClientError
				require.ErrorAs(t, *err, &clientErr)
				require.ErrorIs(t, *err, retriableError)
			}).Once()

			nfsMock := nfs_client_mocks.NewClientInterfaceMock()
			nfsMock.On(
				"ExecuteAction",
				mock.Anything,
				"unsafechangetabletstate",
				mock.Anything,
			).Return(nil, testNfsClientError).Once()

			c := newTestClientWithMetricsMock(nfsMock, metricsMock)
			err := testCase.call(c)
			require.Error(t, err)
			var clientErr *nfs_client.ClientError
			require.ErrorAs(t, err, &clientErr)
			require.ErrorIs(t, err, retriableError)

			nfsMock.AssertExpectations(t)
			metricsMock.AssertExpectations(t)
		})
	}
}

func TestClientGetFileSystemTopologyWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"GetFileSystemTopology",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getfilesystemtopology",
		mock.Anything,
	).Return(nil, testNfsClientError).Once()

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)
	_, err := c.GetFileSystemTopology(ctx, "fs-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientGetStorageStatsWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"GetStorageStats",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getstoragestats",
		mock.Anything,
	).Return(nil, testNfsClientError).Once()

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)
	stats, err := c.GetStorageStats(ctx, "fs-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)
	require.Equal(t, nfs.StorageStats{}, stats)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientGetStorageStatsResponseWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"GetStorageStats",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, task_errors.NewEmptyRetriableError())
		require.Equal(t, testNfsClientError, clientErr)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getstoragestats",
		mock.Anything,
	).Return(
		marshalActionResponse(
			t,
			&private_protos.TGetStorageStatsResponse{
				Error: &coreprotos.TError{
					Code:    testNfsClientError.Code,
					Message: testNfsClientError.Message,
				},
			},
		),
		nil,
	).Once()

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)
	stats, err := c.GetStorageStats(ctx, "fs-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, task_errors.NewEmptyRetriableError())
	require.Equal(t, testNfsClientError, clientErr)
	require.Equal(t, nfs.StorageStats{}, stats)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientDestroyFileStoreWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DestroyFileStore").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyFileStore", mock.Anything, mock.Anything, mock.Anything).
		Return(testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.Delete(ctx, "fs-1", false)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientResizeFileStoreWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "ResizeFileStore").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, mock.Anything).
		Return(nil, testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.Resize(ctx, "fs-1", 8192)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientDescribeFileStoreModelWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DescribeFileStoreModel").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"DescribeFileStoreModel",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nil, testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	_, err := c.DescribeModel(
		ctx,
		100,
		4096,
		types.FilesystemKind_FILESYSTEM_KIND_SSD,
	)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientDestroyCheckpointWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DestroyCheckpoint").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyCheckpoint", mock.Anything, mock.Anything, mock.Anything).
		Return(testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.DestroyCheckpoint(ctx, "fs-1", "cp-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientEnableDirectoryCreationInShardsWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"EnableDirectoryCreationInShards",
	).Return(
		func(err *error) {
			require.Error(t, *err)
			var clientErr *nfs_client.ClientError
			require.ErrorAs(t, *err, &clientErr)
			require.ErrorIs(t, *err, retriableError)
		},
	).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, "fs-1").
		Return(&protos.TFileStore{
			BlockSize:     4096,
			BlocksCount:   100,
			ConfigVersion: 1,
		}, nil)
	nfsMock.On(
		"EnableDirectoryCreationInShards",
		mock.Anything,
		"fs-1",
		uint64(100),
		uint32(1),
		uint32(1),
	).Return(testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.EnableDirectoryCreationInShards(ctx, "fs-1", 1)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientCreateSessionWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateSession").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateSession",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nfs_client.Session{}, testNfsClientError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	_, err := c.CreateSession(ctx, "fs-1", "cp-1", true)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

////////////////////////////////////////////////////////////////////////////////

func TestSessionCreateCheckpointWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateCheckpoint").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateCheckpoint",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(testNfsClientError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	err := s.CreateCheckpoint(ctx, "fs-1", "cp-1", 42)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionDestroySessionWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DestroySession").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroySession", mock.Anything, mock.Anything).
		Return(testNfsClientError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	err := s.Close(ctx)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionListNodesWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "ListNodes").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ListNodes",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nil, "", testNfsClientError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, _, err := s.ListNodes(ctx, 0, "", 1024, false)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionCreateNodeWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateNode").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateNode", mock.Anything, mock.Anything, mock.Anything).
		Return(uint64(0), testNfsClientError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, err := s.CreateNode(ctx, nfs.Node{Name: "test"})
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionReadLinkWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "ReadLink").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("ReadLink", mock.Anything, mock.Anything, mock.Anything).
		Return(nil, testNfsClientError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, err := s.ReadLink(ctx, 42)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionGetNodeAttrWrappedError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "GetNodeAttr").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.ErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetNodeAttr", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nfs_client.Node{}, testNfsClientError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, err := s.GetNodeAttr(ctx, 1, "testfile")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.ErrorIs(t, err, retriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

////////////////////////////////////////////////////////////////////////////////

func TestClientCreateFileStoreNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateFileStore").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateFileStore", mock.Anything, mock.Anything, mock.Anything).
		Return(testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.Create(ctx, "fs-1", nfs.CreateFilesystemParams{
		Kind:        types.FilesystemKind_FILESYSTEM_KIND_SSD,
		BlockSize:   4096,
		BlocksCount: 100,
	})
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientDestroyFileStoreNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DestroyFileStore").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroyFileStore", mock.Anything, mock.Anything, mock.Anything).
		Return(testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.Delete(ctx, "fs-1", false)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientResizeFileStoreNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "ResizeFileStore").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, mock.Anything).
		Return(nil, testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.Resize(ctx, "fs-1", 8192)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientDescribeFileStoreModelNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DescribeFileStoreModel").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"DescribeFileStoreModel",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nil, testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	_, err := c.DescribeModel(
		ctx,
		100,
		4096,
		types.FilesystemKind_FILESYSTEM_KIND_SSD,
	)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientDestroyCheckpointNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"DestroyCheckpoint",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"DestroyCheckpoint",
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.DestroyCheckpoint(ctx, "fs-1", "cp-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientEnableDirectoryCreationInShardsNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"EnableDirectoryCreationInShards",
	).Return(
		func(err *error) {
			require.Error(t, *err)
			var clientErr *nfs_client.ClientError
			require.ErrorAs(t, *err, &clientErr)
			require.NotErrorIs(t, *err, retriableError)
		},
	).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("GetFileStoreInfo", mock.Anything, "fs-1").
		Return(&protos.TFileStore{
			BlockSize:     4096,
			BlocksCount:   100,
			ConfigVersion: 1,
		}, nil)
	nfsMock.On(
		"EnableDirectoryCreationInShards",
		mock.Anything,
		"fs-1",
		uint64(100),
		uint32(1),
		uint32(1),
	).Return(testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	err := c.EnableDirectoryCreationInShards(ctx, "fs-1", 1)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientCreateSessionNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateSession").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
		require.ErrorIs(t, *err, testNfsClientNonRetriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateSession",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nfs_client.Session{}, testNfsClientNonRetriableError)

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)

	_, err := c.CreateSession(ctx, "fs-1", "cp-1", true)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

////////////////////////////////////////////////////////////////////////////////

func TestClientTabletStateNonRetriableErrors(t *testing.T) {
	testCases := []struct {
		name       string
		metricName string
		call       func(nfs.Client) error
	}{
		{
			name:       "freeze",
			metricName: "FreezeTablet",
			call: func(client nfs.Client) error {
				return client.FreezeTablet(context.Background(), "fs-1")
			},
		},
		{
			name:       "unfreeze",
			metricName: "UnfreezeTablet",
			call: func(client nfs.Client) error {
				return client.UnfreezeTablet(context.Background(), "fs-1")
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			metricsMock := client_metrics_mocks.NewMetricsMock()
			metricsMock.On(
				"StatRequest",
				testCase.metricName,
			).Return(func(err *error) {
				require.Error(t, *err)
				var clientErr *nfs_client.ClientError
				require.ErrorAs(t, *err, &clientErr)
				require.NotErrorIs(t, *err, retriableError)
				require.ErrorIs(t, *err, testNfsClientNonRetriableError)
			}).Once()

			nfsMock := nfs_client_mocks.NewClientInterfaceMock()
			nfsMock.On(
				"ExecuteAction",
				mock.Anything,
				"unsafechangetabletstate",
				mock.Anything,
			).Return(nil, testNfsClientNonRetriableError).Once()

			c := newTestClientWithMetricsMock(nfsMock, metricsMock)
			err := testCase.call(c)
			require.Error(t, err)
			var clientErr *nfs_client.ClientError
			require.ErrorAs(t, err, &clientErr)
			require.NotErrorIs(t, err, retriableError)
			require.ErrorIs(t, err, testNfsClientNonRetriableError)

			nfsMock.AssertExpectations(t)
			metricsMock.AssertExpectations(t)
		})
	}
}

func TestClientGetFileSystemTopologyNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"GetFileSystemTopology",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
		require.ErrorIs(t, *err, testNfsClientNonRetriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getfilesystemtopology",
		mock.Anything,
	).Return(nil, testNfsClientNonRetriableError).Once()

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)
	_, err := c.GetFileSystemTopology(ctx, "fs-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientGetStorageStatsNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"GetStorageStats",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, task_errors.NewEmptyRetriableError())
		require.ErrorIs(t, *err, testNfsClientNonRetriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getstoragestats",
		mock.Anything,
	).Return(nil, testNfsClientNonRetriableError).Once()

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)
	stats, err := c.GetStorageStats(ctx, "fs-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, task_errors.NewEmptyRetriableError())
	require.ErrorIs(t, err, testNfsClientNonRetriableError)
	require.Equal(t, nfs.StorageStats{}, stats)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestClientGetStorageStatsResponseNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On(
		"StatRequest",
		"GetStorageStats",
	).Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, task_errors.NewEmptyRetriableError())
		require.Equal(t, testNfsClientNonRetriableError, clientErr)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ExecuteAction",
		mock.Anything,
		"getstoragestats",
		mock.Anything,
	).Return(
		marshalActionResponse(
			t,
			&private_protos.TGetStorageStatsResponse{
				Error: &coreprotos.TError{
					Code:    testNfsClientNonRetriableError.Code,
					Message: testNfsClientNonRetriableError.Message,
				},
			},
		),
		nil,
	).Once()

	c := newTestClientWithMetricsMock(nfsMock, metricsMock)
	stats, err := c.GetStorageStats(ctx, "fs-1")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, task_errors.NewEmptyRetriableError())
	require.Equal(t, testNfsClientNonRetriableError, clientErr)
	require.Equal(t, nfs.StorageStats{}, stats)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionCreateCheckpointNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateCheckpoint").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateCheckpoint",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(testNfsClientNonRetriableError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	err := s.CreateCheckpoint(ctx, "fs-1", "cp-1", 42)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionDestroySessionNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "DestroySession").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DestroySession", mock.Anything, mock.Anything).
		Return(testNfsClientNonRetriableError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	err := s.Close(ctx)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionListNodesNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "ListNodes").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"ListNodes",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nil, "", testNfsClientNonRetriableError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, _, err := s.ListNodes(ctx, 0, "", 1024, false)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionCreateNodeNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "CreateNode").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("CreateNode", mock.Anything, mock.Anything, mock.Anything).
		Return(uint64(0), testNfsClientNonRetriableError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, err := s.CreateNode(ctx, nfs.Node{Name: "test"})
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionReadLinkNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "ReadLink").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("ReadLink", mock.Anything, mock.Anything, mock.Anything).
		Return(nil, testNfsClientNonRetriableError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, err := s.ReadLink(ctx, 42)
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

func TestSessionGetNodeAttrNonRetriableError(t *testing.T) {
	ctx := context.Background()

	metricsMock := client_metrics_mocks.NewMetricsMock()
	metricsMock.On("StatRequest", "GetNodeAttr").Return(func(err *error) {
		require.Error(t, *err)
		var clientErr *nfs_client.ClientError
		require.ErrorAs(t, *err, &clientErr)
		require.NotErrorIs(t, *err, retriableError)
	}).Once()

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"GetNodeAttr",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nfs_client.Node{}, testNfsClientNonRetriableError)

	s := newTestSessionWithMetricsMock(nfsMock, metricsMock, testSession)

	_, err := s.GetNodeAttr(ctx, 1, "testfile")
	require.Error(t, err)
	var clientErr *nfs_client.ClientError
	require.ErrorAs(t, err, &clientErr)
	require.NotErrorIs(t, err, retriableError)
	require.ErrorIs(t, err, testNfsClientNonRetriableError)

	nfsMock.AssertExpectations(t)
	metricsMock.AssertExpectations(t)
}

////////////////////////////////////////////////////////////////////////////////

func TestClientCreateQuotaSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateQuota", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateQuota",
		mock.Anything,
		"fs-1",
		"quota",
		uint64(1024),
		uint64(10),
	).Return(&protos.TQuota{
		QuotaId:  1,
		Name:     "quota",
		MaxBytes: 1024,
		MaxNodes: 10,
	}, nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.CreateQuota(ctx, "fs-1", "quota", 1024, 10)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientCreateQuotaError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "CreateQuota", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"CreateQuota",
		mock.Anything,
		"fs-1",
		"quota",
		uint64(1024),
		uint64(10),
	).Return(nil, testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.CreateQuota(ctx, "fs-1", "quota", 1024, 10)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientUpdateQuotaSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "UpdateQuota", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"UpdateQuota",
		mock.Anything,
		"fs-1",
		"quota",
		uint64(1024),
		uint64(10),
	).Return(&protos.TQuota{
		QuotaId:  1,
		Name:     "quota",
		MaxBytes: 1024,
		MaxNodes: 10,
	}, nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.UpdateQuota(ctx, "fs-1", "quota", 1024, 10)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientUpdateQuotaError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "UpdateQuota", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On(
		"UpdateQuota",
		mock.Anything,
		"fs-1",
		"quota",
		uint64(1024),
		uint64(10),
	).Return(nil, testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.UpdateQuota(ctx, "fs-1", "quota", 1024, 10)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDeleteQuotaSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DeleteQuota", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DeleteQuota", mock.Anything, "fs-1", "quota").Return(nil)

	c := newTestClient(nfsMock, registryMock)

	err := c.DeleteQuota(ctx, "fs-1", "quota")
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDeleteQuotaError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DeleteQuota", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DeleteQuota", mock.Anything, "fs-1", "quota").
		Return(testError)

	c := newTestClient(nfsMock, registryMock)

	err := c.DeleteQuota(ctx, "fs-1", "quota")
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientDeleteQuotaFilesystemNotFound(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "DeleteQuota", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("DeleteQuota", mock.Anything, "fs-1", "quota").
		Return(&nfs_client.ClientError{
			Code:    nfs_client.E_NOT_FOUND,
			Message: "filesystem not found",
		})

	c := newTestClient(nfsMock, registryMock)

	err := c.DeleteQuota(ctx, "fs-1", "quota")
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientListQuotasSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ListQuotas", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("ListQuotas", mock.Anything, "fs-1").Return(
		[]*protos.TQuota{
			{QuotaId: 1, Name: "quota1", MaxBytes: 1024, MaxNodes: 10},
			{QuotaId: 2, Name: "quota2", MaxBytes: 2048, MaxNodes: 20},
		},
		[]*protos.TQuotaUsage{
			{QuotaId: 1, UsedBytes: 512, UsedNodes: 5},
		},
		nil,
	)

	c := newTestClient(nfsMock, registryMock)

	quotas, err := c.ListQuotas(ctx, "fs-1")
	require.NoError(t, err)
	require.Equal(t, []nfs.Quota{
		{
			QuotaID:   1,
			Name:      "quota1",
			MaxBytes:  1024,
			MaxNodes:  10,
			UsedBytes: 512,
			UsedNodes: 5,
		},
		{
			QuotaID:  2,
			Name:     "quota2",
			MaxBytes: 2048,
			MaxNodes: 20,
		},
	}, quotas)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestClientListQuotasError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "ListQuotas", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("ListQuotas", mock.Anything, "fs-1").
		Return(nil, nil, testError)

	c := newTestClient(nfsMock, registryMock)

	_, err := c.ListQuotas(ctx, "fs-1")
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionSetNodeQuotaIDSuccess(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "SetNodeQuotaID", true)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("SetNodeQuotaID", mock.Anything, testSession, uint64(42), uint32(1)).
		Return(nil)

	s := newTestSession(nfsMock, registryMock, testSession)

	err := s.SetNodeQuotaID(ctx, 42, 1)
	require.NoError(t, err)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}

func TestSessionSetNodeQuotaIDError(t *testing.T) {
	ctx := context.Background()
	registryMock := metrics_mocks.NewRegistryMock()
	setupRequestMocks(registryMock, "SetNodeQuotaID", false)

	nfsMock := nfs_client_mocks.NewClientInterfaceMock()
	nfsMock.On("SetNodeQuotaID", mock.Anything, testSession, uint64(42), uint32(1)).
		Return(testError)

	s := newTestSession(nfsMock, registryMock, testSession)

	err := s.SetNodeQuotaID(ctx, 42, 1)
	require.Error(t, err)
	require.ErrorIs(t, err, testError)

	nfsMock.AssertExpectations(t)
	registryMock.AssertAllExpectations(t)
}
