package nbs

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"google.golang.org/grpc"
)

////////////////////////////////////////////////////////////////////////////////

func newInventoryTestClient(
	t *testing.T,
) (context.Context, TestingClient, *blockStoreServiceMock) {

	t.Helper()

	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	service, endpoint := startBlockStoreServiceMock(t)

	c, err := NewTestingClient(ctx, testZoneID, &nbs_config.ClientConfig{
		Zones: map[string]*nbs_config.Zone{
			testZoneID: {Endpoints: []string{endpoint}},
		},
		Insecure: proto.Bool(true),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Close())
	})

	return ctx, c, service
}

func TestClientDescribeMetadata(t *testing.T) {
	methods := []struct {
		name  string
		exact bool
	}{
		{name: "Describe"},
		{name: "DescribeExact", exact: true},
	}

	for _, method := range methods {
		t.Run(method.name, func(t *testing.T) {
			ctx, c, service := newInventoryTestClient(t)

			physicalDiskID := "disk"
			if !method.exact {
				physicalDiskID = "disk-copy"
			}

			service.On("DescribeVolume", mock.Anything, mock.MatchedBy(
				func(req *protos.TDescribeVolumeRequest) bool {
					return req.GetDiskId() == "disk" &&
						req.GetHeaders().GetExactDiskIdMatch() == method.exact
				},
			)).Return(&protos.TDescribeVolumeResponse{
				Volume: &protos.TVolume{
					DiskId:               physicalDiskID,
					BlockSize:            4096,
					BlocksCount:          1024,
					StorageMediaKind:     core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
					CloudId:              "cloud",
					FolderId:             "folder",
					BaseDiskId:           "base",
					BaseDiskCheckpointId: "checkpoint",
					IsFillFinished:       true,
					IsSystem:             true,
					CreationTs:           1_700_000_000_123_456,
				},
			}, nil).Once()

			var params DiskParams
			var err error
			if method.exact {
				params, err = c.DescribeExact(ctx, "disk")
			} else {
				params, err = c.Describe(ctx, "disk")
			}
			require.NoError(t, err)
			require.Equal(t, DiskParams{
				DiskID:               physicalDiskID,
				BlockSize:            4096,
				BlocksCount:          1024,
				Kind:                 types.DiskKind_DISK_KIND_SSD,
				CloudID:              "cloud",
				FolderID:             "folder",
				BaseDiskID:           "base",
				IsFillFinished:       true,
				IsSystem:             true,
				BaseDiskCheckpointID: "checkpoint",
				CreationTs:           1_700_000_000_123_456,
			}, params)

			service.AssertNumberOfCalls(t, "DescribeVolume", 1)
		})
	}
}

func TestClientDescribeErrors(t *testing.T) {
	testCases := []struct {
		name     string
		code     uint32
		notFound bool
	}{
		{name: "not found", code: nbs_client.E_NOT_FOUND, notFound: true},
		{name: "invalid argument", code: nbs_client.E_ARGUMENT},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, c, service := newInventoryTestClient(t)

			service.On("DescribeVolume", mock.Anything, mock.MatchedBy(
				func(req *protos.TDescribeVolumeRequest) bool {
					return req.GetDiskId() == "disk" &&
						req.GetHeaders().GetExactDiskIdMatch()
				},
			)).Return(&protos.TDescribeVolumeResponse{
				Error: &core_protos.TError{Code: tc.code, Message: tc.name},
			}, nil).Once()

			params, err := c.DescribeExact(ctx, "disk")
			require.Error(t, err)
			require.Equal(t, DiskParams{}, params)
			require.Equal(t, tc.notFound, IsNotFoundError(err))

			var clientErr *nbs_client.ClientError
			require.ErrorAs(t, err, &clientErr)
			require.Equal(t, tc.code, clientErr.Code)

			service.AssertNumberOfCalls(t, "DescribeVolume", 1)
		})
	}
}

const (
	testVolumeIDLength                 = 128
	sdkDefaultMaxResponseSize          = 8 * 1024 * 1024
	expectedListVolumesMaxResponseSize = 64 * 1024 * 1024
)

func listVolumesTestResponse(volumeCount int) *protos.TListVolumesResponse {
	// Left-pad the index with zeroes to produce unique, fixed-length IDs.
	// Longer IDs need fewer entries to exceed the response size limits.
	volumes := make([]string, volumeCount)
	for i := range volumes {
		volumes[i] = fmt.Sprintf("%0*d", testVolumeIDLength, i)
	}

	return &protos.TListVolumesResponse{Volumes: volumes}
}

func TestTestingClientListLargeResponse(t *testing.T) {
	ctx, c, service := newInventoryTestClient(t)

	singleVolumeResponseSize := proto.Size(listVolumesTestResponse(1))
	volumeCountForLargeResponse := expectedListVolumesMaxResponseSize / singleVolumeResponseSize
	response := listVolumesTestResponse(volumeCountForLargeResponse)
	responseSize := proto.Size(response)
	require.Greater(t, responseSize, sdkDefaultMaxResponseSize)
	require.Greater(t, responseSize, expectedListVolumesMaxResponseSize-singleVolumeResponseSize)
	require.LessOrEqual(t, responseSize, expectedListVolumesMaxResponseSize)
	service.On("ListVolumes", mock.Anything, mock.Anything).
		Return(response, nil).Once()

	volumes, err := c.List(ctx)
	require.NoError(t, err)
	require.Equal(t, response.Volumes, volumes)

	service.AssertNumberOfCalls(t, "ListVolumes", 1)
}

func TestListVolumesResponseSizeLimit(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	service, endpoint := startBlockStoreServiceMock(t)

	// Use the transport client to observe the size error without SDK retries.
	c, err := nbs_client.NewGrpcClient(&nbs_client.GrpcClientOpts{
		Endpoint: endpoint,
		DialOptions: []grpc.DialOption{
			grpc.WithChainUnaryInterceptor(limitListVolumesResponseSize),
		},
	}, logging.GetLogger(ctx))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Close())
	})

	t.Run("ListVolumes above 64 MiB", func(t *testing.T) {
		const volumeCountForOversizedResponse = 520_000

		response := listVolumesTestResponse(volumeCountForOversizedResponse)
		require.Greater(t, proto.Size(response), expectedListVolumesMaxResponseSize)
		service.On("ListVolumes", mock.Anything, mock.Anything).
			Return(response, nil).Once()

		_, err := c.ListVolumes(ctx, &protos.TListVolumesRequest{})
		require.Error(t, err)

		var clientErr *nbs_client.ClientError
		require.ErrorAs(t, err, &clientErr)
		require.Equal(t, nbs_client.E_GRPC_RESOURCE_EXHAUSTED, clientErr.Code)

		service.AssertNumberOfCalls(t, "ListVolumes", 1)
	})

	t.Run("other RPC above 8 MiB", func(t *testing.T) {
		const oversizedActionOutputSize = 9 * 1024 * 1024

		service.On("ExecuteAction", mock.Anything, mock.Anything).
			Return(&protos.TExecuteActionResponse{
				Output: make([]byte, oversizedActionOutputSize),
			}, nil).Once()

		_, err := c.ExecuteAction(ctx, &protos.TExecuteActionRequest{})
		require.Error(t, err)

		var clientErr *nbs_client.ClientError
		require.ErrorAs(t, err, &clientErr)
		require.Equal(t, nbs_client.E_GRPC_RESOURCE_EXHAUSTED, clientErr.Code)

		service.AssertNumberOfCalls(t, "ExecuteAction", 1)
	})
}
