package nbs

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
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

////////////////////////////////////////////////////////////////////////////////

type testingCloseClient struct {
	nbs_client.ClientIface
	calls atomic.Int32
	err   error
}

func (c *testingCloseClient) Close() error {
	c.calls.Add(1)

	var err error
	if c.ClientIface != nil {
		err = c.ClientIface.Close()
	}

	return errors.Join(c.err, err)
}

func TestTestingClientClose(t *testing.T) {
	errA := errors.New("zone-a close failed")
	errB := errors.New("zone-b close failed")
	a := &testingCloseClient{err: errA}
	b := &testingCloseClient{err: errB}

	sdkA, sdkB := &nbs_client.DiscoveryClient{}, &nbs_client.DiscoveryClient{}
	sdkA.Impl, sdkB.Impl = a, b
	c := &testingClient{ownedClients: []*nbs_client.DiscoveryClient{sdkA, sdkB}}

	for i := 0; i < 2; i++ {
		err := c.Close()
		require.ErrorIs(t, err, errA)
		require.ErrorIs(t, err, errB)
	}

	require.EqualValues(t, 1, a.calls.Load())
	require.EqualValues(t, 1, b.calls.Load())
}

func TestNewTestingClientOwnsAllZones(t *testing.T) {
	_, endpoint := startBlockStoreServiceMock(t)
	ctx := logging.SetLogger(context.Background(), logging.NewStderrLogger(logging.InfoLevel))

	c, err := NewTestingClient(ctx, testZoneID, &nbs_config.ClientConfig{
		Zones: map[string]*nbs_config.Zone{
			testZoneID: {Endpoints: []string{endpoint}},
			"zone-b":   {Endpoints: []string{endpoint}},
		},
		Insecure: proto.Bool(true),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	owned := c.(*testingClient).ownedClients
	require.Len(t, owned, 2)

	selected := c.(*testingClient).nbs
	require.True(t, owned[0] == selected || owned[1] == selected)

	var trackers []*testingCloseClient
	for _, sdk := range owned {
		tracker := &testingCloseClient{ClientIface: sdk.Impl}
		sdk.Impl = tracker
		trackers = append(trackers, tracker)
	}

	require.NoError(t, c.Close())

	for _, tracker := range trackers {
		require.EqualValues(t, 1, tracker.calls.Load())
	}
}
