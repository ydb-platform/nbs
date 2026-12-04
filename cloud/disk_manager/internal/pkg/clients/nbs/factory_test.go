package nbs

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_grpc "github.com/ydb-platform/nbs/cloud/blockstore/public/api/grpc"
	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"google.golang.org/grpc"
)

////////////////////////////////////////////////////////////////////////////////

const testZoneID = "zone-a"

type blockStoreServiceMock struct {
	nbs_grpc.UnimplementedTBlockStoreServiceServer
	mock.Mock
}

func (s *blockStoreServiceMock) Ping(
	ctx context.Context,
	req *protos.TPingRequest,
) (*protos.TPingResponse, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*protos.TPingResponse)
	return res, args.Error(1)
}

func (s *blockStoreServiceMock) DiscoverInstances(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*protos.TDiscoverInstancesResponse)
	return res, args.Error(1)
}

func (s *blockStoreServiceMock) MountVolume(
	ctx context.Context,
	req *protos.TMountVolumeRequest,
) (*protos.TMountVolumeResponse, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*protos.TMountVolumeResponse)
	return res, args.Error(1)
}

func (s *blockStoreServiceMock) UnmountVolume(
	ctx context.Context,
	req *protos.TUnmountVolumeRequest,
) (*protos.TUnmountVolumeResponse, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*protos.TUnmountVolumeResponse)
	return res, args.Error(1)
}

func (s *blockStoreServiceMock) ReadBlocks(
	ctx context.Context,
	req *protos.TReadBlocksRequest,
) (*protos.TReadBlocksResponse, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*protos.TReadBlocksResponse)
	return res, args.Error(1)
}

func startBlockStoreServiceMock(t *testing.T) (*blockStoreServiceMock, string) {
	listener, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	address := listener.Addr().(*net.TCPAddr)

	service := &blockStoreServiceMock{}
	service.On("Ping", mock.Anything, mock.Anything).Return(
		&protos.TPingResponse{},
		nil,
	)
	service.On("DiscoverInstances", mock.Anything, mock.Anything).Return(
		&protos.TDiscoverInstancesResponse{
			Instances: []*protos.TDiscoveredInstance{
				{Host: address.IP.String(), Port: uint32(address.Port)},
			},
		},
		nil,
	)
	service.On("MountVolume", mock.Anything, mock.Anything).Return(
		&protos.TMountVolumeResponse{
			Volume: &protos.TVolume{
				DiskId:      "disk",
				BlockSize:   4096,
				BlocksCount: 1,
			},
			SessionId: "session",
		},
		nil,
	)
	service.On("UnmountVolume", mock.Anything, mock.Anything).Return(
		&protos.TUnmountVolumeResponse{},
		nil,
	)
	service.On("ReadBlocks", mock.Anything, mock.Anything).Return(
		&protos.TReadBlocksResponse{Blocks: &protos.TIOVector{}},
		nil,
	)

	server := grpc.NewServer()
	nbs_grpc.RegisterTBlockStoreServiceServer(server, service)
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(server.Stop)

	return service, address.String()
}

////////////////////////////////////////////////////////////////////////////////

func TestGrpcClientTimeoutAppliesToSessionReads(t *testing.T) {
	testCases := []struct {
		name              string
		grpcClientTimeout *string
		expectedTimeout   time.Duration
	}{
		{
			name:              "default",
			grpcClientTimeout: nil,
			expectedTimeout:   30 * time.Second,
		},
		{
			name:              "configured",
			grpcClientTimeout: proto.String("40s"),
			expectedTimeout:   40 * time.Second,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.DebugLevel),
			)
			service, endpoint := startBlockStoreServiceMock(t)

			factory, err := NewFactory(
				ctx,
				&nbs_config.ClientConfig{
					Zones: map[string]*nbs_config.Zone{
						testZoneID: {Endpoints: []string{endpoint}},
					},
					Insecure:          proto.Bool(true),
					GrpcClientTimeout: testCase.grpcClientTimeout,
					// The retry budget must not cut the attempt's deadline.
					DurableClientTimeout: proto.String("1m"),
				},
				metrics.NewEmptyRegistry(),
				metrics.NewEmptyRegistry(),
				nil, // tlsProvider
			)
			require.NoError(t, err)

			client, err := factory.GetClient(ctx, testZoneID)
			require.NoError(t, err)

			session, err := client.MountRO(
				ctx,
				"disk",
				nil, // encryption
			)
			require.NoError(t, err)
			defer session.Close(ctx)

			data := make([]byte, 4096)
			var zero bool
			err = session.Read(ctx, 0, 1, "", data, &zero)
			require.NoError(t, err)

			expectedTimeout := testCase.expectedTimeout
			service.AssertCalled(
				t,
				"ReadBlocks",
				mock.MatchedBy(func(ctx context.Context) bool {
					deadline, ok := ctx.Deadline()
					timeout := time.Until(deadline)
					return ok &&
						timeout <= expectedTimeout &&
						timeout > expectedTimeout-10*time.Second
				}),
				mock.MatchedBy(func(req *protos.TReadBlocksRequest) bool {
					headerTimeout := time.Millisecond *
						time.Duration(req.GetHeaders().GetRequestTimeout())
					return headerTimeout == expectedTimeout
				}),
			)
		})
	}
}
