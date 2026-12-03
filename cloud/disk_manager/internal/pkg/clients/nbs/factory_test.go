package nbs

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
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

type readBlocksTimeouts struct {
	header   time.Duration
	deadline time.Duration
}

type blockStoreServiceStub struct {
	nbs_grpc.UnimplementedTBlockStoreServiceServer

	instance           *protos.TDiscoveredInstance
	readBlocksTimeouts chan readBlocksTimeouts
}

func (s *blockStoreServiceStub) Ping(
	ctx context.Context,
	req *protos.TPingRequest,
) (*protos.TPingResponse, error) {

	return &protos.TPingResponse{}, nil
}

func (s *blockStoreServiceStub) DiscoverInstances(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	return &protos.TDiscoverInstancesResponse{
		Instances: []*protos.TDiscoveredInstance{s.instance},
	}, nil
}

func (s *blockStoreServiceStub) MountVolume(
	ctx context.Context,
	req *protos.TMountVolumeRequest,
) (*protos.TMountVolumeResponse, error) {

	return &protos.TMountVolumeResponse{
		Volume: &protos.TVolume{
			DiskId:      req.DiskId,
			BlockSize:   4096,
			BlocksCount: 1,
		},
		SessionId: "session",
	}, nil
}

func (s *blockStoreServiceStub) UnmountVolume(
	ctx context.Context,
	req *protos.TUnmountVolumeRequest,
) (*protos.TUnmountVolumeResponse, error) {

	return &protos.TUnmountVolumeResponse{}, nil
}

func (s *blockStoreServiceStub) ReadBlocks(
	ctx context.Context,
	req *protos.TReadBlocksRequest,
) (*protos.TReadBlocksResponse, error) {

	deadline, _ := ctx.Deadline()
	s.readBlocksTimeouts <- readBlocksTimeouts{
		header: time.Duration(req.GetHeaders().GetRequestTimeout()) *
			time.Millisecond,
		deadline: time.Until(deadline),
	}

	return &protos.TReadBlocksResponse{Blocks: &protos.TIOVector{}}, nil
}

func startBlockStoreServiceStub(t *testing.T) (*blockStoreServiceStub, string) {
	listener, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	port := listener.Addr().(*net.TCPAddr).Port
	service := &blockStoreServiceStub{
		instance: &protos.TDiscoveredInstance{
			Host: "localhost",
			Port: uint32(port),
		},
		readBlocksTimeouts: make(chan readBlocksTimeouts, 1),
	}

	server := grpc.NewServer()
	nbs_grpc.RegisterTBlockStoreServiceServer(server, service)
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(server.Stop)

	return service, fmt.Sprintf("localhost:%d", port)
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
			service, endpoint := startBlockStoreServiceStub(t)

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

			timeouts := <-service.readBlocksTimeouts
			require.Equal(t, testCase.expectedTimeout, timeouts.header)
			require.LessOrEqual(t, timeouts.deadline, testCase.expectedTimeout)
			require.Greater(
				t,
				timeouts.deadline,
				testCase.expectedTimeout-10*time.Second,
			)
		})
	}
}
