package nbs

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_grpc "github.com/ydb-platform/nbs/cloud/blockstore/public/api/grpc"
	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"google.golang.org/grpc"
)

////////////////////////////////////////////////////////////////////////////////

const testZoneID = "zone-a"

// TODO: (jkuradobery) add a mock for client unit tests instead of
// testing_client.go.
type blockStoreServiceMock struct {
	nbs_grpc.UnimplementedTBlockStoreServiceServer
	mock.Mock
	pingCount atomic.Int64
}

func (s *blockStoreServiceMock) Ping(
	ctx context.Context,
	req *protos.TPingRequest,
) (*protos.TPingResponse, error) {

	s.pingCount.Add(1)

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

func testGrpcClientTimeoutAppliesToSessionReads(
	t *testing.T,
	grpcClientTimeout *string,
	expectedTimeout time.Duration,
) {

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
			GrpcClientTimeout: grpcClientTimeout,
			// The retry budget must not cut the attempt's deadline.
			DurableClientTimeout: proto.String("1m"),
		},
		zones.NewPolicy(nil),
		nil, // deletionQueue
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
}

func TestDefaultGrpcClientTimeoutAppliesToSessionReads(t *testing.T) {
	testGrpcClientTimeoutAppliesToSessionReads(
		t,
		nil, // grpcClientTimeout
		30*time.Second,
	)
}

func TestConfiguredGrpcClientTimeoutAppliesToSessionReads(t *testing.T) {
	testGrpcClientTimeoutAppliesToSessionReads(
		t,
		proto.String("40s"),
		40*time.Second,
	)
}

////////////////////////////////////////////////////////////////////////////////

// Creates a factory for a mock of blockstore service and returns the mock.
// The factory doesn't send any requests.
func newFactoryForBlockStoreServiceMock(
	t *testing.T,
	discoveryClientUseRand2Balancing *bool,
) *blockStoreServiceMock {

	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	service, endpoint := startBlockStoreServiceMock(t)

	_, err := NewFactory(
		ctx,
		&nbs_config.ClientConfig{
			Zones: map[string]*nbs_config.Zone{
				testZoneID: {Endpoints: []string{endpoint}},
			},
			Insecure:                         proto.Bool(true),
			DiscoveryClientUseRand2Balancing: discoveryClientUseRand2Balancing,
		},
		zones.NewPolicy(nil),
		nil, // deletionQueue
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)
	require.NoError(t, err)

	return service
}

func TestDiscoveryClientUseRand2Balancing(t *testing.T) {
	service := newFactoryForBlockStoreServiceMock(t, proto.Bool(true))

	// Rand2 balancing pings the endpoints in the background, so the ping
	// comes without any request.
	for service.pingCount.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
}

func TestDiscoveryClientDoesNotUseRand2BalancingByDefault(t *testing.T) {
	service := newFactoryForBlockStoreServiceMock(
		t,
		nil, // discoveryClientUseRand2Balancing
	)

	require.Never(t, func() bool {
		return service.pingCount.Load() != 0
	}, 100*time.Millisecond, 10*time.Millisecond)
}

////////////////////////////////////////////////////////////////////////////////

// The factory does not give a client of a zone that is not available, even
// though the zone is still in the config of the client. The error tells
// whether the zone is permanently unavailable.
func TestFactoryDoesNotGiveClientOfNotAvailableZone(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	_, endpoint := startBlockStoreServiceMock(t)

	factory, err := NewFactory(
		ctx,
		&nbs_config.ClientConfig{
			Zones: map[string]*nbs_config.Zone{
				testZoneID: {Endpoints: []string{endpoint}},
				"zone-b":   {Endpoints: []string{endpoint}},
				"zone-u":   {Endpoints: []string{endpoint}},
			},
			Insecure: proto.Bool(true),
		},
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones:            []string{"zone-b"},
			UnavailableZones: []string{"zone-u"},
		}),
		nil, // deletionQueue
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)
	require.NoError(t, err)

	_, err = factory.GetClient(ctx, testZoneID)
	require.NoError(t, err)
	require.True(t, factory.HasClient(testZoneID))

	_, err = factory.GetClient(ctx, "zone-b")
	require.True(t, zones.IsDisabledError(err))
	require.False(t, factory.HasClient("zone-b"))

	_, err = factory.GetMultiZoneClient(testZoneID, "zone-b")
	require.True(t, zones.IsDisabledError(err))
	_, err = factory.GetMultiZoneClient("zone-b", testZoneID)
	require.True(t, zones.IsDisabledError(err))

	_, err = factory.GetClient(ctx, "zone-u")
	require.True(t, zones.IsUnavailableError(err))
	require.False(t, factory.HasClient("zone-u"))

	_, err = factory.GetMultiZoneClient(testZoneID, "zone-u")
	require.True(t, zones.IsUnavailableError(err))

	// The default zone is always an available one.
	for i := 0; i < 20; i++ {
		_, err = factory.GetClientFromDefaultZone(ctx)
		require.NoError(t, err)
	}
}

// The deleter of a disabled zone succeeds without calls to the zone. In an
// available zone the deleter works with the client of the zone.
func TestFactoryGetDeleter(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	// The service knows none of the deletion requests: a call would fail.
	_, endpoint := startBlockStoreServiceMock(t)

	factory, err := NewFactory(
		ctx,
		&nbs_config.ClientConfig{
			Zones: map[string]*nbs_config.Zone{
				testZoneID: {Endpoints: []string{endpoint}},
				"zone-b":   {Endpoints: []string{endpoint}},
			},
			Insecure: proto.Bool(true),
		},
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			// zone-c is already removed from the config of the client.
			Zones: []string{"zone-b", "zone-c"},
		}),
		nil, // deletionQueue
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)
	require.NoError(t, err)

	saveState := func() error { return nil }

	for _, zoneID := range []string{"zone-b", "zone-c"} {
		deleter, err := factory.GetDeleter(ctx, zoneID)
		require.NoError(t, err)

		require.NoError(t, deleter.Delete(ctx, "disk"))
		require.NoError(t, deleter.DeleteSync(ctx, "disk"))
		require.NoError(t, deleter.DeleteWithFillGeneration(ctx, "disk", 7))
		require.NoError(t, deleter.DeleteWithoutCopyFallback(ctx, "disk"))
		require.NoError(t, deleter.DeleteCheckpoint(ctx, "disk", "checkpoint"))
		require.NoError(t, deleter.DeletePlacementGroup(ctx, "group"))
		require.NoError(t, deleter.RemoveDisksFromPlacementGroup(
			ctx,
			saveState,
			"group",
			2, // placementPartitionIndex
			[]string{"disk"},
		))
		require.NoError(t, deleter.Unfreeze(ctx, saveState, "disk"))
	}

	deleter, err := factory.GetDeleter(ctx, testZoneID)
	require.NoError(t, err)
	require.IsType(t, &zoneDeleter{}, deleter)

	// A zone that is unknown and not disabled has no deleter.
	_, err = factory.GetDeleter(ctx, "zone-x")
	require.Error(t, err)
	require.False(t, zones.IsZoneError(err))
}

////////////////////////////////////////////////////////////////////////////////

type testDeletionQueue struct {
	zones.DeletionQueue
	entries []zones.DeletionEntry
	putErr  error
}

func (q *testDeletionQueue) Put(
	ctx context.Context,
	entry zones.DeletionEntry,
) error {

	if q.putErr != nil {
		return q.putErr
	}

	q.entries = append(q.entries, entry)
	return nil
}

func newFactoryWithUnavailableZone(
	t *testing.T,
	ctx context.Context,
	queue zones.DeletionQueue,
) Factory {

	// The service knows none of the deletion requests: a call would fail.
	_, endpoint := startBlockStoreServiceMock(t)

	factory, err := NewFactory(
		ctx,
		&nbs_config.ClientConfig{
			Zones: map[string]*nbs_config.Zone{
				testZoneID: {Endpoints: []string{endpoint}},
				"zone-u":   {Endpoints: []string{endpoint}},
			},
			Insecure: proto.Bool(true),
		},
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			UnavailableZones: []string{"zone-u"},
		}),
		queue,
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)
	require.NoError(t, err)

	return factory
}

// The deleter of a temporarily unavailable zone saves deletions to the
// deletion queue and succeeds without calls to the zone.
func TestFactoryGetDeleterInUnavailableZone(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	queue := &testDeletionQueue{}
	factory := newFactoryWithUnavailableZone(t, ctx, queue)
	saveState := func() error { return nil }

	deleter, err := factory.GetDeleter(ctx, "zone-u")
	require.NoError(t, err)

	require.NoError(t, deleter.Delete(ctx, "disk-1"))
	require.NoError(t, deleter.DeleteWithFillGeneration(ctx, "disk-2", 7))
	require.NoError(t, deleter.DeleteWithoutCopyFallback(ctx, "disk-3"))
	require.NoError(t, deleter.DeleteCheckpoint(ctx, "disk-1", "checkpoint"))
	require.NoError(t, deleter.DeletePlacementGroup(ctx, "group"))
	require.NoError(t, deleter.RemoveDisksFromPlacementGroup(
		ctx,
		saveState,
		"group",
		2, // placementPartitionIndex
		[]string{"disk-1", "disk-2"},
	))
	require.NoError(t, deleter.Unfreeze(ctx, saveState, "disk-1"))

	require.Equal(t, []zones.DeletionEntry{
		{ZoneID: "zone-u", Kind: zones.DeletionKindDisk, ID: "disk-1"},
		{
			ZoneID:  "zone-u",
			Kind:    zones.DeletionKindDisk,
			ID:      "disk-2",
			Payload: zones.DeletionPayload{FillGeneration: 7},
		},
		{
			ZoneID: "zone-u",
			Kind:   zones.DeletionKindDiskWithoutCopyFallback,
			ID:     "disk-3",
		},
		{
			ZoneID: "zone-u",
			Kind:   zones.DeletionKindCheckpoint,
			ID:     "disk-1/checkpoint",
			Payload: zones.DeletionPayload{
				ResourceID:   "disk-1",
				CheckpointID: "checkpoint",
			},
		},
		{ZoneID: "zone-u", Kind: zones.DeletionKindPlacementGroup, ID: "group"},
		{
			ZoneID: "zone-u",
			Kind:   zones.DeletionKindPlacementGroupMembership,
			ID:     "group/disk-1,disk-2",
			Payload: zones.DeletionPayload{
				ResourceID:              "group",
				PlacementPartitionIndex: 2,
				DisksToRemove:           []string{"disk-1", "disk-2"},
			},
		},
		{ZoneID: "zone-u", Kind: zones.DeletionKindDiskUnfreeze, ID: "disk-1"},
	}, queue.entries)

	// A synchronous deletion means that the disk is really deleted, so it is
	// not deferred: the task is interrupted and waits for the zone.
	queue.entries = nil
	err = deleter.DeleteSync(ctx, "disk-1")
	require.True(
		t,
		task_errors.Is(err, task_errors.NewInterruptExecutionError()),
		"%v",
		err,
	)
	require.Empty(t, queue.entries)
}

// A deletion does not succeed without being saved to the queue.
func TestFactoryGetDeleterInUnavailableZoneWithoutQueue(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)

	queue := &testDeletionQueue{putErr: fmt.Errorf("can't save")}
	deleter, err := newFactoryWithUnavailableZone(t, ctx, queue).
		GetDeleter(ctx, "zone-u")
	require.NoError(t, err)
	err = deleter.Delete(ctx, "disk")
	require.Error(t, err)
	require.True(t, task_errors.CanRetry(err), "%v", err)

	deleter, err = newFactoryWithUnavailableZone(t, ctx, nil /* queue */).
		GetDeleter(ctx, "zone-u")
	require.NoError(t, err)
	err = deleter.Delete(ctx, "disk")
	require.Error(t, err)
	require.False(t, task_errors.CanRetry(err), "%v", err)
}
