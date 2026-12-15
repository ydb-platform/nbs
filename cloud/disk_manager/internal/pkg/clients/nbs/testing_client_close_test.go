package nbs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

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
