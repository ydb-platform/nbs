package zones

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func newContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
}

func requireZoneError(t *testing.T, err error, state State) {
	actual, ok := ZoneErrorState(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, state, actual)
}

////////////////////////////////////////////////////////////////////////////////

func TestNBSFactory(t *testing.T) {
	ctx := newContext()
	underlying := nbs_mocks.NewFactoryMock()
	underlying.Test(t)
	defer underlying.AssertExpectations(t)

	client := nbs_mocks.NewClientMock()
	factory := NewNBSFactory(underlying, newPolicy("zone-b"), nil)

	// The disabled zone does not reach the underlying factory, even if the
	// client config does not know it.
	_, err := factory.GetClient(ctx, "zone-b")
	requireZoneError(t, err, Disabled)

	underlying.On("GetClient", ctx, "zone-a").Return(client, nil).Once()
	actual, err := factory.GetClient(ctx, "zone-a")
	require.NoError(t, err)
	require.Same(t, client, actual)

	// Unknown zones that are not disabled keep the underlying error.
	underlying.On("GetClient", ctx, "zone-x").
		Return(nil, assertError{}).Once()
	_, err = factory.GetClient(ctx, "zone-x")
	require.ErrorIs(t, err, assertError{})
	require.False(t, IsZoneError(err))

	underlying.On("GetZones").Return([]string{"zone-a", "zone-b"})
	require.Equal(t, []string{"zone-a"}, factory.GetZones())

	require.False(t, factory.HasClient("zone-b"))
	underlying.On("HasClient", "zone-a").Return(true).Once()
	require.True(t, factory.HasClient("zone-a"))

	underlying.On("GetClient", ctx, "zone-a").Return(client, nil).Once()
	actual, err = factory.GetClientFromDefaultZone(ctx)
	require.NoError(t, err)
	require.Same(t, client, actual)

	_, err = factory.GetMultiZoneClient("zone-a", "zone-b")
	requireZoneError(t, err, Disabled)
	_, err = factory.GetMultiZoneClient("zone-b", "zone-a")
	requireZoneError(t, err, Disabled)
}

func TestNBSFactoryWithoutAvailableZones(t *testing.T) {
	underlying := nbs_mocks.NewFactoryMock()
	underlying.On("GetZones").Return([]string{"zone-b"})

	factory := NewNBSFactory(underlying, newPolicy("zone-b"), nil)

	_, err := factory.GetClientFromDefaultZone(newContext())
	require.Error(t, err)
}

func TestNBSFactoryWithEmptyPolicy(t *testing.T) {
	ctx := newContext()
	underlying := nbs_mocks.NewFactoryMock()
	underlying.Test(t)
	defer underlying.AssertExpectations(t)

	client := nbs_mocks.NewClientMock()
	factory := NewNBSFactory(underlying, NewPolicy(nil), nil)

	underlying.On("GetClient", ctx, "zone-b").Return(client, nil).Once()
	actual, err := factory.GetClient(ctx, "zone-b")
	require.NoError(t, err)
	require.Same(t, client, actual)

	underlying.On("GetMultiZoneClient", "zone-a", "zone-b").
		Return(nil, nil).Once()
	_, err = factory.GetMultiZoneClient("zone-a", "zone-b")
	require.NoError(t, err)
}

func TestNFSFactory(t *testing.T) {
	ctx := newContext()
	underlying := nfs_mocks.NewFactoryMock()
	underlying.Test(t)
	defer underlying.AssertExpectations(t)

	factory := NewNFSFactory(underlying, newPolicy("zone-b"), nil)

	_, err := factory.NewClient(ctx, "zone-b")
	requireZoneError(t, err, Disabled)

	underlying.On("NewClient", ctx, "zone-a").Return(nil, assertError{}).Once()
	_, err = factory.NewClient(ctx, "zone-a")
	require.ErrorIs(t, err, assertError{})

	underlying.On("GetZones").Return([]string{"zone-b", "zone-a"})
	require.Equal(t, []string{"zone-a"}, factory.GetZones())

	underlying.On("NewClient", ctx, "zone-a").Return(nil, assertError{}).Once()
	_, err = factory.NewClientFromDefaultZone(ctx)
	require.ErrorIs(t, err, assertError{})
}

func TestFactoriesInUnavailableZone(t *testing.T) {
	ctx := newContext()
	policy := newPolicyWithUnavailable([]string{"zone-u"})

	nbsUnderlying := nbs_mocks.NewFactoryMock()
	nbsUnderlying.On("GetZones").Return([]string{"zone-a", "zone-u"})
	nbsFactory := NewNBSFactory(nbsUnderlying, policy, nil)

	_, err := nbsFactory.GetClient(ctx, "zone-u")
	requireZoneError(t, err, Unavailable)
	require.Equal(t, []string{"zone-a"}, nbsFactory.GetZones())
	require.False(t, nbsFactory.HasClient("zone-u"))

	nfsFactory := NewNFSFactory(nfs_mocks.NewFactoryMock(), policy, nil)
	_, err = nfsFactory.NewClient(ctx, "zone-u")
	requireZoneError(t, err, Unavailable)
}
