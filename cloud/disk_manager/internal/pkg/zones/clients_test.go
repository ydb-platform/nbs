package zones

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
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

var contextType = reflect.TypeOf((*context.Context)(nil)).Elem()
var errorType = reflect.TypeOf((*error)(nil)).Elem()

// Calls every method of iface on client with zero arguments and checks that
// releasing methods succeed and all other methods fail with a zone error.
func checkStubClient(
	t *testing.T,
	iface reflect.Type,
	client interface{},
	releasing map[string]bool,
	noError map[string]bool,
) {

	value := reflect.ValueOf(client)
	for i := 0; i < iface.NumMethod(); i++ {
		name := iface.Method(i).Name
		method := value.MethodByName(name)

		t.Run(name, func(t *testing.T) {
			args := make([]reflect.Value, method.Type().NumIn())
			for j := range args {
				argType := method.Type().In(j)
				if argType == contextType {
					args[j] = reflect.ValueOf(newContext())
				} else {
					args[j] = reflect.Zero(argType)
				}
			}

			out := method.Call(args)
			last := out[len(out)-1]
			if last.Type() != errorType {
				require.True(t, noError[name], "unexpected method without error")
				return
			}

			err, _ := last.Interface().(error)
			if releasing[name] || noError[name] {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.True(t, IsZoneError(err), "%v", err)
			}
		})
	}
}

func TestNBSStubClient(t *testing.T) {
	client := &nbsClient{zoneID: "zone-b", state: Disabled}

	checkStubClient(
		t,
		reflect.TypeOf((*nbs.Client)(nil)).Elem(),
		client,
		map[string]bool{
			"Delete":                        true,
			"DeleteSync":                    true,
			"DeleteWithFillGeneration":      true,
			"DeleteCheckpoint":              true,
			"DeleteCheckpointData":          true,
			"DeletePlacementGroup":          true,
			"AlterPlacementGroupMembership": true,
			"Unfreeze":                      true,
		},
		map[string]bool{
			"ZoneID":             true,
			"GetClusterCapacity": true,
		},
	)

	require.Equal(t, "zone-b", client.ZoneID())

	err := client.AlterPlacementGroupMembership(
		newContext(),
		func() error { return nil },
		"group",
		0, // placementPartitionIndex
		[]string{"disk-1"},
		nil, // disksToRemove
	)
	require.True(t, IsZoneError(err))
}

func TestNFSStubClient(t *testing.T) {
	client := &nfsClient{zoneID: "zone-b", state: Disabled}

	checkStubClient(
		t,
		reflect.TypeOf((*nfs.Client)(nil)).Elem(),
		client,
		map[string]bool{
			"Delete":            true,
			"DestroyCheckpoint": true,
			"UnfreezeTablet":    true,
		},
		map[string]bool{
			"Close":  true,
			"ZoneID": true,
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func TestNBSFactory(t *testing.T) {
	ctx := newContext()
	underlying := nbs_mocks.NewFactoryMock()
	underlying.Test(t)
	defer underlying.AssertExpectations(t)

	client := nbs_mocks.NewClientMock()
	factory := NewNBSFactory(underlying, newPolicy("zone-b"))

	// The disabled zone does not reach the underlying factory, even if the
	// client config does not know it.
	stub, err := factory.GetClient(ctx, "zone-b")
	require.NoError(t, err)
	require.Equal(t, "zone-b", stub.ZoneID())
	require.NoError(t, stub.Delete(ctx, "disk"))

	underlying.On("GetClient", ctx, "zone-a").Return(client, nil).Once()
	actual, err := factory.GetClient(ctx, "zone-a")
	require.NoError(t, err)
	require.Same(t, client, actual)

	// Unknown zones that are not disabled keep the underlying error.
	underlying.On("GetClient", ctx, "zone-x").
		Return(nil, assertError{}).Once()
	_, err = factory.GetClient(ctx, "zone-x")
	require.ErrorIs(t, err, assertError{})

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
	require.True(t, IsZoneError(err))
	_, err = factory.GetMultiZoneClient("zone-b", "zone-a")
	require.True(t, IsZoneError(err))
}

func TestNBSFactoryWithoutAvailableZones(t *testing.T) {
	underlying := nbs_mocks.NewFactoryMock()
	underlying.On("GetZones").Return([]string{"zone-b"})

	factory := NewNBSFactory(underlying, newPolicy("zone-b"))

	_, err := factory.GetClientFromDefaultZone(newContext())
	require.Error(t, err)
}

func TestNBSFactoryWithEmptyPolicy(t *testing.T) {
	ctx := newContext()
	underlying := nbs_mocks.NewFactoryMock()
	underlying.Test(t)
	defer underlying.AssertExpectations(t)

	client := nbs_mocks.NewClientMock()
	factory := NewNBSFactory(underlying, NewPolicy(nil))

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

	factory := NewNFSFactory(underlying, newPolicy("zone-b"))

	stub, err := factory.NewClient(ctx, "zone-b")
	require.NoError(t, err)
	require.Equal(t, "zone-b", stub.ZoneID())
	require.NoError(t, stub.Delete(ctx, "filesystem", false))

	underlying.On("NewClient", ctx, "zone-a").Return(nil, assertError{}).Once()
	_, err = factory.NewClient(ctx, "zone-a")
	require.ErrorIs(t, err, assertError{})

	underlying.On("GetZones").Return([]string{"zone-b", "zone-a"})
	require.Equal(t, []string{"zone-a"}, factory.GetZones())

	underlying.On("NewClient", ctx, "zone-a").Return(nil, assertError{}).Once()
	_, err = factory.NewClientFromDefaultZone(ctx)
	require.ErrorIs(t, err, assertError{})
}
