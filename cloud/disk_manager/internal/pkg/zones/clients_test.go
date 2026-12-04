package zones

import (
	"context"
	"reflect"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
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
	factory := NewNBSFactory(underlying, newPolicy("zone-b"), nil)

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

////////////////////////////////////////////////////////////////////////////////

type memQueue struct {
	mutex   sync.Mutex
	entries []DeletionEntry
	putErr  error
}

func (q *memQueue) Put(ctx context.Context, entry DeletionEntry) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	if q.putErr != nil {
		return q.putErr
	}

	for i, e := range q.entries {
		if e.ZoneID == entry.ZoneID && e.Kind == entry.Kind && e.ID == entry.ID {
			q.entries[i] = entry
			return nil
		}
	}

	q.entries = append(q.entries, entry)
	return nil
}

func (q *memQueue) List(
	ctx context.Context,
	excludedZones []string,
	limit uint64,
) ([]DeletionEntry, error) {

	q.mutex.Lock()
	defer q.mutex.Unlock()

	excluded := make(map[string]bool)
	for _, zoneID := range excludedZones {
		excluded[zoneID] = true
	}

	var res []DeletionEntry
	for _, e := range q.entries {
		if !excluded[e.ZoneID] && uint64(len(res)) < limit {
			res = append(res, e)
		}
	}

	return res, nil
}

func (q *memQueue) Remove(ctx context.Context, entry DeletionEntry) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	for i, e := range q.entries {
		if e.ZoneID == entry.ZoneID && e.Kind == entry.Kind && e.ID == entry.ID {
			q.entries = append(q.entries[:i], q.entries[i+1:]...)
			return nil
		}
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func TestNBSStubClientInUnavailableZone(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	client := &nbsClient{zoneID: "zone-u", state: Unavailable, queue: queue}
	noSaveState := func() error { return nil }

	require.NoError(t, client.Delete(ctx, "disk-1"))
	require.NoError(t, client.DeleteSync(ctx, "disk-2"))
	require.NoError(t, client.DeleteWithFillGeneration(ctx, "disk-3", 7))
	require.NoError(t, client.DeleteCheckpoint(ctx, "disk-1", "cp"))
	require.NoError(t, client.DeleteCheckpointData(ctx, "disk-1", "cp"))
	require.NoError(t, client.DeletePlacementGroup(ctx, "group"))
	require.NoError(t, client.AlterPlacementGroupMembership(
		ctx,
		noSaveState,
		"group",
		2, // placementPartitionIndex
		nil,
		[]string{"disk-1", "disk-2"},
	))
	require.NoError(t, client.Unfreeze(ctx, noSaveState, "disk-1"))

	require.Equal(t, []DeletionEntry{
		{ZoneID: "zone-u", Kind: DeletionKindDisk, ID: "disk-1"},
		{ZoneID: "zone-u", Kind: DeletionKindDisk, ID: "disk-2"},
		{
			ZoneID:  "zone-u",
			Kind:    DeletionKindDisk,
			ID:      "disk-3",
			Payload: DeletionPayload{FillGeneration: 7},
		},
		{
			ZoneID:  "zone-u",
			Kind:    DeletionKindCheckpoint,
			ID:      "disk-1/cp",
			Payload: DeletionPayload{ResourceID: "disk-1", CheckpointID: "cp"},
		},
		{
			ZoneID:  "zone-u",
			Kind:    DeletionKindCheckpointData,
			ID:      "disk-1/cp",
			Payload: DeletionPayload{ResourceID: "disk-1", CheckpointID: "cp"},
		},
		{ZoneID: "zone-u", Kind: DeletionKindPlacementGroup, ID: "group"},
		{
			ZoneID: "zone-u",
			Kind:   DeletionKindPlacementGroupMembership,
			ID:     "group/disk-1,disk-2",
			Payload: DeletionPayload{
				ResourceID:              "group",
				PlacementPartitionIndex: 2,
				DisksToRemove:           []string{"disk-1", "disk-2"},
			},
		},
		{ZoneID: "zone-u", Kind: DeletionKindDiskUnfreeze, ID: "disk-1"},
	}, queue.entries)

	// Creation fails right away with the state of the zone.
	err := client.Create(ctx, nbs.CreateDiskParams{})
	state, ok := ZoneErrorState(err)
	require.True(t, ok)
	require.Equal(t, Unavailable, state)
}

func TestNFSStubClientInUnavailableZone(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	client := &nfsClient{zoneID: "zone-u", state: Unavailable, queue: queue}

	require.NoError(t, client.Delete(ctx, "fs", false))
	require.NoError(t, client.DestroyCheckpoint(ctx, "fs", "cp"))
	require.NoError(t, client.UnfreezeTablet(ctx, "fs"))

	require.Equal(t, []DeletionEntry{
		{ZoneID: "zone-u", Kind: DeletionKindFilesystem, ID: "fs"},
		{
			ZoneID:  "zone-u",
			Kind:    DeletionKindFilesystemCheckpoint,
			ID:      "fs/cp",
			Payload: DeletionPayload{ResourceID: "fs", CheckpointID: "cp"},
		},
		{ZoneID: "zone-u", Kind: DeletionKindFilesystemUnfreeze, ID: "fs"},
	}, queue.entries)
}

// A deferred call never succeeds without being saved.
func TestStubClientQueueFailure(t *testing.T) {
	ctx := newContext()

	failing := &nbsClient{
		zoneID: "zone-u",
		state:  Unavailable,
		queue:  &memQueue{putErr: assertError{}},
	}
	err := failing.Delete(ctx, "disk")
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyRetriableError()), "%v", err)

	withoutQueue := &nbsClient{zoneID: "zone-u", state: Unavailable}
	require.Error(t, withoutQueue.Delete(ctx, "disk"))

	// Disabled zones do not need the queue.
	disabled := &nbsClient{zoneID: "zone-d", state: Disabled}
	require.NoError(t, disabled.Delete(ctx, "disk"))
}

func TestNBSFactoryPassesQueueToStub(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	factory := NewNBSFactory(
		nbs_mocks.NewFactoryMock(),
		newPolicyWithUnavailable([]string{"zone-u"}),
		queue,
	)

	client, err := factory.GetClient(ctx, "zone-u")
	require.NoError(t, err)
	require.NoError(t, client.Delete(ctx, "disk"))
	require.Len(t, queue.entries, 1)
}
