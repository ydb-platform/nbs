package zones

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type nbsDeletion struct {
	name string
	// Deletes a resource of the given zone.
	delete func(ctx context.Context, factory nbs.Factory, zoneID string) error
	// Sets the client call expected in an available zone.
	expect func(ctx context.Context, client *nbs_mocks.ClientMock)
}

func nbsDeletions() []nbsDeletion {
	saveState := func() error { return nil }

	return []nbsDeletion{
		{
			name: "DeleteDisk",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return DeleteDisk(ctx, f, zoneID, "disk")
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("Delete", ctx, "disk").Return(nil).Once()
			},
		},
		{
			name: "DeleteDiskSync",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return DeleteDiskSync(ctx, f, zoneID, "disk")
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("DeleteSync", ctx, "disk").Return(nil).Once()
			},
		},
		{
			name: "DeleteDiskWithFillGeneration",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return DeleteDiskWithFillGeneration(ctx, f, zoneID, "disk", 7)
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("DeleteWithFillGeneration", ctx, "disk", uint64(7)).
					Return(nil).Once()
			},
		},
		{
			name: "DeleteCheckpoint",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return DeleteCheckpoint(ctx, f, zoneID, "disk", "checkpoint")
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("DeleteCheckpoint", ctx, "disk", "checkpoint").
					Return(nil).Once()
			},
		},
		{
			name: "DeletePlacementGroup",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return DeletePlacementGroup(ctx, f, zoneID, "group")
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("DeletePlacementGroup", ctx, "group").Return(nil).Once()
			},
		},
		{
			name: "AlterPlacementGroupMembership",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return AlterPlacementGroupMembership(
					ctx,
					f,
					saveState,
					zoneID,
					"group",
					2,   // placementPartitionIndex
					nil, // disksToAdd
					[]string{"disk"},
				)
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On(
					"AlterPlacementGroupMembership",
					ctx,
					mock.Anything, // saveState
					"group",
					uint32(2),
					[]string(nil),
					[]string{"disk"},
				).Return(nil).Once()
			},
		},
		{
			name: "RebaseOverlayDisk",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return RebaseOverlayDisk(ctx, f, saveState, zoneID, "disk", "base", "target")
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("Rebase", ctx, mock.Anything, "disk", "base", "target").
					Return(nil).Once()
			},
		},
		{
			name: "UnfreezeDisk",
			delete: func(ctx context.Context, f nbs.Factory, zoneID string) error {
				return UnfreezeDisk(ctx, f, saveState, zoneID, "disk")
			},
			expect: func(ctx context.Context, c *nbs_mocks.ClientMock) {
				c.On("Unfreeze", ctx, mock.Anything, "disk").Return(nil).Once()
			},
		},
	}
}

// In an available zone a deletion is the plain client call.
func TestDeletionInAvailableZone(t *testing.T) {
	for _, deletion := range nbsDeletions() {
		t.Run(deletion.name, func(t *testing.T) {
			ctx := newContext()
			underlying := nbs_mocks.NewFactoryMock()
			client := nbs_mocks.NewClientMock()
			factory := NewNBSFactory(underlying, newPolicy("zone-b"), nil)

			underlying.On("GetClient", ctx, "zone-a").Return(client, nil).Once()
			deletion.expect(ctx, client)

			require.NoError(t, deletion.delete(ctx, factory, "zone-a"))
			mock.AssertExpectationsForObjects(t, underlying, client)
		})
	}
}

// In a disabled zone a deletion succeeds without any calls.
func TestDeletionInDisabledZone(t *testing.T) {
	for _, deletion := range nbsDeletions() {
		t.Run(deletion.name, func(t *testing.T) {
			ctx := newContext()
			underlying := nbs_mocks.NewFactoryMock()
			factory := NewNBSFactory(underlying, newPolicy("zone-b"), nil)

			require.NoError(t, deletion.delete(ctx, factory, "zone-b"))
			mock.AssertExpectationsForObjects(t, underlying)
		})
	}
}

// Errors that are not caused by the zone state are returned as is.
func TestDeletionReturnsErrors(t *testing.T) {
	for _, deletion := range nbsDeletions() {
		t.Run(deletion.name, func(t *testing.T) {
			ctx := newContext()
			underlying := nbs_mocks.NewFactoryMock()
			factory := NewNBSFactory(underlying, newPolicy("zone-b"), nil)

			underlying.On("GetClient", ctx, "zone-x").
				Return(nil, assertError{}).Once()

			err := deletion.delete(ctx, factory, "zone-x")
			require.ErrorIs(t, err, assertError{})
		})
	}
}

func TestDeleteFilesystem(t *testing.T) {
	ctx := newContext()
	underlying := nfs_mocks.NewFactoryMock()
	client := nfs_mocks.NewClientMock()
	factory := NewNFSFactory(underlying, newPolicy("zone-b"), nil)

	underlying.On("NewClient", ctx, "zone-a").Return(client, nil).Once()
	client.On("Delete", ctx, "filesystem", false).Return(nil).Once()
	client.On("Close").Return(nil).Once()
	require.NoError(t, DeleteFilesystem(ctx, factory, "zone-a", "filesystem"))

	require.NoError(t, DeleteFilesystem(ctx, factory, "zone-b", "filesystem"))

	underlying.On("NewClient", ctx, "zone-x").Return(nil, assertError{}).Once()
	err := DeleteFilesystem(ctx, factory, "zone-x", "filesystem")
	require.ErrorIs(t, err, assertError{})

	mock.AssertExpectationsForObjects(t, underlying, client)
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

// In a temporarily unavailable zone a deletion is queued and succeeds without
// calls to the zone.
func TestDeletionInUnavailableZone(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	nbsUnderlying := nbs_mocks.NewFactoryMock()
	nfsUnderlying := nfs_mocks.NewFactoryMock()
	policy := newPolicyWithUnavailable([]string{"zone-u"})
	nbsFactory := NewNBSFactory(nbsUnderlying, policy, queue)
	nfsFactory := NewNFSFactory(nfsUnderlying, policy, queue)
	saveState := func() error { return nil }

	require.NoError(t, DeleteDisk(ctx, nbsFactory, "zone-u", "disk-1"))
	require.NoError(t, DeleteDiskWithFillGeneration(ctx, nbsFactory, "zone-u", "disk-2", 7))
	require.NoError(t, DeleteCheckpoint(ctx, nbsFactory, "zone-u", "disk-1", "cp"))
	require.NoError(t, DeletePlacementGroup(ctx, nbsFactory, "zone-u", "group"))
	require.NoError(t, AlterPlacementGroupMembership(
		ctx,
		nbsFactory,
		saveState,
		"zone-u",
		"group",
		2,   // placementPartitionIndex
		nil, // disksToAdd
		[]string{"disk-1", "disk-2"},
	))
	require.NoError(t, UnfreezeDisk(ctx, nbsFactory, saveState, "zone-u", "disk-1"))
	require.NoError(t, DeleteFilesystem(ctx, nfsFactory, "zone-u", "fs"))
	// The same deletion is queued once.
	require.NoError(t, DeleteDisk(ctx, nbsFactory, "zone-u", "disk-1"))

	require.Equal(t, []DeletionEntry{
		{ZoneID: "zone-u", Kind: DeletionKindDisk, ID: "disk-1"},
		{
			ZoneID:  "zone-u",
			Kind:    DeletionKindDisk,
			ID:      "disk-2",
			Payload: DeletionPayload{FillGeneration: 7},
		},
		{
			ZoneID:  "zone-u",
			Kind:    DeletionKindCheckpoint,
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
		{ZoneID: "zone-u", Kind: DeletionKindFilesystem, ID: "fs"},
	}, queue.entries)
	mock.AssertExpectationsForObjects(t, nbsUnderlying, nfsUnderlying)
}

// A synchronous deletion means that the disk is really deleted, so in a
// temporarily unavailable zone it waits for the zone instead of being queued.
func TestSyncDeletionInUnavailableZone(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	factory := NewNBSFactory(
		nbs_mocks.NewFactoryMock(),
		newPolicyWithUnavailable([]string{"zone-u"}),
		queue,
	)

	err := DeleteDiskSync(ctx, factory, "zone-u", "disk")
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()), "%v", err)
	require.Empty(t, queue.entries)
}

// The overlay disk of a temporarily unavailable zone comes back with the
// zone, so its rebase waits for that.
func TestRebaseInUnavailableZone(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	factory := NewNBSFactory(
		nbs_mocks.NewFactoryMock(),
		newPolicyWithUnavailable([]string{"zone-u"}),
		queue,
	)

	err := RebaseOverlayDisk(
		ctx,
		factory,
		func() error { return nil },
		"zone-u",
		"disk",
		"base",
		"target",
	)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()), "%v", err)
	require.Empty(t, queue.entries)
}

// A deletion never succeeds without being saved to the queue.
func TestDeletionInUnavailableZoneQueueFailure(t *testing.T) {
	ctx := newContext()
	policy := newPolicyWithUnavailable([]string{"zone-u"})

	failing := NewNBSFactory(
		nbs_mocks.NewFactoryMock(),
		policy,
		&memQueue{putErr: assertError{}},
	)
	err := DeleteDisk(ctx, failing, "zone-u", "disk")
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyRetriableError()), "%v", err)

	withoutQueue := NewNBSFactory(nbs_mocks.NewFactoryMock(), policy, nil)
	err = DeleteDisk(ctx, withoutQueue, "zone-u", "disk")
	require.Error(t, err)
	require.True(t, IsZoneError(err), "%v", err)
}

// Addition of disks to a placement group is not a deletion: it works only in
// an available zone.
func TestAdditionToPlacementGroup(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	underlying := nbs_mocks.NewFactoryMock()
	client := nbs_mocks.NewClientMock()
	factory := NewNBSFactory(
		underlying,
		newPolicyWithUnavailable([]string{"zone-u"}, "zone-d"),
		queue,
	)
	alter := func(zoneID string) error {
		return AlterPlacementGroupMembership(
			ctx,
			factory,
			func() error { return nil },
			zoneID,
			"group",
			2, // placementPartitionIndex
			[]string{"added"},
			[]string{"removed"},
		)
	}

	underlying.On("GetClient", ctx, "zone-a").Return(client, nil).Once()
	client.On(
		"AlterPlacementGroupMembership",
		ctx,
		mock.Anything, // saveState
		"group",
		uint32(2),
		[]string{"added"},
		[]string{"removed"},
	).Return(nil).Once()
	require.NoError(t, alter("zone-a"))

	requireZoneError(t, alter("zone-d"), Disabled)
	requireZoneError(t, alter("zone-u"), Unavailable)
	require.Empty(t, queue.entries)
	mock.AssertExpectationsForObjects(t, underlying, client)
}
