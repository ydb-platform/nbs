package zones

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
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
			factory := NewNBSFactory(underlying, newPolicy("zone-b"))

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
			factory := NewNBSFactory(underlying, newPolicy("zone-b"))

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
			factory := NewNBSFactory(underlying, newPolicy("zone-b"))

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
	factory := NewNFSFactory(underlying, newPolicy("zone-b"))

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

// Addition of disks to a placement group is not a deletion: it works only in
// an available zone.
func TestAdditionToPlacementGroup(t *testing.T) {
	ctx := newContext()
	underlying := nbs_mocks.NewFactoryMock()
	client := nbs_mocks.NewClientMock()
	factory := NewNBSFactory(underlying, newPolicy("zone-b"))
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

	require.True(t, IsZoneError(alter("zone-b")))
	mock.AssertExpectationsForObjects(t, underlying, client)
}
