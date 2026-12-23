package collector

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

type memQueue struct {
	entries []zones.DeletionEntry
}

func (q *memQueue) Put(ctx context.Context, entry zones.DeletionEntry) error {
	q.entries = append(q.entries, entry)
	return nil
}

func (q *memQueue) List(
	ctx context.Context,
	excludedZones []string,
	limit uint64,
) ([]zones.DeletionEntry, error) {

	var res []zones.DeletionEntry
	for _, entry := range q.entries {
		excluded := false
		for _, zoneID := range excludedZones {
			excluded = excluded || zoneID == entry.ZoneID
		}

		if !excluded && uint64(len(res)) < limit {
			res = append(res, entry)
		}
	}

	return res, nil
}

func (q *memQueue) Remove(ctx context.Context, entry zones.DeletionEntry) error {
	for i, e := range q.entries {
		if e.ZoneID == entry.ZoneID && e.Kind == entry.Kind && e.ID == entry.ID {
			q.entries = append(q.entries[:i], q.entries[i+1:]...)
			return nil
		}
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func TestCollectDeletionQueue(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	errDelete := errors.New("delete failed")
	queue := &memQueue{}
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsDeleter := nbs_mocks.NewDeleterMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsDeleter := nfs_mocks.NewDeleterMock()
	resourceStorage := resources_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	entries := []zones.DeletionEntry{
		{ZoneID: "zone-a", Kind: zones.DeletionKindDisk, ID: "disk"},
		{
			ZoneID:  "zone-a",
			Kind:    zones.DeletionKindDisk,
			ID:      "filled-disk",
			Payload: zones.DeletionPayload{FillGeneration: 7},
		},
		{ZoneID: "zone-a", Kind: zones.DeletionKindDisk, ID: "recreated-disk"},
		{ZoneID: "zone-a", Kind: zones.DeletionKindDisk, ID: "failing-disk"},
		{
			ZoneID:  "zone-a",
			Kind:    zones.DeletionKindCheckpoint,
			ID:      "disk/cp",
			Payload: zones.DeletionPayload{ResourceID: "disk", CheckpointID: "cp"},
		},
		{
			ZoneID: "zone-a",
			Kind:   zones.DeletionKindPlacementGroupMembership,
			ID:     "group/disk",
			Payload: zones.DeletionPayload{
				ResourceID:              "group",
				PlacementPartitionIndex: 2,
				DisksToRemove:           []string{"disk"},
			},
		},
		{ZoneID: "zone-a", Kind: zones.DeletionKindFilesystem, ID: "fs"},
		{ZoneID: "zone-d", Kind: zones.DeletionKindDisk, ID: "disk-of-disabled-zone"},
		{ZoneID: "zone-u", Kind: zones.DeletionKindDisk, ID: "disk-of-unavailable-zone"},
	}
	for _, entry := range entries {
		require.NoError(t, queue.Put(ctx, entry))
	}

	task := &collectDeletionQueueTask{
		zonePolicy: zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones:            []string{"zone-d"},
			UnavailableZones: []string{"zone-u"},
		}),
		queue:           queue,
		nbsFactory:      nbsFactory,
		nfsFactory:      nfsFactory,
		resourceStorage: resourceStorage,
		limit:           100,
	}

	nbsFactory.On("GetDeleter", ctx, "zone-a").Return(nbsDeleter, nil)

	resourceStorage.On("GetDiskMeta", ctx, "disk").
		Return((*resources.DiskMeta)(nil), nil).Once()
	nbsDeleter.On("Delete", ctx, "disk").Return(nil).Once()

	resourceStorage.On("GetDiskMeta", ctx, "filled-disk").
		Return(&resources.DiskMeta{DeleteTaskID: "delete"}, nil).Once()
	nbsDeleter.On("DeleteWithFillGeneration", ctx, "filled-disk", uint64(7)).
		Return(nil).Once()

	// The disk was created again with the same ID: it must not be deleted.
	resourceStorage.On("GetDiskMeta", ctx, "recreated-disk").
		Return(&resources.DiskMeta{ID: "recreated-disk"}, nil).Once()

	resourceStorage.On("GetDiskMeta", ctx, "failing-disk").
		Return((*resources.DiskMeta)(nil), nil).Once()
	nbsDeleter.On("Delete", ctx, "failing-disk").Return(errDelete).Once()

	nbsDeleter.On("DeleteCheckpoint", ctx, "disk", "cp").Return(nil).Once()

	nbsDeleter.On(
		"RemoveDisksFromPlacementGroup",
		ctx,
		mock.Anything, // saveState
		"group",
		uint32(2),
		[]string{"disk"},
	).Return(nil).Once()

	resourceStorage.On("GetFilesystemMeta", ctx, "fs").
		Return((*resources.FilesystemMeta)(nil), nil).Once()
	nfsFactory.On("NewDeleter", ctx, "zone-a").Return(nfsDeleter, nil).Once()
	nfsDeleter.On("Delete", ctx, "fs", false).Return(nil).Once()
	nfsDeleter.On("Close").Return(nil).Once()

	err := task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(
		t,
		nbsFactory,
		nbsDeleter,
		nfsFactory,
		nfsDeleter,
		resourceStorage,
	)

	// The failed call and the call of the unavailable zone stay.
	require.Equal(t, []zones.DeletionEntry{
		{ZoneID: "zone-a", Kind: zones.DeletionKindDisk, ID: "failing-disk"},
		{ZoneID: "zone-u", Kind: zones.DeletionKindDisk, ID: "disk-of-unavailable-zone"},
	}, queue.entries)
}
