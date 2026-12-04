package zones

import (
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	pools_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestCollectDeletionQueue(t *testing.T) {
	ctx := newContext()
	queue := &memQueue{}
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClient := nbs_mocks.NewClientMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()
	resourceStorage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	retireRequest := &pools_protos.RetireBaseDisksRequest{
		ImageId: "image",
		ZoneId:  "zone-a",
	}
	retireRequestBytes, err := proto.Marshal(retireRequest)
	require.NoError(t, err)

	entries := []DeletionEntry{
		{ZoneID: "zone-a", Kind: DeletionKindDisk, ID: "disk"},
		{
			ZoneID:  "zone-a",
			Kind:    DeletionKindDisk,
			ID:      "filled-disk",
			Payload: DeletionPayload{FillGeneration: 7},
		},
		{ZoneID: "zone-a", Kind: DeletionKindDisk, ID: "recreated-disk"},
		{ZoneID: "zone-a", Kind: DeletionKindDisk, ID: "failing-disk"},
		{
			ZoneID:  "zone-a",
			Kind:    DeletionKindCheckpoint,
			ID:      "disk/cp",
			Payload: DeletionPayload{ResourceID: "disk", CheckpointID: "cp"},
		},
		{
			ZoneID: "zone-a",
			Kind:   DeletionKindPlacementGroupMembership,
			ID:     "group/disk",
			Payload: DeletionPayload{
				ResourceID:              "group",
				PlacementPartitionIndex: 2,
				DisksToRemove:           []string{"disk"},
			},
		},
		{ZoneID: "zone-a", Kind: DeletionKindFilesystem, ID: "fs"},
		{
			ZoneID:  "zone-a",
			Kind:    DeletionKindRetireBaseDisks,
			ID:      "image",
			Payload: DeletionPayload{Request: retireRequestBytes},
		},
		{ZoneID: "zone-d", Kind: DeletionKindDisk, ID: "disk-of-disabled-zone"},
		{ZoneID: "zone-u", Kind: DeletionKindDisk, ID: "disk-of-unavailable-zone"},
	}
	for _, entry := range entries {
		require.NoError(t, queue.Put(ctx, entry))
	}

	task := &collectDeletionQueueTask{
		policy:          newPolicyWithUnavailable([]string{"zone-u"}, "zone-d"),
		queue:           queue,
		nbsFactory:      nbsFactory,
		nfsFactory:      nfsFactory,
		resourceStorage: resourceStorage,
		scheduler:       scheduler,
		limit:           100,
	}

	nbsFactory.On("GetClient", ctx, "zone-a").Return(nbsClient, nil)

	resourceStorage.On("GetDiskMeta", ctx, "disk").
		Return((*resources.DiskMeta)(nil), nil).Once()
	nbsClient.On("Delete", ctx, "disk").Return(nil).Once()

	resourceStorage.On("GetDiskMeta", ctx, "filled-disk").
		Return(&resources.DiskMeta{DeleteTaskID: "delete"}, nil).Once()
	nbsClient.On("DeleteWithFillGeneration", ctx, "filled-disk", uint64(7)).
		Return(nil).Once()

	// The disk was created again with the same ID: it must not be deleted.
	resourceStorage.On("GetDiskMeta", ctx, "recreated-disk").
		Return(&resources.DiskMeta{ID: "recreated-disk"}, nil).Once()

	resourceStorage.On("GetDiskMeta", ctx, "failing-disk").
		Return((*resources.DiskMeta)(nil), nil).Once()
	nbsClient.On("Delete", ctx, "failing-disk").Return(assertError{}).Once()

	nbsClient.On("DeleteCheckpoint", ctx, "disk", "cp").Return(nil).Once()

	nbsClient.On(
		"AlterPlacementGroupMembership",
		ctx,
		mock.Anything, // saveState
		"group",
		uint32(2),
		[]string(nil),
		[]string{"disk"},
	).Return(nil).Once()

	resourceStorage.On("GetFilesystemMeta", ctx, "fs").
		Return((*resources.FilesystemMeta)(nil), nil).Once()
	nfsFactory.On("NewClient", ctx, "zone-a").Return(nfsClient, nil).Once()
	nfsClient.On("Delete", ctx, "fs", false).Return(nil).Once()
	nfsClient.On("Close").Return(nil).Once()

	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"pools.RetireBaseDisks",
		"",
		mock.MatchedBy(func(request proto.Message) bool {
			return proto.Equal(request, retireRequest)
		}),
	).Return("retire", nil).Once()

	err = task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(
		t,
		nbsFactory,
		nbsClient,
		nfsFactory,
		nfsClient,
		resourceStorage,
		scheduler,
	)

	// The failed call and the call of the unavailable zone stay.
	require.Equal(t, []DeletionEntry{
		{ZoneID: "zone-a", Kind: DeletionKindDisk, ID: "failing-disk"},
		{ZoneID: "zone-u", Kind: DeletionKindDisk, ID: "disk-of-unavailable-zone"},
	}, queue.entries)
}
