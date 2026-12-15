package dataplane

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	nbs_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

// A request without MaxSizeBytes (e.g. the one from pools.CreateBaseDisk) is
// bounded by the size of DstDisk: the source may be a default sized (4 TB)
// base disk while an image sized base disk is being created from it.
func TestTransferFromDiskToDiskTaskBoundsTransferByDstDiskSize(t *testing.T) {
	ctx := newContext()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClient := nbs_mocks.NewClientMock()

	task := &transferFromDiskToDiskTask{
		nbsFactory: nbsFactory,
		request: &protos.TransferFromDiskToDiskRequest{
			SrcDisk: &types.Disk{ZoneId: "zone", DiskId: "src"},
			DstDisk: &types.Disk{ZoneId: "other", DiskId: "dst"},
		},
		state: &protos.TransferFromDiskToDiskTaskState{},
	}

	nbsFactory.On("GetClient", ctx, "other").Return(nbsClient, nil).Once()
	nbsClient.On("Describe", ctx, "dst").Return(nbs_client.DiskParams{
		BlockSize:   4096,
		BlocksCount: (32 << 30) / 4096,
	}, nil).Once()

	maxSizeBytes, err := task.maxSizeBytes(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(32<<30), maxSizeBytes)
	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClient)
}

func TestTransferFromDiskToDiskTaskUsesMaxSizeBytesFromRequest(t *testing.T) {
	ctx := newContext()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClient := nbs_mocks.NewClientMock()

	task := &transferFromDiskToDiskTask{
		nbsFactory: nbsFactory,
		request: &protos.TransferFromDiskToDiskRequest{
			SrcDisk:      &types.Disk{ZoneId: "zone", DiskId: "src"},
			DstDisk:      &types.Disk{ZoneId: "other", DiskId: "dst"},
			MaxSizeBytes: 93 << 30,
		},
		state: &protos.TransferFromDiskToDiskTaskState{},
	}

	maxSizeBytes, err := task.maxSizeBytes(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(93<<30), maxSizeBytes)
	// DstDisk should not be described.
	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClient)
}
