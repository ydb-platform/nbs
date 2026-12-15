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

// The transfer is bounded by the size of DstDisk: SrcDisk may be a default
// sized (4 TiB) base disk while an image sized base disk is being created
// from it.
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

	dstDiskSize, err := task.dstDiskSize(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(32<<30), dstDiskSize)
	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClient)
}
