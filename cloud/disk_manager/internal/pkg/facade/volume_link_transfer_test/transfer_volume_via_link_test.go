package volume_link_transfer_test

import (
	"testing"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
)

////////////////////////////////////////////////////////////////////////////////

const defaultZoneID = "zone-a"

////////////////////////////////////////////////////////////////////////////////

func TestTransferRPCReturnsSameOperation(t *testing.T) {
	ctx := testcommon.NewContext()
	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	// Create a managed logical disk to transfer.
	diskID := testcommon.ReplaceUnacceptableSymbolsFromResourceID(t)
	created, err := client.CreateDisk(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateDiskRequest{
			Src:    &disk_manager.CreateDiskRequest_SrcEmpty{SrcEmpty: &empty.Empty{}},
			Size:   4096,
			Kind:   disk_manager.DiskKind_DISK_KIND_SSD,
			DiskId: &disk_manager.DiskId{ZoneId: defaultZoneID, DiskId: diskID},
		},
	)
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, created.Id))
	defer testcommon.DeleteDisk(t, ctx, client, diskID)

	reqCtx := testcommon.GetRequestContext(t, ctx)
	request := &disk_manager.TransferVolumeViaLinkRequest{
		SrcDiskId: diskID,
		ZoneId:    defaultZoneID,
		DstCellId: "unknown-cell",
	}

	operation, err := client.TransferVolumeViaLink(reqCtx, request)
	require.NoError(t, err)
	require.NotEmpty(t, operation.Id)
	require.Equal(
		t,
		"type.googleapis.com/cloud.disk_manager.TransferVolumeViaLinkMetadata",
		operation.GetMetadata().GetTypeUrl(),
	)

	// Reuse the same request context to repeat the operation key.
	repeated, err := client.TransferVolumeViaLink(reqCtx, request)
	require.NoError(t, err)
	require.Equal(t, operation.Id, repeated.Id)

	// Changing any public parameter with the same key is a different request.
	for _, changed := range []*disk_manager.TransferVolumeViaLinkRequest{
		{
			SrcDiskId: "another-disk",
			ZoneId:    defaultZoneID,
			DstCellId: "unknown-cell",
		},
		{SrcDiskId: diskID, ZoneId: defaultZoneID, DstCellId: "another-cell"},
		{SrcDiskId: diskID, DstCellId: "unknown-cell"},
	} {
		repeated, err := client.TransferVolumeViaLink(reqCtx, changed)
		require.ErrorContains(t, err, "different request")
		require.Nil(t, repeated)
	}

	// The worker rejects the unknown destination before any NBS copy request.
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.ErrorContains(t, err, "not configured")
}
