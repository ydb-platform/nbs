package volume_link_transfer_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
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

func TestTransferRPCPreservesOverlay(t *testing.T) {
	ctx, cancel := context.WithTimeout(testcommon.NewContext(), 5*time.Minute)
	defer cancel()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	const (
		zone      = "zone-d"
		otherCell = "zone-d-shard1"
		size      = 32 << 20
	)
	diskID := testcommon.ReplaceUnacceptableSymbolsFromResourceID(t)
	imageID := diskID + "_image"

	// A pooled image supplies the same checkpoint in both cells.
	testcommon.CreateImage(t, ctx, imageID, size, "folder", true /* pooled */)
	created, err := client.CreateDisk(
		testcommon.GetRequestContext(t, ctx),
		&disk_manager.CreateDiskRequest{
			Src: &disk_manager.CreateDiskRequest_SrcImageId{
				SrcImageId: imageID,
			},
			Size:      size,
			BlockSize: 4096,
			FolderId:  "folder",
			Kind:      disk_manager.DiskKind_DISK_KIND_SSD,
			DiskId:    &disk_manager.DiskId{ZoneId: zone, DiskId: diskID},
		},
	)
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, client, created.Id))
	defer testcommon.DeleteDisk(t, ctx, client, diskID)

	meta, err := testcommon.GetDiskMeta(t, ctx, diskID)
	require.NoError(t, err)
	require.NotNil(t, meta)
	srcCell := meta.ZoneID
	dstCell := otherCell
	if srcCell == otherCell {
		dstCell = zone
	}

	// Overwrite only block 1. The CRC covers the inherited image as well.
	src := testcommon.NewNbsTestingClient(t, ctx, srcCell)
	original, err := src.DescribeWithoutCopyFallback(ctx, diskID)
	require.NoError(t, err)
	require.NotEmpty(t, original.BaseDiskID)
	require.Equal(t, imageID, original.BaseDiskCheckpointID)
	require.NoError(t, src.Write(diskID, 4096, bytes.Repeat([]byte{0x42}, 4096)))
	want, err := src.CalculateCrc32(diskID, size)
	require.NoError(t, err)

	// Move to the local copy first, then transfer that copy across cells.
	physicalID := diskID
	for _, cell := range []string{srcCell, dstCell} {
		req := &disk_manager.TransferVolumeViaLinkRequest{
			SrcDiskId: diskID,
			ZoneId:    zone,
		}
		if cell != srcCell {
			req.DstCellId = cell
		}

		reqCtx := testcommon.GetRequestContext(t, ctx)
		op, err := client.TransferVolumeViaLink(reqCtx, req)
		require.NoError(t, err)
		require.NoError(t, internal_client.WaitOperation(ctx, client, op.Id))
		repeated, err := client.TransferVolumeViaLink(reqCtx, req)
		require.NoError(t, err)
		require.Equal(t, op.Id, repeated.Id)

		// Check the physical handover separately from logical name resolution.
		_, err = src.DescribeWithoutCopyFallback(ctx, physicalID)
		require.True(t, nbs.IsNotFoundError(err), "%v", err)
		physicalID = diskID
		if cell == srcCell {
			physicalID += "-copy"
		}

		dst := testcommon.NewNbsTestingClient(t, ctx, cell)
		target, err := dst.DescribeWithoutCopyFallback(ctx, physicalID)
		require.NoError(t, err)
		require.Equal(t, physicalID, target.DiskID)

		// A background rebase can change the base ID before slot reservation.
		// The overlay must still inherit data from the same image checkpoint.
		require.NotEmpty(t, target.BaseDiskID)
		require.Equal(t, imageID, target.BaseDiskCheckpointID)

		require.NotContains(t, target.Tags, "volume-link-task-id")
		require.NotContains(t, target.Tags, "source-disk-id")
		require.NoError(t, dst.ValidateCrc32(ctx, physicalID, want))
		mask, err := dst.GetChangedBlocks(
			ctx,
			physicalID,
			0,
			2,
			"",
			"",
			true, // ignoreBaseDisk
		)
		require.NoError(t, err)
		require.Len(t, mask, 1)
		require.Equal(t, byte(0b10), mask[0]&0b11)

		// The logical disk stays in DM and the lock is released on completion.
		meta, err = testcommon.GetDiskMeta(t, ctx, diskID)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, cell, meta.ZoneID)
		require.Empty(t, meta.LockTaskID)
	}

	testcommon.CheckConsistency(t, ctx)
}
