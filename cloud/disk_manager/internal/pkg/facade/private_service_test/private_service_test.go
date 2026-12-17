package tests

import (
	"fmt"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
	pools_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

func TestPrivateServiceScheduleBlankOperation(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.ScheduleBlankOperation(reqCtx)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceRetireBaseDisks(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	imageSize := uint64(64 * 1024 * 1024)

	diskContentInfo := testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		false, // pooled
	)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := privateClient.ConfigurePool(reqCtx, &api.ConfigurePoolRequest{
		ImageId:  imageID,
		ZoneId:   "zone-a",
		Capacity: 11,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	var operations []*disk_manager.Operation

	diskCount := 21
	for i := 0; i < diskCount; i++ {
		diskID := fmt.Sprintf("%v%v", t.Name(), i)

		reqCtx = testcommon.GetRequestContext(t, ctx)
		operation, err = client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
			Src: &disk_manager.CreateDiskRequest_SrcImageId{
				SrcImageId: imageID,
			},
			Size: 134217728,
			Kind: disk_manager.DiskKind_DISK_KIND_SSD,
			DiskId: &disk_manager.DiskId{
				ZoneId: "zone-a",
				DiskId: diskID,
			},
		})
		require.NoError(t, err)
		require.NotEmpty(t, operation)
		operations = append(operations, operation)
	}

	// Need to add some variance for better testing.
	common.WaitForRandomDuration(time.Millisecond, 2*time.Second)

	// Should wait for first disk creation in order to ensure that pool is
	// created.
	err = internal_client.WaitOperation(ctx, client, operations[0].Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.RetireBaseDisks(reqCtx, &api.RetireBaseDisksRequest{
		ImageId: imageID,
		ZoneId:  "zone-a",
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	operations = append(operations, operation)

	errs := make(chan error)

	for i := 0; i < diskCount; i++ {
		operationID := operations[i].Id

		nbsClient := testcommon.NewNbsTestingClient(t, ctx, "zone-a")
		diskID := fmt.Sprintf("%v%v", t.Name(), i)

		go func() {
			err := internal_client.WaitOperation(ctx, client, operationID)
			if err != nil {
				errs <- err
				return
			}

			err = nbsClient.ValidateCrc32(ctx, diskID, diskContentInfo)
			errs <- err
		}()
	}

	for i := 0; i < diskCount; i++ {
		err := <-errs
		require.NoError(t, err)
	}

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteImage(reqCtx, &disk_manager.DeleteImageRequest{
		ImageId: imageID,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	operations = append(operations, operation)

	for i := 0; i < diskCount; i++ {
		diskID := fmt.Sprintf("%v%v", t.Name(), i)

		reqCtx = testcommon.GetRequestContext(t, ctx)
		operation, err = client.DeleteDisk(reqCtx, &disk_manager.DeleteDiskRequest{
			DiskId: &disk_manager.DiskId{
				DiskId: diskID,
			},
		})
		require.NoError(t, err)
		require.NotEmpty(t, operation)
		operations = append(operations, operation)
	}

	for _, operation := range operations {
		err := internal_client.WaitOperation(ctx, client, operation.Id)
		require.NoError(t, err)
	}

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceRetireBaseDisksUsingBaseDiskAsSrc(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	imageSize := uint64(64 * 1024 * 1024)

	diskContentInfo := testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		true, // pooled
	)

	diskID := t.Name()
	diskSize := 2 * imageSize

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
		Src: &disk_manager.CreateDiskRequest_SrcImageId{
			SrcImageId: imageID,
		},
		Size: int64(diskSize),
		Kind: disk_manager.DiskKind_DISK_KIND_SSD,
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID,
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteImage(reqCtx, &disk_manager.DeleteImageRequest{
		ImageId: imageID,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.RetireBaseDisks(reqCtx, &api.RetireBaseDisksRequest{
		ImageId:          imageID,
		ZoneId:           "zone-a",
		UseBaseDiskAsSrc: true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	nbsClient := testcommon.NewNbsTestingClient(t, ctx, "zone-a")
	err = nbsClient.ValidateCrc32(ctx, diskID, diskContentInfo)
	require.NoError(t, err)

	testcommon.DeleteDisk(t, ctx, client, diskID)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceRetireBaseDiskInParallelWithOverlayDiskDeleting(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	imageSize := uint64(64 * 1024 * 1024)

	testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		true, // pooled
	)

	var operations []*disk_manager.Operation

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
		Src: &disk_manager.CreateDiskRequest_SrcImageId{
			SrcImageId: imageID,
		},
		Size: 134217728,
		Kind: disk_manager.DiskKind_DISK_KIND_SSD,
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: "disk",
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)
	operations = append(operations, operation)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.RetireBaseDisks(reqCtx, &api.RetireBaseDisksRequest{
		ImageId: imageID,
		ZoneId:  "zone-a",
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	operations = append(operations, operation)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.DeleteDisk(reqCtx, &disk_manager.DeleteDiskRequest{
		DiskId: &disk_manager.DiskId{
			DiskId: "disk",
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	operations = append(operations, operation)

	for _, operation := range operations {
		err := internal_client.WaitOperation(ctx, client, operation.Id)
		require.NoError(t, err)
	}

	testcommon.CheckBaseDiskSlotReleased(t, ctx, "disk")
	testcommon.CheckConsistency(t, ctx)
}

// Disk Registry based disk is filled from a base disk via a proxy overlay disk
// (disks.CreateDiskFromBaseDisk). Base disk retirement during the transfer
// should be transparent: the proxy overlay disk is rebased onto another base
// disk.
func TestPrivateServiceRetireBaseDisksInParallelWithSsdNonreplDiskCreation(
	t *testing.T,
) {

	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	// Large enough for the transfer to last several seconds, so that the
	// retirement below lands while the transfer is running.
	imageSize := uint64(1024 * 1024 * 1024)

	diskContentInfo := testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		true, // pooled
	)

	diskID := t.Name()
	diskSize := uint64(262144 * 4096)

	reqCtx := testcommon.GetRequestContext(t, ctx)
	createOp, err := client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
		Src: &disk_manager.CreateDiskRequest_SrcImageId{
			SrcImageId: imageID,
		},
		Size: int64(diskSize),
		Kind: disk_manager.DiskKind_DISK_KIND_SSD_NONREPLICATED,
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID,
		},
		FolderId: "folder",
	})
	require.NoError(t, err)
	require.NotEmpty(t, createOp)

	// Don't leave the creation running if the test fails: the proxy overlay
	// disk would make the next test wait in CheckConsistency.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}

		cleanupClient, err := testcommon.NewClient(ctx)
		if err != nil {
			return
		}
		defer cleanupClient.Close()

		_, _ = cleanupClient.CancelOperation(ctx, &disk_manager.CancelOperationRequest{
			OperationId: createOp.Id,
		})
	})

	// Wait until the data transfer from the base disk is running (creation
	// progress is reported by the transfer), so that the retirement lands
	// during the transfer.
	require.Eventually(t, func() bool {
		meta := disk_manager.CreateDiskMetadata{}
		err := internal_client.GetOperationMetadata(ctx, client, createOp.Id, &meta)
		return err == nil && meta.Progress > 0
	}, 200*time.Second, 100*time.Millisecond)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx = testcommon.GetRequestContext(t, ctx)
	retireOp, err := privateClient.RetireBaseDisks(reqCtx, &api.RetireBaseDisksRequest{
		ImageId: imageID,
		ZoneId:  "zone-a",
	})
	require.NoError(t, err)
	require.NotEmpty(t, retireOp)

	err = internal_client.WaitOperation(ctx, client, createOp.Id)
	require.NoError(t, err)

	err = internal_client.WaitOperation(ctx, client, retireOp.Id)
	require.NoError(t, err)

	nbsClient := testcommon.NewNbsTestingClient(t, ctx, "zone-a")
	err = nbsClient.ValidateCrc32(ctx, diskID, diskContentInfo)
	require.NoError(t, err)

	testcommon.DeleteDisk(t, ctx, client, diskID)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceOptimizeBaseDisks(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	imageSize := uint64(64 * 1024 * 1024)

	diskContentInfo := testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		true, // pooled
	)

	var operations []*disk_manager.Operation

	diskCount := 21
	for i := 0; i < diskCount; i++ {
		diskID := fmt.Sprintf("%v%v", t.Name(), i)

		reqCtx := testcommon.GetRequestContext(t, ctx)
		operation, err := client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
			Src: &disk_manager.CreateDiskRequest_SrcImageId{
				SrcImageId: imageID,
			},
			Size: 134217728,
			Kind: disk_manager.DiskKind_DISK_KIND_SSD,
			DiskId: &disk_manager.DiskId{
				ZoneId: "zone-a",
				DiskId: diskID,
			},
		})
		require.NoError(t, err)
		require.NotEmpty(t, operation)
		operations = append(operations, operation)
	}

	// Need to add some variance for better testing.
	common.WaitForRandomDuration(time.Millisecond, 2*time.Second)

	// Should wait for first disk creation in order to ensure that pool is
	// created.
	firstCreateDiskOperationID := operations[0].Id
	err = internal_client.WaitOperation(ctx, client, firstCreateDiskOperationID)
	require.NoError(t, err)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := privateClient.OptimizeBaseDisks(reqCtx)
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	operations = append(operations, operation)

	errGroup := errgroup.Group{}

	for i := 0; i < diskCount; i++ {
		operationID := operations[i].Id

		nbsClient := testcommon.NewNbsTestingClient(t, ctx, "zone-a")
		diskID := fmt.Sprintf("%v%v", t.Name(), i)
		errGroup.Go(
			func() error {
				if operationID != firstCreateDiskOperationID {
					err := internal_client.WaitOperation(
						ctx,
						client,
						operationID,
					)
					if err != nil {
						return err
					}
				}

				return nbsClient.ValidateCrc32(ctx, diskID, diskContentInfo)
			},
		)
	}

	require.NoError(t, errGroup.Wait())
	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceConfigurePool(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := privateClient.ConfigurePool(reqCtx, &api.ConfigurePoolRequest{
		ImageId:  imageID,
		ZoneId:   "zone-a",
		Capacity: 1000,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not found")

	imageSize := uint64(4 * 1024 * 1024)

	_ = testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		false, // pooled
	)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.ConfigurePool(reqCtx, &api.ConfigurePoolRequest{
		ImageId:  imageID,
		ZoneId:   "zone-a",
		Capacity: 1000,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.ConfigurePool(reqCtx, &api.ConfigurePoolRequest{
		ImageId:  imageID,
		ZoneId:   "zone-a",
		Capacity: 0,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceDeletePool(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	imageSize := uint64(64 * 1024 * 1024)

	_ = testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		false, // pooled
	)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := privateClient.ConfigurePool(reqCtx, &api.ConfigurePoolRequest{
		ImageId:  imageID,
		ZoneId:   "zone-a",
		Capacity: 1,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	diskID1 := fmt.Sprintf("%v%v", t.Name(), 1)
	diskSize := 2 * imageSize

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
		Src: &disk_manager.CreateDiskRequest_SrcImageId{
			SrcImageId: imageID,
		},
		Size: int64(diskSize),
		Kind: disk_manager.DiskKind_DISK_KIND_SSD,
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID1,
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.DeletePool(reqCtx, &api.DeletePoolRequest{
		ImageId: imageID,
		ZoneId:  "zone-a",
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	// Check that we can't create pool once more.
	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.ConfigurePool(reqCtx, &api.ConfigurePoolRequest{
		ImageId:  imageID,
		ZoneId:   "zone-a",
		Capacity: 1,
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.Error(t, err)

	// Still we can create disk.
	diskID2 := fmt.Sprintf("%v%v", t.Name(), 2)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
		Src: &disk_manager.CreateDiskRequest_SrcImageId{
			SrcImageId: imageID,
		},
		Size: int64(diskSize),
		Kind: disk_manager.DiskKind_DISK_KIND_SSD,
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID2,
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.DeleteDisk(t, ctx, client, diskID1)
	testcommon.DeleteDisk(t, ctx, client, diskID2)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceAcquireAndReleaseBaseDisk(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	imageID := t.Name()
	imageSize := uint64(64 * 1024 * 1024)
	diskKind := disk_manager.DiskKind_DISK_KIND_SSD

	testcommon.CreateImage(
		t,
		ctx,
		imageID,
		imageSize,
		"folder",
		true, // pooled
	)

	diskID := t.Name()
	diskSize := 2 * imageSize

	reqCtx := testcommon.GetRequestContext(t, ctx)
	operation, err := client.CreateDisk(reqCtx, &disk_manager.CreateDiskRequest{
		Src: &disk_manager.CreateDiskRequest_SrcEmpty{
			SrcEmpty: &empty.Empty{},
		},
		Size: int64(diskSize),
		Kind: diskKind,
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID,
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	privateClient, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer privateClient.Close()

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.AcquireBaseDisk(reqCtx, &api.AcquireBaseDiskRequest{
		SrcImageId: imageID,
		OverlayDiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID,
		},
		OverlayDiskKind: diskKind,
		OverlayDiskSize: uint64(diskSize),
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	reqCtx = testcommon.GetRequestContext(t, ctx)
	operation, err = privateClient.ReleaseBaseDisk(reqCtx, &api.ReleaseBaseDiskRequest{
		DiskId: &disk_manager.DiskId{
			ZoneId: "zone-a",
			DiskId: diskID,
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, operation)
	err = internal_client.WaitOperation(ctx, client, operation.Id)
	require.NoError(t, err)

	testcommon.CheckBaseDiskSlotReleased(t, ctx, diskID)

	testcommon.DeleteDisk(t, ctx, client, diskID)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceListResources(t *testing.T) {
	ctx := testcommon.NewContext()

	client, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	_, err = client.ListDisks(ctx, &api.ListDisksRequest{})
	require.NoError(t, err)

	_, err = client.ListImages(ctx, &api.ListImagesRequest{})
	require.NoError(t, err)

	_, err = client.ListSnapshots(ctx, &api.ListSnapshotsRequest{})
	require.NoError(t, err)

	_, err = client.ListFilesystems(ctx, &api.ListFilesystemsRequest{})
	require.NoError(t, err)

	_, err = client.ListPlacementGroups(ctx, &api.ListPlacementGroupsRequest{})
	require.NoError(t, err)

	testcommon.CheckConsistency(t, ctx)
}

func TestPrivateServiceRetireBaseDiskSource(t *testing.T) {
	ctx := testcommon.NewContext()
	client, err := testcommon.NewPrivateClient(ctx)
	require.NoError(t, err)
	defer client.Close()

	taskStorage := testcommon.NewTaskStorage(t, ctx)
	for _, testCase := range []struct {
		name      string
		srcDiskID *disk_manager.DiskId
		invalid   bool
	}{
		{name: "omitted"},
		{
			name: "complete",
			srcDiskID: &disk_manager.DiskId{
				DiskId: "source",
				ZoneId: "zone",
			},
		},
		{
			name:      "empty",
			srcDiskID: &disk_manager.DiskId{},
			invalid:   true,
		},
		{
			name:      "missing_disk_id",
			srcDiskID: &disk_manager.DiskId{ZoneId: "zone"},
			invalid:   true,
		},
		{
			name:      "missing_zone_id",
			srcDiskID: &disk_manager.DiskId{DiskId: "source"},
			invalid:   true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			baseDiskID := t.Name() + "-base"
			requestCtx := headers.SetOutgoingIdempotencyKey(
				ctx,
				t.Name(),
			)

			// Send the source exactly as provided by the caller.
			operation, err := client.RetireBaseDisk(
				requestCtx,
				&api.RetireBaseDiskRequest{
					BaseDiskId: baseDiskID,
					SrcDiskId:  testCase.srcDiskID,
				},
			)
			if testCase.invalid {
				// Rejected requests must not create a task.
				require.Equal(
					t,
					grpc_codes.InvalidArgument,
					grpc_status.Code(err),
				)
				_, err = taskStorage.GetTaskByIdempotencyKey(
					ctx,
					t.Name(),
					"",
				)
				var notFound *task_errors.NotFoundError
				require.ErrorAs(t, err, &notFound)
				return
			}

			// Check the source stored in the task request.
			require.NoError(t, err)
			task, err := taskStorage.GetTask(ctx, operation.Id)
			require.NoError(t, err)
			var req pools_protos.RetireBaseDiskRequest
			require.NoError(t, proto.Unmarshal(task.Request, &req))
			require.Equal(t, baseDiskID, req.BaseDiskId)
			if testCase.srcDiskID == nil {
				require.Nil(t, req.SrcDisk)
				return
			}

			require.NotNil(t, req.SrcDisk)
			require.Equal(
				t,
				testCase.srcDiskID.DiskId,
				req.SrcDisk.DiskId,
			)
			require.Equal(
				t,
				testCase.srcDiskID.ZoneId,
				req.SrcDisk.ZoneId,
			)
		})
	}
}
