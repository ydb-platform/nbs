package tests

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func newVolumeLinkSDKClient(
	t *testing.T,
	ctx context.Context,
	endpoint string,
) *nbs_client.Client {

	client, err := nbs_client.NewClient(
		&nbs_client.GrpcClientOpts{
			Endpoint: endpoint,
			Credentials: &nbs_client.ClientCredentials{
				RootCertsFile: os.Getenv("DISK_MANAGER_RECIPE_ROOT_CERTS_FILE"),
			},
		},
		&nbs_client.DurableClientOpts{},
		logging.GetLogger(ctx),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, client.Close())
	})

	return client
}

// Start a link on the local NBS server and wait for leadership handover.
func completeLocalVolumeLink(
	t *testing.T,
	ctx context.Context,
	client nbs.Client,
	sdk *nbs_client.Client,
	link nbs.VolumeLink,
) {

	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(newContext(), 10*time.Second)
		defer cancel()

		// A completed follower may already own the disk.
		err := sdk.DestroyVolumeLink(
			ctx,
			link.LeaderDiskID,
			link.FollowerDiskID,
			"", // followerCellId: use the local cell.
		)
		if !nbs.IsNotFoundError(err) &&
			nbs_client.GetClientCode(err) != nbs_client.E_INVALID_STATE {

			require.NoError(t, err)
		}
	})

	// The adapter must also work on legacy NBS nodes without a CellId.
	err := client.CreateVolumeLink(ctx, link)
	require.NoError(t, err)

	// Poll the actual link through the DM adapter, with a bounded wait.
	for {
		info, err := client.GetVolumeLinkInfo(ctx, link)
		require.NoError(t, err)
		require.NotEqual(
			t,
			nbs.VolumeLinkStatusError,
			info.Status,
			info.ErrorMessage,
		)
		if info.Status == nbs.VolumeLinkStatusCompleted {
			break
		}

		select {
		case <-ctx.Done():
			t.Fatalf("volume link did not complete: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func createVolumeLinkBase(
	t *testing.T,
	ctx context.Context,
	client nbs.Client,
	baseID string,
) {

	t.Helper()
	const checkpointID = "checkpoint"
	createStandardSSDDisk(t, ctx, client, baseID)
	t.Cleanup(func() {
		require.NoError(t, client.DeleteSync(ctx, baseID))
	})

	err := client.CreateCheckpoint(ctx, nbs.CheckpointParams{
		DiskID:         baseID,
		CheckpointID:   checkpointID,
		CheckpointType: nbs.CheckpointTypeNormal,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, client.DeleteCheckpoint(ctx, baseID, checkpointID))
	})
}

////////////////////////////////////////////////////////////////////////////////

func TestCreateVolumeLinkTarget(t *testing.T) {
	// Use the two NBS servers already started by the client test recipe.
	ctx := newContext()
	factory := newFactory(
		t,
		ctx,
		nil,
		defaultSessionRediscoverPeriodMin,
		defaultSessionRediscoverPeriodMax,
	)
	sourceClient, err := factory.GetClient(ctx, zoneID)
	require.NoError(t, err)
	sourceSDK := newVolumeLinkSDKClient(t, ctx, getEndpoint())
	diskID := t.Name()

	for _, test := range []struct {
		name         string
		targetCellID string
		overlay      bool
	}{
		{name: "same-cell", targetCellID: zoneID},
		{name: "cross-cell", targetCellID: otherZoneID},
		{name: "overlay", targetCellID: zoneID, overlay: true},
		{name: "cross-cell-overlay", targetCellID: otherZoneID, overlay: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Create a source with non-default physical parameters.
			sourceDiskID := diskID + "-" + test.name
			opts := &nbs_client.CreateVolumeOpts{
				BlockSize:        8192,
				StorageMediaKind: core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
				CloudId:          "cloud",
				FolderId:         "folder",
				TabletVersion:    1,
				PartitionsCount:  2,
				ProjectId:        "project",
				ChannelsCount:    8,
			}
			if test.overlay {
				opts.BaseDiskId = sourceDiskID + "-base"
				opts.BaseDiskCheckpointId = "checkpoint"
				createVolumeLinkBase(t, ctx, sourceClient, opts.BaseDiskId)
				opts.IsSystem = true
				opts.BlockSize = 4096
				opts.PartitionsCount = 1
			}

			err := sourceSDK.CreateVolume(ctx, sourceDiskID, 10, opts)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, sourceClient.DeleteSync(ctx, sourceDiskID))
			})

			targetClient, err := factory.GetClient(ctx, test.targetCellID)
			require.NoError(t, err)
			targetSDK := sourceSDK
			targetDiskID := sourceDiskID + "-copy"
			if test.targetCellID != zoneID {
				targetSDK = newVolumeLinkSDKClient(t, ctx, getOtherZoneEndpoint())
				targetDiskID = sourceDiskID
			}

			link := nbs.VolumeLink{
				LeaderDiskID:   sourceDiskID,
				LeaderCellID:   zoneID,
				FollowerDiskID: targetDiskID,
				FollowerCellID: test.targetCellID,
			}
			multiZoneClient, err := factory.GetMultiZoneClient(
				zoneID,
				test.targetCellID,
			)
			require.NoError(t, err)
			stateSaves := 0
			saveState := func() error {
				stateSaves++
				return nil
			}

			params := nbs.VolumeLinkTargetParams{
				Tags:                 "custom=value,other=kept",
				BaseDiskID:           opts.BaseDiskId,
				BaseDiskCheckpointID: opts.BaseDiskCheckpointId,
			}

			if test.overlay && test.targetCellID != zoneID {
				// The same zero-filled image lives on a different physical base.
				params.BaseDiskID = sourceDiskID + "-other-base"
				createVolumeLinkBase(t, ctx, targetClient, params.BaseDiskID)
			}

			// Clean up even if creation succeeds but its reply is lost.
			t.Cleanup(func() {
				err := targetClient.DeleteSync(ctx, targetDiskID)
				if !nbs.IsNotFoundError(err) {
					require.NoError(t, err)
				}
			})

			// Repeat the real CreateVolume request with caller-supplied tags.
			for attempt := 0; attempt < 2; attempt++ {
				err = multiZoneClient.CreateVolumeLinkTarget(
					ctx,
					saveState,
					link,
					params,
				)
				require.NoError(t, err)
			}
			require.Equal(t, 2, stateSaves)

			// Check the actual target rather than an intercepted SDK request.
			source, err := sourceSDK.DescribeVolume(ctx, sourceDiskID)
			require.NoError(t, err)
			target, err := targetSDK.DescribeVolume(ctx, targetDiskID)
			require.NoError(t, err)
			require.Equal(t, targetDiskID, target.GetDiskId())
			require.Equal(t, source.GetBlockSize(), target.GetBlockSize())
			require.Equal(t, source.GetBlocksCount(), target.GetBlocksCount())
			require.Equal(t, source.GetStorageMediaKind(), target.GetStorageMediaKind())
			require.Equal(t, source.GetCloudId(), target.GetCloudId())
			require.Equal(t, source.GetFolderId(), target.GetFolderId())
			require.Equal(t, source.GetTabletVersion(), target.GetTabletVersion())
			require.Equal(t, source.GetPartitionsCount(), target.GetPartitionsCount())
			require.Equal(t, source.GetIsSystem(), target.GetIsSystem())
			require.Equal(t, source.GetProjectId(), target.GetProjectId())
			require.Equal(t, source.GetChannelsCount(), target.GetChannelsCount())
			require.Equal(t, "value", target.GetTags()["custom"])
			require.Equal(t, "kept", target.GetTags()["other"])

			// An overlay retains the image checkpoint in either cell.
			require.Equal(t, opts.BaseDiskId, source.GetBaseDiskId())
			require.Equal(
				t,
				opts.BaseDiskCheckpointId,
				source.GetBaseDiskCheckpointId(),
			)
			require.Equal(t, params.BaseDiskID, target.GetBaseDiskId())
			require.Equal(
				t,
				params.BaseDiskCheckpointID,
				target.GetBaseDiskCheckpointId(),
			)

			// Creating another physical volume must preserve the source.
			original, err := sourceClient.Describe(ctx, sourceDiskID)
			require.NoError(t, err)
			require.Equal(t, sourceDiskID, original.DiskID)
		})
	}
}

func TestCreateVolumeLinkTargetRequiresCurrentGeneration(t *testing.T) {
	// A real source lets us check that a failed save prevents target creation.
	ctx := newContext()
	sourceClient := newClient(t, ctx)
	targetClient := newOtherZoneClient(t, ctx)
	multiZoneClient := newMultiZoneClient(t, ctx)
	sourceDiskID := t.Name()
	createStandardSSDDisk(t, ctx, sourceClient, sourceDiskID)
	t.Cleanup(func() {
		require.NoError(t, sourceClient.DeleteSync(ctx, sourceDiskID))
	})

	for _, test := range []struct {
		name         string
		missingSaver bool
	}{
		{name: "obsolete-generation"},
		{name: "missing-state-saver", missingSaver: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Fail the callback or omit it, as an invalid caller would.
			link := nbs.VolumeLink{
				LeaderDiskID:   sourceDiskID,
				LeaderCellID:   zoneID,
				FollowerDiskID: sourceDiskID + "-" + test.name,
				FollowerCellID: otherZoneID,
			}
			failure := errors.NewWrongGenerationError()
			stateSaves := 0
			var saveState func() error
			if !test.missingSaver {
				saveState = func() error {
					stateSaves++
					return failure
				}
			}

			// Reject the request without creating a physical target.
			err := multiZoneClient.CreateVolumeLinkTarget(
				ctx,
				saveState,
				link,
				nbs.VolumeLinkTargetParams{},
			)
			if test.missingSaver {
				require.ErrorContains(t, err, "state saver must be specified")
				require.Zero(t, stateSaves)
			} else {
				require.ErrorIs(t, err, failure)
				require.Equal(t, 1, stateSaves)
			}

			_, err = targetClient.Describe(ctx, link.FollowerDiskID)
			require.True(t, nbs.IsNotFoundError(err), "%v", err)
		})
	}
}

func TestDescribeReturnsPhysicalDiskID(t *testing.T) {
	ctx := newContext()
	factory := newFactory(t, ctx, nil, "10s", "20s")
	client, err := factory.GetClient(ctx, zoneID)
	require.NoError(t, err)
	multiZoneClient, err := factory.GetMultiZoneClient(zoneID, zoneID)
	require.NoError(t, err)
	diskID := t.Name()

	for _, test := range []struct {
		name           string
		logicalSuffix  string
		physicalSuffix string
	}{
		{name: "primary"},
		{name: "alternate", physicalSuffix: "-copy"},
		{
			name:           "literal-suffix",
			logicalSuffix:  "-copy",
			physicalSuffix: "-copy",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The alternate case only has a physical L-copy, without L.
			name := diskID + "-" + test.name
			logicalID := name + test.logicalSuffix
			physicalID := name + test.physicalSuffix
			createStandardSSDDisk(t, ctx, client, physicalID)
			t.Cleanup(func() {
				require.NoError(t, client.DeleteSync(ctx, physicalID))
			})

			// Describe returns the ID resolved by the real NBS server.
			params, err := client.Describe(ctx, logicalID)
			require.NoError(t, err)
			require.Equal(t, physicalID, params.DiskID)

			if logicalID != physicalID {
				// Target creation must use an exact physical source ID.
				link := nbs.VolumeLink{
					LeaderDiskID:   logicalID,
					LeaderCellID:   zoneID,
					FollowerDiskID: name + "-target",
					FollowerCellID: zoneID,
				}
				stateSaves := 0
				err = multiZoneClient.CreateVolumeLinkTarget(
					ctx,
					func() error {
						stateSaves++
						return nil
					},
					link,
					nbs.VolumeLinkTargetParams{},
				)
				require.True(t, nbs.IsNotFoundError(err), "%v", err)
				require.Zero(t, stateSaves)

				_, err = client.Describe(ctx, link.FollowerDiskID)
				require.True(t, nbs.IsNotFoundError(err), "%v", err)
			}
		})
	}
}

func TestVolumeLinkClientsRejectWrongCell(t *testing.T) {
	// Use real clients whose configured cells differ from the requested link.
	ctx := newContext()
	factory := newFactory(t, ctx, nil, "10s", "20s")
	client, err := factory.GetClient(ctx, zoneID)
	require.NoError(t, err)
	wrongSource, err := factory.GetMultiZoneClient(otherZoneID, otherZoneID)
	require.NoError(t, err)
	wrongTarget, err := factory.GetMultiZoneClient(zoneID, zoneID)
	require.NoError(t, err)
	link := nbs.VolumeLink{
		LeaderDiskID:   t.Name() + "-source",
		LeaderCellID:   zoneID,
		FollowerDiskID: t.Name() + "-target",
		FollowerCellID: otherZoneID,
	}
	wrongLeader := link
	wrongLeader.LeaderCellID = otherZoneID
	stateSaves := 0
	saveState := func() error {
		stateSaves++
		return nil
	}

	for _, test := range []struct {
		name string
		run  func() error
	}{
		{
			name: "create-link",
			run: func() error {
				return client.CreateVolumeLink(ctx, wrongLeader)
			},
		},
		{
			name: "link-status",
			run: func() error {
				_, err := client.GetVolumeLinkInfo(ctx, wrongLeader)
				return err
			},
		},
		{
			name: "create-target-source-cell",
			run: func() error {
				return wrongSource.CreateVolumeLinkTarget(
					ctx,
					saveState,
					link,
					nbs.VolumeLinkTargetParams{},
				)
			},
		},
		{
			name: "create-target-follower-cell",
			run: func() error {
				return wrongTarget.CreateVolumeLinkTarget(
					ctx,
					saveState,
					link,
					nbs.VolumeLinkTargetParams{},
				)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The local cell check must run before any volume lookup.
			err := test.run()
			require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
			require.ErrorContains(t, err, "client is for cell")
			require.Zero(t, stateSaves)
		})
	}
}

func TestCloneRejectsSameCell(t *testing.T) {
	// Clone has a single disk ID, so a same-cell pair would target its source.
	ctx := newContext()
	factory := newFactory(t, ctx, nil, "10s", "20s")
	client, err := factory.GetMultiZoneClient(zoneID, zoneID)
	require.NoError(t, err)

	err = client.Clone(ctx, t.Name(), "", 0, 1, "", "")
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(t, err, "within the same cell")
}

func TestGetVolumeLinkInfoWithoutLink(t *testing.T) {
	ctx := newContext()
	client := newClient(t, ctx)
	diskID := t.Name()

	for _, test := range []struct {
		name         string
		followerOnly bool
	}{
		{name: "leader"},
		{name: "follower", followerOnly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Keep the follower distinct from the leader's automatic -copy alias.
			link := nbs.VolumeLink{
				LeaderDiskID:   diskID + "-" + test.name,
				LeaderCellID:   zoneID,
				FollowerDiskID: diskID + "-" + test.name + "-target",
				FollowerCellID: zoneID,
			}
			physicalID := link.LeaderDiskID
			if test.followerOnly {
				physicalID = link.FollowerDiskID
			}

			createStandardSSDDisk(t, ctx, client, physicalID)
			t.Cleanup(func() {
				require.NoError(t, client.DeleteSync(ctx, physicalID))
			})

			// Decode the protobuf JSON returned by the real getlinkstatus action.
			info, err := client.GetVolumeLinkInfo(ctx, link)
			require.NoError(t, err)
			require.Equal(t, nbs.VolumeLinkStatusNotFound, info.Status)
			require.Empty(t, info.LinkUUID)
			require.Empty(t, info.ErrorMessage)
		})
	}
}

func TestVolumeLinkClientPreservesSDKErrors(t *testing.T) {
	// Verify that SDK errors remain accessible and non-retriable.
	ctx := newContext()
	client := newClient(t, ctx)
	link := nbs.VolumeLink{
		LeaderDiskID:   t.Name() + "-source",
		LeaderCellID:   zoneID,
		FollowerDiskID: t.Name() + "-target",
		FollowerCellID: zoneID,
	}

	for _, test := range []struct {
		name string
		run  func() error
	}{
		{
			name: "create",
			run: func() error {
				return client.CreateVolumeLink(ctx, link)
			},
		},
		{
			name: "status",
			run: func() error {
				_, err := client.GetVolumeLinkInfo(ctx, link)
				return err
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Keep the original SDK error accessible to the caller.
			err := test.run()
			var clientError *nbs_client.ClientError
			require.ErrorAs(t, err, &clientError)
			require.False(t, errors.CanRetry(err))
		})
	}
}

func TestVolumeLinkPreservesDiskContents(t *testing.T) {
	// Prepare the source and verify a completed copy against its CRC32.
	ctx, cancel := context.WithTimeout(newContext(), 2*time.Minute)
	defer cancel()

	client := newTestingClient(t, ctx)
	factory := newFactory(
		t,
		ctx,
		nil,
		defaultSessionRediscoverPeriodMin,
		defaultSessionRediscoverPeriodMax,
	)
	multiZoneClient, err := factory.GetMultiZoneClient(zoneID, zoneID)
	require.NoError(t, err)
	sdk := newVolumeLinkSDKClient(t, ctx, getEndpoint())
	link := nbs.VolumeLink{
		LeaderDiskID:   t.Name(),
		LeaderCellID:   zoneID,
		FollowerDiskID: t.Name() + "-copy",
		FollowerCellID: zoneID,
	}

	// Cleanup must also work if creation or copying fails.
	cleanupCtx := newContext()
	for _, diskID := range []string{link.LeaderDiskID, link.FollowerDiskID} {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(cleanupCtx, 10*time.Second)
			defer cancel()

			err := client.DeleteSync(ctx, diskID)
			if !nbs.IsNotFoundError(err) {
				require.NoError(t, err)
			}
		})
	}

	// Use a non-replicated volume with deterministic nonzero data.
	err = client.Create(ctx, nbs.CreateDiskParams{
		ID:          link.LeaderDiskID,
		BlocksCount: 1024 * 1024 * 1024 / 4096,
		BlockSize:   4096,
		Kind:        types.DiskKind_DISK_KIND_SSD_NONREPLICATED,
	})
	require.NoError(t, err)
	session, err := client.MountRW(
		ctx,
		link.LeaderDiskID,
		0,   // fillGeneration
		0,   // fillSeqNumber
		nil, // encryption
	)
	require.NoError(t, err)
	defer func() {
		if session != nil {
			ctx, cancel := context.WithTimeout(cleanupCtx, 10*time.Second)
			defer cancel()

			session.Close(ctx)
		}
	}()

	const contentSize = 4 * 1024 * 1024
	data := bytes.Repeat([]byte{0x5a}, contentSize)
	require.NoError(t, session.Write(ctx, 0, data))

	// Stop source-session rediscovery before the source can be removed.
	session.Close(ctx)
	session = nil
	sourceContent, err := client.CalculateCrc32(
		link.LeaderDiskID,
		contentSize,
	)
	require.NoError(t, err)

	// Prepare the target using the DM adapter.
	err = multiZoneClient.CreateVolumeLinkTarget(
		ctx,
		func() error { return nil },
		link,
		nbs.VolumeLinkTargetParams{Tags: "source-disk-id=" + link.LeaderDiskID},
	)
	require.NoError(t, err)

	completeLocalVolumeLink(t, ctx, client, sdk, link)

	// Validate the copied data and the zero-filled remainder of the disk.
	require.NoError(
		t,
		client.ValidateCrc32(ctx, link.FollowerDiskID, sourceContent),
	)
}

func TestDeleteWithoutCopyFallback(t *testing.T) {
	ctx := newContext()
	client := newClient(t, ctx)
	diskID := t.Name()
	copyID := diskID + "-copy"

	// Only the copy exists, so an ordinary describe resolves to it.
	createStandardSSDDisk(t, ctx, client, copyID)
	t.Cleanup(func() {
		err := client.DeleteSync(ctx, copyID)
		if !nbs.IsNotFoundError(err) {
			require.NoError(t, err)
		}
	})
	params, err := client.Describe(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, copyID, params.DiskID)

	// A physical lookup and deletion by the missing ID must leave the copy.
	_, err = client.DescribeWithoutCopyFallback(ctx, diskID)
	require.True(t, nbs.IsNotFoundError(err), "%v", err)
	err = client.DeleteWithoutCopyFallback(ctx, diskID)
	if !nbs.IsNotFoundError(err) {
		require.NoError(t, err)
	}

	volume, err := client.DescribeWithoutCopyFallback(ctx, copyID)
	require.NoError(t, err)
	require.Equal(t, copyID, volume.DiskID)
	require.Equal(t, params.Kind, volume.Kind)
	require.Equal(t, params.BlockSize, volume.BlockSize)
	require.Equal(t, params.BlocksCount, volume.BlocksCount)

	// Deleting the copy by its own ID removes it from the volume namespace.
	require.NoError(t, client.DeleteWithoutCopyFallback(ctx, copyID))
	_, err = client.DescribeWithoutCopyFallback(ctx, copyID)
	require.True(t, nbs.IsNotFoundError(err), "%v", err)
}

func TestModifyTagsWithoutCopyFallback(t *testing.T) {
	ctx := newContext()
	client := newClient(t, ctx)
	diskID := t.Name()
	copyID := diskID + "-copy"

	// Only the copy exists. A logical lookup would resolve to it.
	createStandardSSDDisk(t, ctx, client, copyID)
	t.Cleanup(func() {
		require.NoError(t, client.DeleteSync(ctx, copyID))
	})

	// A missing physical ID must fail before saving state or changing tags.
	stateSaves := 0
	err := client.ModifyTagsWithoutCopyFallback(
		ctx,
		func() error {
			stateSaves++
			return nil
		},
		diskID,
		[]string{"unexpected=value"},
		nil,
	)
	require.True(t, nbs.IsNotFoundError(err), "%v", err)
	require.Zero(t, stateSaves)

	// Change the config after the first describe to force a version conflict.
	saveState := func() error {
		stateSaves++
		if stateSaves > 1 {
			return nil
		}

		return client.ModifyTags(
			ctx,
			func() error { return nil },
			copyID,
			[]string{"owner=task", "keep=value"},
			nil,
		)
	}

	// The retry must read the new version and remove only matching pairs.
	err = client.ModifyTagsWithoutCopyFallback(
		ctx,
		saveState,
		copyID,
		nil,
		[]string{"owner=task", "keep=other"},
	)
	require.NoError(t, err)
	require.GreaterOrEqual(t, stateSaves, 2)

	params, err := client.DescribeWithoutCopyFallback(ctx, copyID)
	require.NoError(t, err)
	require.NotContains(t, params.Tags, "unexpected")
	require.NotContains(t, params.Tags, "owner")
	require.Equal(t, "value", params.Tags["keep"])
}

func TestVolumeLinkPreservesOverlayAfterHandover(t *testing.T) {
	ctx, cancel := context.WithTimeout(newContext(), 2*time.Minute)
	defer cancel()

	factory := newFactory(
		t,
		ctx,
		nil,
		defaultSessionRediscoverPeriodMin,
		defaultSessionRediscoverPeriodMax,
	)
	client, err := factory.GetClient(ctx, zoneID)
	require.NoError(t, err)
	pair, err := factory.GetMultiZoneClient(zoneID, zoneID)
	require.NoError(t, err)
	sdk := newVolumeLinkSDKClient(t, ctx, getEndpoint())

	link := nbs.VolumeLink{
		LeaderDiskID:   t.Name(),
		LeaderCellID:   zoneID,
		FollowerDiskID: t.Name() + "-copy",
		FollowerCellID: zoneID,
	}

	baseID := t.Name() + "-base"
	const checkpoint = "base-cp"
	const blockSize = 4096
	cleanupVolume := func(diskID string) {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(newContext(), 10*time.Second)
			defer cancel()
			err := client.DeleteWithoutCopyFallback(ctx, diskID)
			if !nbs.IsNotFoundError(err) {
				require.NoError(t, err)
			}
		})
	}

	write := func(diskID string, block uint64, data []byte) {
		t.Helper()
		session, err := client.MountRW(ctx, diskID, 0, 0, nil)
		require.NoError(t, err)
		defer session.Close(ctx)
		require.NoError(t, session.Write(ctx, block, data))
	}

	// Both blocks inherit nonzero data from the same base checkpoint.
	createStandardSSDDisk(t, ctx, client, baseID)
	cleanupVolume(baseID)
	baseBlock := bytes.Repeat([]byte{0x11}, blockSize)
	write(baseID, 0, bytes.Repeat(baseBlock, 2))
	err = client.CreateCheckpoint(ctx, nbs.CheckpointParams{
		DiskID:         baseID,
		CheckpointID:   checkpoint,
		CheckpointType: nbs.CheckpointTypeNormal,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(newContext(), 10*time.Second)
		defer cancel()
		require.NoError(t, client.DeleteCheckpoint(ctx, baseID, checkpoint))
	})

	// Override only block 1 in the source overlay.
	err = client.Create(ctx, nbs.CreateDiskParams{
		ID:                   link.LeaderDiskID,
		BaseDiskID:           baseID,
		BaseDiskCheckpointID: checkpoint,
		BlockSize:            blockSize,
		BlocksCount:          10,
		Kind:                 types.DiskKind_DISK_KIND_SSD,
	})
	require.NoError(t, err)
	cleanupVolume(link.LeaderDiskID)
	overlayBlock := bytes.Repeat([]byte{0x22}, blockSize)
	write(link.LeaderDiskID, 1, overlayBlock)

	// Create the follower with the DM adapter, then let NBS copy the overlay.
	cleanupVolume(link.FollowerDiskID)
	err = pair.CreateVolumeLinkTarget(
		ctx,
		func() error { return nil },
		link,
		nbs.VolumeLinkTargetParams{
			Tags:                 "source-disk-id=" + link.LeaderDiskID,
			BaseDiskID:           baseID,
			BaseDiskCheckpointID: checkpoint,
		},
	)
	require.NoError(t, err)
	completeLocalVolumeLink(t, ctx, client, sdk, link)

	// Check the base identity and both inherited and owned data after handover.
	info, err := client.DescribeWithoutCopyFallback(ctx, link.FollowerDiskID)
	require.NoError(t, err)
	require.Equal(t, baseID, info.BaseDiskID)
	require.Equal(t, checkpoint, info.BaseDiskCheckpointID)
	session, err := client.MountRO(ctx, link.FollowerDiskID, nil)
	require.NoError(t, err)
	defer session.Close(ctx)
	data := make([]byte, 2*blockSize)
	var zero bool
	require.NoError(t, session.Read(ctx, 0, 2, "", data, &zero))
	require.False(t, zero)
	require.Equal(t, baseBlock, data[:blockSize])
	require.Equal(t, overlayBlock, data[blockSize:])

	// Only block 1 belongs to the follower. Block 0 still comes from its base.
	mask, err := client.GetChangedBlocks(
		ctx,
		link.FollowerDiskID,
		0,    // startIndex
		2,    // blockCount
		"",   // baseCheckpointID
		"",   // checkpointID
		true, // ignoreBaseDisk
	)
	require.NoError(t, err)
	require.Len(t, mask, 1)
	require.Equal(t, byte(0b10), mask[0]&0b11)
}
