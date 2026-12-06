package tests

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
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
				// Back the overlay with a real volume and checkpoint.
				baseDiskID := sourceDiskID + "-base"
				createStandardSSDDisk(t, ctx, sourceClient, baseDiskID)
				t.Cleanup(func() {
					require.NoError(t, sourceClient.DeleteSync(ctx, baseDiskID))
				})

				err := sourceClient.CreateCheckpoint(ctx, nbs.CheckpointParams{
					DiskID:         baseDiskID,
					CheckpointID:   "checkpoint",
					CheckpointType: nbs.CheckpointTypeNormal,
				})
				require.NoError(t, err)
				t.Cleanup(func() {
					require.NoError(
						t,
						sourceClient.DeleteCheckpoint(ctx, baseDiskID, "checkpoint"),
					)
				})

				opts.BaseDiskId = baseDiskID
				opts.BaseDiskCheckpointId = "checkpoint"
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

			// Repeat the real CreateVolume request with caller-supplied tags.
			tagsStr := "custom=value,other=kept"
			err = multiZoneClient.CreateVolumeLinkTarget(ctx, saveState, link, tagsStr)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, targetClient.DeleteSync(ctx, targetDiskID))
			})

			err = multiZoneClient.CreateVolumeLinkTarget(ctx, saveState, link, tagsStr)
			require.NoError(t, err)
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

			// Overlay sources currently produce standalone target volumes.
			require.Equal(t, opts.BaseDiskId, source.GetBaseDiskId())
			require.Equal(
				t,
				opts.BaseDiskCheckpointId,
				source.GetBaseDiskCheckpointId(),
			)
			require.Empty(t, target.GetBaseDiskId())
			require.Empty(t, target.GetBaseDiskCheckpointId())

			// Creating another physical volume must preserve the source.
			params, err := sourceClient.Describe(ctx, sourceDiskID)
			require.NoError(t, err)
			require.Equal(t, sourceDiskID, params.DiskID)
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
			err := multiZoneClient.CreateVolumeLinkTarget(ctx, saveState, link, "")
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
					"", // tagsStr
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
				_, err := client.GetVolumeLinkStatus(ctx, wrongLeader)
				return err
			},
		},
		{
			name: "create-target-source-cell",
			run: func() error {
				return wrongSource.CreateVolumeLinkTarget(ctx, saveState, link, "")
			},
		},
		{
			name: "create-target-follower-cell",
			run: func() error {
				return wrongTarget.CreateVolumeLinkTarget(ctx, saveState, link, "")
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

func TestGetVolumeLinkStatusWithoutLink(t *testing.T) {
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
			// Query an existing volume that has never been linked.
			link := nbs.VolumeLink{
				LeaderDiskID:   diskID + "-" + test.name,
				LeaderCellID:   zoneID,
				FollowerDiskID: diskID + "-" + test.name + "-copy",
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
			status, err := client.GetVolumeLinkStatus(ctx, link)
			require.NoError(t, err)
			require.Equal(t, nbs.VolumeLinkStateNotFound, status.State)
			require.Empty(t, status.LinkUUID)
			require.Empty(t, status.ErrorMessage)
		})
	}
}

func TestVolumeLinkClientPreservesSDKErrors(t *testing.T) {
	// Both calls must fail on NBS without either of the requested volumes.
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
				_, err := client.GetVolumeLinkStatus(ctx, link)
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
