package nbs

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type volumeLinkTestClient struct {
	nbs_client.ClientIface
	describe func(
		*protos.TDescribeVolumeRequest,
	) (*protos.TDescribeVolumeResponse, error)
	create func(
		*protos.TCreateVolumeRequest,
	) (*protos.TCreateVolumeResponse, error)
	action func(
		*protos.TExecuteActionRequest,
	) (*protos.TExecuteActionResponse, error)
	destroy func(
		*protos.TDestroyVolumeRequest,
	) (*protos.TDestroyVolumeResponse, error)
}

////////////////////////////////////////////////////////////////////////////////

func newVolumeLinkTestClient(
	cellID string,
	impl nbs_client.ClientIface,
) client {

	sdk := &nbs_client.DiscoveryClient{}
	sdk.Impl = impl
	return client{
		nbs:     sdk,
		zoneID:  cellID,
		metrics: client_metrics.NewClientMetrics(metrics.NewEmptyRegistry()),
	}
}

////////////////////////////////////////////////////////////////////////////////

func (c *volumeLinkTestClient) DescribeVolume(
	_ context.Context,
	request *protos.TDescribeVolumeRequest,
) (*protos.TDescribeVolumeResponse, error) {

	return c.describe(request)
}

func (c *volumeLinkTestClient) CreateVolume(
	_ context.Context,
	request *protos.TCreateVolumeRequest,
) (*protos.TCreateVolumeResponse, error) {

	return c.create(request)
}

func (c *volumeLinkTestClient) ExecuteAction(
	_ context.Context,
	request *protos.TExecuteActionRequest,
) (*protos.TExecuteActionResponse, error) {

	return c.action(request)
}

func (c *volumeLinkTestClient) DestroyVolume(
	_ context.Context,
	request *protos.TDestroyVolumeRequest,
) (*protos.TDestroyVolumeResponse, error) {

	return c.destroy(request)
}

////////////////////////////////////////////////////////////////////////////////

func TestParseVolumeLinkStatus(t *testing.T) {
	// Accept both spellings of the fields returned by the action.
	status, err := parseVolumeLinkStatus(
		[]byte(`{"status":"LINK_STATUS_PREPARING","linkUUID":"uuid"}`),
	)
	require.NoError(t, err)
	require.Equal(t, VolumeLinkStatePreparing, status.State)
	require.Equal(t, "uuid", status.LinkUUID)

	status, err = parseVolumeLinkStatus(
		[]byte(`{"Status":"LINK_STATUS_COMPLETED","LinkUUID":"uuid"}`),
	)
	require.NoError(t, err)
	require.Equal(t, VolumeLinkStateCompleted, status.State)
	require.Equal(t, "uuid", status.LinkUUID)

	// Reject missing or unknown states and malformed responses.
	for _, output := range []string{
		`{}`,
		`{"status":"new-status"}`,
		`{"status":`,
	} {
		_, err := parseVolumeLinkStatus([]byte(output))
		require.ErrorIs(t, err, task_errors.NewEmptyNonRetriableError())
	}
}

func TestGetVolumeLinkStatusUsesExactActionFields(t *testing.T) {
	// Check the request sent to the leader's cell.
	ctx := context.Background()
	link := VolumeLink{
		LeaderDiskID:   "leader",
		LeaderCellID:   "source-cell",
		FollowerDiskID: "follower",
		FollowerCellID: "target-cell",
	}
	actions := 0
	impl := &volumeLinkTestClient{
		action: func(
			request *protos.TExecuteActionRequest,
		) (*protos.TExecuteActionResponse, error) {

			actions++
			require.Equal(t, "getlinkstatus", request.Action)
			require.True(t, request.GetHeaders().GetExactDiskIdMatch())

			var input map[string]string
			require.NoError(t, json.Unmarshal(request.Input, &input))
			expected := map[string]string{
				"LeaderDiskId":   "leader",
				"LeaderCellId":   "source-cell",
				"FollowerDiskId": "follower",
				"FollowerCellId": "target-cell",
			}
			require.Equal(t, expected, input)

			return &protos.TExecuteActionResponse{
				Output: []byte(
					`{"status":"LINK_STATUS_COMPLETED","linkUUID":"uuid"}`,
				),
			}, nil
		},
	}
	client := newVolumeLinkTestClient("source-cell", impl)

	// Return the state and UUID from the leader's response.
	status, err := client.GetVolumeLinkStatus(ctx, link)
	require.NoError(t, err)
	require.Equal(t, VolumeLinkStateCompleted, status.State)
	require.Equal(t, "uuid", status.LinkUUID)

	// A client for another cell must reject the request before the RPC.
	client.zoneID = "another-cell"
	_, err = client.GetVolumeLinkStatus(ctx, link)
	require.ErrorIs(t, err, task_errors.NewEmptyNonRetriableError())
	require.Equal(t, 1, actions)
}

func TestCreateVolumeLinkTargetRecoversLostReply(t *testing.T) {
	for _, test := range []struct {
		name                 string
		followerDiskID       string
		followerCellID       string
		sourceTag            string
		baseDiskID           string
		baseDiskCheckpointID string
	}{
		{
			name:           "cross-cell",
			followerDiskID: "follower",
			followerCellID: "target-cell",
			sourceTag:      "source-cell/leader",
		},
		{
			name:           "same-cell",
			followerDiskID: "leader-copy",
			followerCellID: "source-cell",
			sourceTag:      "leader",
		},
		{
			name:                 "overlay",
			followerDiskID:       "follower",
			followerCellID:       "target-cell",
			sourceTag:            "source-cell/leader",
			baseDiskID:           "base-disk",
			baseDiskCheckpointID: "base-checkpoint",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Prepare the leader and a follower that is initially absent.
			ctx := context.Background()
			link := VolumeLink{
				LeaderDiskID:   "leader",
				LeaderCellID:   "source-cell",
				FollowerDiskID: test.followerDiskID,
				FollowerCellID: test.followerCellID,
			}
			source := &protos.TVolume{
				DiskId:               "leader",
				BlockSize:            4096,
				BlocksCount:          1024,
				StorageMediaKind:     core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
				CloudId:              "cloud",
				FolderId:             "folder",
				TabletVersion:        1,
				PartitionsCount:      4,
				IsSystem:             true,
				ProjectId:            "project",
				ChannelsCount:        3,
				BaseDiskId:           test.baseDiskID,
				BaseDiskCheckpointId: test.baseDiskCheckpointID,
			}
			var target *protos.TVolume
			creates := 0
			stateSaves := 0
			saveState := func() error {
				stateSaves++
				return nil
			}

			describeSource := func(
				request *protos.TDescribeVolumeRequest,
			) (*protos.TDescribeVolumeResponse, error) {

				require.Equal(t, link.LeaderDiskID, request.DiskId)
				require.True(t, request.GetHeaders().GetExactDiskIdMatch())
				return &protos.TDescribeVolumeResponse{Volume: source}, nil
			}

			impl := &volumeLinkTestClient{
				describe: func(
					request *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {

					if link.LeaderCellID == link.FollowerCellID &&
						request.DiskId == link.LeaderDiskID {

						return describeSource(request)
					}

					require.Equal(t, link.FollowerDiskID, request.DiskId)
					require.True(
						t,
						request.GetHeaders().GetExactDiskIdMatch(),
					)
					if target == nil {
						return nil, &nbs_client.ClientError{
							Code: nbs_client.E_NOT_FOUND,
						}
					}

					return &protos.TDescribeVolumeResponse{
						Volume: target,
					}, nil
				},
				create: func(
					request *protos.TCreateVolumeRequest,
				) (*protos.TCreateVolumeResponse, error) {

					// Confirm the generation before copying source properties.
					require.Equal(t, 1, stateSaves)
					creates++
					require.Equal(t, link.FollowerDiskID, request.DiskId)
					require.Zero(t, request.FillGeneration)
					require.Equal(t, source.BlockSize, request.BlockSize)
					require.Equal(t, source.BlocksCount, request.BlocksCount)
					require.Equal(
						t,
						source.StorageMediaKind,
						request.StorageMediaKind,
					)
					require.Equal(t, source.CloudId, request.CloudId)
					require.Equal(t, source.FolderId, request.FolderId)
					require.Equal(
						t,
						source.PartitionsCount,
						request.PartitionsCount,
					)
					require.Equal(t, source.TabletVersion, request.TabletVersion)
					require.Equal(t, source.IsSystem, request.IsSystem)
					require.Equal(t, source.ProjectId, request.ProjectId)
					require.Equal(t, source.ChannelsCount, request.ChannelsCount)

					// Overlay sources are copied into standalone targets.
					require.Empty(t, request.BaseDiskId)
					require.Empty(t, request.BaseDiskCheckpointId)

					// Create the volume and simulate losing the success reply.
					target = &protos.TVolume{
						DiskId:      request.DiskId,
						BlockSize:   request.BlockSize,
						BlocksCount: request.BlocksCount,
						Tags:        make(map[string]string),
					}
					for _, tag := range strings.Split(request.TagsStr, ",") {
						key, value, ok := strings.Cut(tag, "=")
						require.True(t, ok)
						target.Tags[key] = value
					}

					return nil, &nbs_client.ClientError{
						Code: nbs_client.E_REJECTED,
					}
				},
			}
			factory := &factory{clients: map[string]client{
				link.FollowerCellID: newVolumeLinkTestClient(
					link.FollowerCellID,
					impl,
				),
			}}
			if link.LeaderCellID != link.FollowerCellID {
				factory.clients[link.LeaderCellID] = newVolumeLinkTestClient(
					link.LeaderCellID,
					&volumeLinkTestClient{describe: describeSource},
				)
			}

			// Retry after the lost reply and reuse the volume owned by the task.
			err := factory.CreateVolumeLinkTarget(ctx, saveState, link, "task-id")
			require.ErrorIs(t, err, task_errors.NewEmptyRetriableError())
			require.NoError(
				t,
				factory.CreateVolumeLinkTarget(ctx, saveState, link, "task-id"),
			)
			expectedTags := map[string]string{
				"source-disk-id":      test.sourceTag,
				"volume-link-task-id": "task-id",
			}
			require.Equal(t, expectedTags, target.Tags)

			// Reject a different owner. Existing targets skip the state save.
			err = factory.CreateVolumeLinkTarget(
				ctx,
				saveState,
				link,
				"another-task",
			)
			require.ErrorContains(t, err, "does not belong to transfer task")
			require.Equal(t, 1, creates)
			require.Equal(t, 1, stateSaves)
		})
	}
}

func TestVolumeLinkTargetRejectsChangedGeometry(t *testing.T) {
	// Prepare a correctly owned target with a different block count.
	link := VolumeLink{
		LeaderDiskID:   "leader",
		LeaderCellID:   "cell",
		FollowerDiskID: "follower",
		FollowerCellID: "cell",
	}
	source := &protos.TVolume{BlockSize: 4096, BlocksCount: 1024}
	target := &protos.TVolume{
		BlockSize:   4096,
		BlocksCount: 512,
		Tags: map[string]string{
			"source-disk-id":      "leader",
			"volume-link-task-id": "task",
		},
	}

	require.ErrorContains(
		t,
		validateVolumeLinkTarget(target, source, link, "task"),
		"geometry differs",
	)
}

func TestResolveVolumeLinkSourcePreservesPhysicalName(t *testing.T) {
	for _, test := range []struct {
		name       string
		logicalID  string
		physicalID string
		valid      bool
	}{
		{"primary", "leader", "leader", true},
		{"alternate", "leader", "leader-copy", true},
		{"unrelated", "leader", "unrelated", false},
		{"literal-suffix", "volume-copy", "volume-copy", true},
		{"extra-suffix", "volume-copy", "volume-copy-copy", false},
		{"missing-suffix", "volume-copy", "volume", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Make the ordinary lookup return a physical volume ID.
			impl := &volumeLinkTestClient{
				describe: func(
					request *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {

					require.Equal(t, test.logicalID, request.DiskId)
					require.False(
						t,
						request.GetHeaders().GetExactDiskIdMatch(),
					)
					return &protos.TDescribeVolumeResponse{
						Volume: &protos.TVolume{DiskId: test.physicalID},
					}, nil
				},
			}
			client := newVolumeLinkTestClient("cell", impl)

			// Accept only a name that NBS can resolve from the logical ID.
			actual, err := client.ResolveVolumeLinkSource(
				context.Background(),
				test.logicalID,
			)
			if test.valid {
				require.NoError(t, err)
				require.Equal(t, test.physicalID, actual)
			} else {
				require.ErrorContains(t, err, "unrelated volume")
			}
		})
	}
}

func TestDeleteVolumeLinkTargetChecksOwnershipAndExactName(t *testing.T) {
	for _, owner := range []string{"task", "another-task"} {
		t.Run(owner, func(t *testing.T) {
			// Use a shared disk ID in different cells and vary the target owner.
			link := VolumeLink{
				LeaderDiskID:   "leader",
				LeaderCellID:   "source-cell",
				FollowerDiskID: "leader",
				FollowerCellID: "target-cell",
			}
			deletes := 0
			impl := &volumeLinkTestClient{
				describe: func(
					request *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {

					require.Equal(t, "leader", request.DiskId)
					require.True(
						t,
						request.GetHeaders().GetExactDiskIdMatch(),
					)
					return &protos.TDescribeVolumeResponse{
						Volume: &protos.TVolume{
							DiskId: "leader",
							Tags: map[string]string{
								"volume-link-task-id": owner,
								"source-disk-id":      "source-cell/leader",
							},
						},
					}, nil
				},
				destroy: func(
					request *protos.TDestroyVolumeRequest,
				) (*protos.TDestroyVolumeResponse, error) {

					deletes++
					require.Equal(t, "leader", request.DiskId)
					require.True(
						t,
						request.GetHeaders().GetExactDiskIdMatch(),
					)
					require.True(t, request.Sync)
					return &protos.TDestroyVolumeResponse{}, nil
				},
			}
			factory := &factory{clients: map[string]client{
				"target-cell": newVolumeLinkTestClient("target-cell", impl),
			}}

			// Delete the exact target only when the task owns it.
			err := factory.DeleteVolumeLinkTarget(
				context.Background(),
				link,
				"task",
			)
			require.NoError(t, err)
			if owner == "task" {
				require.Equal(t, 1, deletes)
			} else {
				require.Zero(t, deletes)
			}
		})
	}
}

func TestFinalizeVolumeLinkTargetRemovesMarkersIdempotently(t *testing.T) {
	// Start with a target identified by its version and both transfer tags.
	ctx := context.Background()
	link := VolumeLink{
		LeaderDiskID:   "leader",
		LeaderCellID:   "source-cell",
		FollowerDiskID: "leader",
		FollowerCellID: "target-cell",
	}
	volume := &protos.TVolume{
		DiskId:        "leader",
		ConfigVersion: 7,
		Tags: map[string]string{
			"volume-link-task-id": "task",
			"source-disk-id":      "source-cell/leader",
		},
	}
	actions := 0
	describes := 0
	impl := &volumeLinkTestClient{
		describe: func(
			request *protos.TDescribeVolumeRequest,
		) (*protos.TDescribeVolumeResponse, error) {

			describes++
			require.Equal(t, "leader", request.DiskId)
			require.True(t, request.GetHeaders().GetExactDiskIdMatch())
			return &protos.TDescribeVolumeResponse{Volume: volume}, nil
		},
		action: func(
			request *protos.TExecuteActionRequest,
		) (*protos.TExecuteActionResponse, error) {

			// Check the exact target, config version and tags sent to NBS.
			actions++
			require.Equal(t, "ModifyTags", request.Action)
			require.True(t, request.GetHeaders().GetExactDiskIdMatch())
			var input struct {
				DiskID        string   `json:"DiskId"`
				ConfigVersion uint32   `json:"ConfigVersion"`
				TagsToRemove  []string `json:"TagsToRemove"`
			}
			require.NoError(t, json.Unmarshal(request.Input, &input))
			require.Equal(t, "leader", input.DiskID)
			require.Equal(t, uint32(7), input.ConfigVersion)
			expectedTags := []string{
				"source-disk-id=source-cell/leader",
				"volume-link-task-id=task",
			}
			require.ElementsMatch(t, expectedTags, input.TagsToRemove)

			for _, tag := range input.TagsToRemove {
				key, _, _ := strings.Cut(tag, "=")
				delete(volume.Tags, key)
			}

			return &protos.TExecuteActionResponse{Output: []byte(`{}`)}, nil
		},
	}
	factory := &factory{clients: map[string]client{
		"target-cell": newVolumeLinkTestClient("target-cell", impl),
	}}

	// The first finalization removes both tags.
	require.NoError(t, factory.FinalizeVolumeLinkTarget(ctx, link, "task"))
	require.Empty(t, volume.Tags)
	require.Equal(t, 1, describes)

	// Repeating finalization only reads the target.
	require.NoError(t, factory.FinalizeVolumeLinkTarget(ctx, link, "task"))
	require.Equal(t, 1, actions)
	require.Equal(t, 2, describes)
}

func TestVolumeLinkAdapterClassifiesPermanentClientErrors(t *testing.T) {
	link := VolumeLink{
		LeaderDiskID:   "leader",
		LeaderCellID:   "source-cell",
		FollowerDiskID: "follower",
		FollowerCellID: "target-cell",
	}
	for _, code := range []uint32{
		nbs_client.E_ARGUMENT,
		nbs_client.E_NOT_IMPLEMENTED,
	} {
		// Have the SDK report a permanent error from the NBS action.
		impl := &volumeLinkTestClient{
			action: func(
				request *protos.TExecuteActionRequest,
			) (*protos.TExecuteActionResponse, error) {

				require.True(t, request.GetHeaders().GetExactDiskIdMatch())
				return nil, &nbs_client.ClientError{Code: code}
			},
		}
		client := newVolumeLinkTestClient("source-cell", impl)

		// The task framework must receive a non-retriable error.
		_, err := client.GetVolumeLinkStatus(context.Background(), link)
		require.ErrorIs(t, err, task_errors.NewEmptyNonRetriableError())
	}
}

func TestFinalizeVolumeLinkTargetRechecksOwnershipAfterConflict(t *testing.T) {
	for _, test := range []struct {
		name         string
		ownerChanged bool
	}{
		{"same-owner", false},
		{"owner-changed", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Prepare a target that changes while ModifyTags is in progress.
			link := VolumeLink{
				LeaderDiskID:   "leader",
				LeaderCellID:   "source-cell",
				FollowerDiskID: "leader",
				FollowerCellID: "target-cell",
			}
			volume := &protos.TVolume{
				DiskId:        "leader",
				ConfigVersion: 7,
				Tags: map[string]string{
					"volume-link-task-id": "task",
					"source-disk-id":      "source-cell/leader",
				},
			}
			describes, actions := 0, 0
			impl := &volumeLinkTestClient{
				describe: func(
					request *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {

					describes++
					require.Equal(t, "leader", request.DiskId)
					require.True(
						t,
						request.GetHeaders().GetExactDiskIdMatch(),
					)
					return &protos.TDescribeVolumeResponse{
						Volume: volume,
					}, nil
				},
				action: func(
					request *protos.TExecuteActionRequest,
				) (*protos.TExecuteActionResponse, error) {

					actions++
					require.Equal(t, "ModifyTags", request.Action)
					require.True(
						t,
						request.GetHeaders().GetExactDiskIdMatch(),
					)
					var input struct {
						ConfigVersion uint32 `json:"ConfigVersion"`
					}
					require.NoError(t, json.Unmarshal(request.Input, &input))
					require.Equal(t, volume.ConfigVersion, input.ConfigVersion)

					// Fail the first update with a config version conflict.
					if actions == 1 {
						volume.ConfigVersion++
						if test.ownerChanged {
							volume.Tags["volume-link-task-id"] = "another-task"
						}

						return nil, &nbs_client.ClientError{
							Code: nbs_client.E_ABORTED,
						}
					}

					delete(volume.Tags, "volume-link-task-id")
					delete(volume.Tags, "source-disk-id")
					return &protos.TExecuteActionResponse{
						Output: []byte(`{}`),
					}, nil
				},
			}
			factory := &factory{clients: map[string]client{
				"target-cell": newVolumeLinkTestClient("target-cell", impl),
			}}

			// Retry with the new config version only if ownership is unchanged.
			err := factory.FinalizeVolumeLinkTarget(
				context.Background(),
				link,
				"task",
			)
			require.Equal(t, 2, describes)
			if test.ownerChanged {
				require.ErrorContains(t, err, "ownership changed")
				require.Equal(t, 1, actions)
				require.Equal(t, "another-task", volume.Tags["volume-link-task-id"])
			} else {
				require.NoError(t, err)
				require.Equal(t, 2, actions)
				require.Empty(t, volume.Tags)
			}
		})
	}
}

func TestParseVolumeLinkStatusIgnoresUnusedProgress(t *testing.T) {
	status, err := parseVolumeLinkStatus([]byte(
		`{"status":"LINK_STATUS_PREPARING","linkUUID":"uuid",` +
			`"migratedBytes":"not-a-number"}`,
	))
	require.NoError(t, err)
	expected := VolumeLinkStatus{
		State:    VolumeLinkStatePreparing,
		LinkUUID: "uuid",
	}
	require.Equal(t, expected, status)
}

func TestCreateVolumeLinkTargetRequiresCurrentGeneration(t *testing.T) {
	for _, test := range []struct {
		name         string
		missingSaver bool
	}{
		{"obsolete-generation", false},
		{"missing-state-saver", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Report a valid source and an absent follower.
			link := VolumeLink{
				LeaderDiskID:   "leader",
				LeaderCellID:   "source-cell",
				FollowerDiskID: "follower",
				FollowerCellID: "target-cell",
			}
			source := &protos.TVolume{
				DiskId:           link.LeaderDiskID,
				BlockSize:        4096,
				BlocksCount:      1024,
				StorageMediaKind: core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
			}
			describes, creates, stateSaves := 0, 0, 0
			impl := &volumeLinkTestClient{
				describe: func(
					request *protos.TDescribeVolumeRequest,
				) (*protos.TDescribeVolumeResponse, error) {

					describes++
					if request.DiskId == link.LeaderDiskID {
						return &protos.TDescribeVolumeResponse{
							Volume: source,
						}, nil
					}

					require.Equal(t, link.FollowerDiskID, request.DiskId)
					return nil, &nbs_client.ClientError{
						Code: nbs_client.E_NOT_FOUND,
					}
				},
				create: func(
					*protos.TCreateVolumeRequest,
				) (*protos.TCreateVolumeResponse, error) {

					creates++
					return &protos.TCreateVolumeResponse{}, nil
				},
			}
			factory := &factory{clients: map[string]client{
				link.LeaderCellID: newVolumeLinkTestClient(
					link.LeaderCellID,
					impl,
				),
				link.FollowerCellID: newVolumeLinkTestClient(
					link.FollowerCellID,
					impl,
				),
			}}

			// Simulate a generation change after the two Describe calls.
			failure := task_errors.NewWrongGenerationError()
			var saveState func() error
			if !test.missingSaver {
				saveState = func() error {
					stateSaves++
					require.Equal(t, 2, describes)
					return failure
				}
			}

			// Neither a missing saver nor a stale task may issue CreateVolume.
			err := factory.CreateVolumeLinkTarget(
				context.Background(),
				saveState,
				link,
				"task-id",
			)
			if test.missingSaver {
				require.ErrorContains(t, err, "state saver must be specified")
				require.Zero(t, describes)
				require.Zero(t, stateSaves)
			} else {
				require.ErrorIs(t, err, failure)
				require.Equal(t, 1, stateSaves)
			}

			require.Zero(t, creates)
		})
	}
}
