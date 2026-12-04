package common

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	zones_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// Checkpoints of a disabled zone are gone together with it.
func TestCancelCheckpointCreationInDisabledZone(t *testing.T) {
	ctx := context.Background()
	scheduler := tasks_mocks.NewSchedulerMock()
	underlyingFactory := nbs_mocks.NewFactoryMock()

	nbsFactory := zones.NewNBSFactory(
		underlyingFactory,
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones: []string{"zone"},
		}),
		nil, // deletionQueue
	)
	nbsClient, err := nbsFactory.GetClient(ctx, "zone")
	require.NoError(t, err)

	checkpointID, err := CancelCheckpointCreation(
		ctx,
		scheduler,
		nbsClient,
		&types.Disk{ZoneId: "zone", DiskId: "disk"},
		"snapshot",
		"task",
		true, // retryBrokenDRBasedDiskCheckpoint
	)
	require.NoError(t, err)
	require.Empty(t, checkpointID)
	mock.AssertExpectationsForObjects(t, scheduler, underlyingFactory)
}

// The disk of a temporarily unavailable zone can't be described, so both
// kinds of checkpoints are released when the disk registry based checkpoint
// may exist.
func TestCancelCheckpointCreationInUnavailableZone(t *testing.T) {
	for _, retryBrokenDRBasedDiskCheckpoint := range []bool{false, true} {
		ctx := logging.SetLogger(
			context.Background(),
			logging.NewStderrLogger(logging.DebugLevel),
		)
		scheduler := tasks_mocks.NewSchedulerMock()
		queue := zones_mocks.NewDeletionQueueMock()

		nbsFactory := zones.NewNBSFactory(
			nbs_mocks.NewFactoryMock(),
			zones.NewPolicy(&server_config.DisabledZonesConfig{
				UnavailableZones: []string{"zone"},
			}),
			queue,
		)
		nbsClient, err := nbsFactory.GetClient(ctx, "zone")
		require.NoError(t, err)

		expectedCheckpointID := "snapshot"
		if retryBrokenDRBasedDiskCheckpoint {
			queue.On("Put", mock.Anything, zones.DeletionEntry{
				ZoneID: "zone",
				Kind:   zones.DeletionKindCheckpoint,
				ID:     "disk/snapshot",
				Payload: zones.DeletionPayload{
					ResourceID:   "disk",
					CheckpointID: "snapshot",
				},
			}).Return(nil).Once()

			scheduler.On(
				"ScheduleTask",
				mock.Anything,
				"dataplane.CreateDRBasedDiskCheckpoint",
				mock.Anything, // description
				mock.Anything,
			).Return("checkpoint_task", nil).Once()
			scheduler.On("CancelTask", ctx, "checkpoint_task").
				Return(true, nil).Once()
			scheduler.On("WaitTaskEnded", ctx, "checkpoint_task").
				Return(nil).Once()
			scheduler.On("GetTaskMetadata", ctx, "checkpoint_task").Return(
				&dataplane_protos.CreateDRBasedDiskCheckpointMetadata{
					CheckpointId: "snapshot_1",
				},
				nil,
			).Once()
			expectedCheckpointID = "snapshot_1"
		}

		checkpointID, err := CancelCheckpointCreation(
			ctx,
			scheduler,
			nbsClient,
			&types.Disk{ZoneId: "zone", DiskId: "disk"},
			"snapshot",
			"task",
			retryBrokenDRBasedDiskCheckpoint,
		)
		require.NoError(t, err)
		require.Equal(t, expectedCheckpointID, checkpointID)
		mock.AssertExpectationsForObjects(t, scheduler, queue)
	}
}
