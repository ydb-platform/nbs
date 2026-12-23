package common

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// Checkpoints of a disabled zone are gone together with it.
func TestCancelCheckpointCreationInDisabledZone(t *testing.T) {
	ctx := context.Background()
	scheduler := tasks_mocks.NewSchedulerMock()
	nbsFactory := nbs_mocks.NewFactoryMock()

	nbsFactory.On("GetClient", ctx, "zone").
		Return(nil, zones.NewZoneError("zone", zones.Disabled)).Once()

	checkpointIDs, err := CancelCheckpointCreation(
		ctx,
		scheduler,
		nbsFactory,
		&types.Disk{ZoneId: "zone", DiskId: "disk"},
		"snapshot",
		"task",
		true, // retryBrokenDRBasedDiskCheckpoint
	)
	require.NoError(t, err)
	require.Empty(t, checkpointIDs)
	mock.AssertExpectationsForObjects(t, scheduler, nbsFactory)
}

// The disk of a temporarily unavailable zone can't be described, so both
// possible checkpoints are returned for deletion.
func TestCancelCheckpointCreationInUnavailableZone(t *testing.T) {
	testCases := []struct {
		name                             string
		retryBrokenDRBasedDiskCheckpoint bool
		expected                         []string
	}{
		{
			name:     "without retries of disk registry based checkpoints",
			expected: []string{"snapshot"},
		},
		{
			name:                             "with retries of disk registry based checkpoints",
			retryBrokenDRBasedDiskCheckpoint: true,
			expected:                         []string{"snapshot", "snapshot_1"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			scheduler := tasks_mocks.NewSchedulerMock()

			nbsFactory := nbs_mocks.NewFactoryMock()
			nbsFactory.On("GetClient", ctx, "zone").
				Return(nil, zones.NewZoneError("zone", zones.Unavailable)).Once()

			if testCase.retryBrokenDRBasedDiskCheckpoint {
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
			}

			checkpointIDs, err := CancelCheckpointCreation(
				ctx,
				scheduler,
				nbsFactory,
				&types.Disk{ZoneId: "zone", DiskId: "disk"},
				"snapshot",
				"task",
				testCase.retryBrokenDRBasedDiskCheckpoint,
			)
			require.NoError(t, err)
			require.Equal(t, testCase.expected, checkpointIDs)
			mock.AssertExpectationsForObjects(t, scheduler, nbsFactory)
		})
	}
}
