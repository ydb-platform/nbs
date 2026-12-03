package dataplane

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestCheckReplicateProgress(t *testing.T) {
	ctx := newContext()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("TestCheckReplicateProgress_Task")

	task := replicateDiskTask{
		config: new(config.DataplaneConfig),
		state:  new(protos.ReplicateDiskTaskState),
	}

	uselessItersBeforeAbort := uint32(5)
	task.config.UselessReplicationIterationsBeforeAbort = &uselessItersBeforeAbort

	require.EqualValues(t, 0, task.state.MeasuredSecondsRemaining)
	require.EqualValues(t, 0, task.state.Iteration)

	require.NoError(t, task.checkReplicationProgress(ctx, execCtx))
	require.EqualValues(t, math.MaxInt64, task.state.MeasuredSecondsRemaining)

	task.state.Iteration = 1
	task.state.MeasuredSecondsRemaining = 0
	require.NoError(t, task.checkReplicationProgress(ctx, execCtx))
	require.EqualValues(t, math.MaxInt64, task.state.MeasuredSecondsRemaining)

	task.state.SecondsRemaining = 10

	require.NoError(t, task.checkReplicationProgress(ctx, execCtx))
	require.EqualValues(t, math.MaxInt64, task.state.MeasuredSecondsRemaining)

	task.state.Iteration = uselessItersBeforeAbort
	require.NoError(t, task.checkReplicationProgress(ctx, execCtx))
	require.EqualValues(t, 10, task.state.MeasuredSecondsRemaining)

	task.state.Iteration = 2 * uselessItersBeforeAbort
	task.state.SecondsRemaining = 11
	require.Error(t, task.checkReplicationProgress(ctx, execCtx))

	uselessItersBeforeAbort = 0
	task.state.SecondsRemaining = 12
	require.NoError(t, task.checkReplicationProgress(ctx, execCtx))
}

////////////////////////////////////////////////////////////////////////////////

const (
	testReplicateTaskID         = "TestReplicateDiskTask_Task"
	testReplicateSrcZoneID      = "zone-a"
	testReplicateSrcDiskID      = "src-disk"
	testReplicateBandwidthMiBs  = uint64(200)
	testReplicateThresholdSecs  = int64(300)
	testReplicateStaleEstimate  = int64(1 << 20)
	testReplicateBytesPerSecond = testReplicateBandwidthMiBs << 20
)

func newReplicateDiskTaskForFreezeTest(
	iteration uint32,
	isReplicationBetweenCells bool,
) (*replicateDiskTask, *nbs_mocks.ClientMock, *tasks_mocks.ExecutionContextMock) {

	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return(testReplicateTaskID)
	execCtx.On("SaveState", mock.Anything).Return(nil)

	nbsClient := nbs_mocks.NewClientMock()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsFactory.On("GetClient", mock.Anything, testReplicateSrcZoneID).Return(
		nbsClient,
		nil,
	)

	bandwidthMiBs := testReplicateBandwidthMiBs
	threshold := testReplicateThresholdSecs

	task := &replicateDiskTask{
		config: &config.DataplaneConfig{
			ReplicationBetweenCellsSecondsRemainingThreshold: &threshold,
		},
		performanceConfig: &performance_config.PerformanceConfig{
			TransferFromDiskToDiskBandwidthMiBs: &bandwidthMiBs,
		},
		nbsFactory: nbsFactory,
		request: &protos.ReplicateDiskTaskRequest{
			SrcDisk: &types.Disk{
				ZoneId: testReplicateSrcZoneID,
				DiskId: testReplicateSrcDiskID,
			},
			IsReplicationBetweenCells: isReplicationBetweenCells,
		},
		state: &protos.ReplicateDiskTaskState{
			Iteration: iteration,
			// Stale estimate saved during the previous pass. It was measured
			// against the lower checkpoint of that pass and includes the data
			// which has already been replicated.
			SecondsRemaining: testReplicateStaleEstimate,
		},
	}

	return task, nbsClient, execCtx
}

func expectChangedBytesFromLastCheckpoint(
	nbsClient *nbs_mocks.ClientMock,
	iteration uint32,
	changedBytes uint64,
) {

	// The last fully replicated checkpoint is the upper checkpoint of the
	// previous pass, i.e. the current checkpoint of the new iteration.
	nbsClient.On(
		"GetChangedBytes",
		mock.Anything,
		testReplicateSrcDiskID,
		fmt.Sprintf("replicate_%v_%v", testReplicateTaskID, iteration),
		"",    // checkpointID, live disk
		false, // ignoreBaseDisk
		uint64(0),
	).Return(changedBytes, nil).Once()
}

func assertChangedBytesNotRequested(
	t *testing.T,
	nbsClient *nbs_mocks.ClientMock,
) {

	nbsClient.AssertNotCalled(
		t,
		"GetChangedBytes",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	)
}

func TestShouldFinishReplicationBetweenCellsWhenNothingChangedSinceLastCheckpoint(
	t *testing.T,
) {

	ctx := newContext()
	task, nbsClient, execCtx := newReplicateDiskTaskForFreezeTest(1, true)
	expectChangedBytesFromLastCheckpoint(nbsClient, 1, 0)

	finish, err := task.shouldFinishReplicationBetweenCells(ctx, execCtx)
	require.NoError(t, err)
	require.True(t, finish)
	require.EqualValues(t, 0, task.state.SecondsRemaining)
	nbsClient.AssertExpectations(t)
}

func TestShouldNotFinishReplicationBetweenCellsWhenDeltaIsAboveThreshold(
	t *testing.T,
) {

	ctx := newContext()
	task, nbsClient, execCtx := newReplicateDiskTaskForFreezeTest(2, true)

	expectedSeconds := testReplicateThresholdSecs + 100
	changedBytes := uint64(expectedSeconds) * testReplicateBytesPerSecond
	expectChangedBytesFromLastCheckpoint(nbsClient, 2, changedBytes)

	finish, err := task.shouldFinishReplicationBetweenCells(ctx, execCtx)
	require.NoError(t, err)
	require.False(t, finish)
	require.EqualValues(t, expectedSeconds, task.state.SecondsRemaining)
	nbsClient.AssertExpectations(t)
}

func TestShouldNotFinishReplicationBetweenCellsBeforeFirstPassCompletes(
	t *testing.T,
) {

	ctx := newContext()
	task, nbsClient, execCtx := newReplicateDiskTaskForFreezeTest(0, true)

	finish, err := task.shouldFinishReplicationBetweenCells(ctx, execCtx)
	require.NoError(t, err)
	require.False(t, finish)
	assertChangedBytesNotRequested(t, nbsClient)
}

func TestShouldNotFinishReplicationWithinOneCell(t *testing.T) {
	ctx := newContext()
	task, nbsClient, execCtx := newReplicateDiskTaskForFreezeTest(1, false)

	finish, err := task.shouldFinishReplicationBetweenCells(ctx, execCtx)
	require.NoError(t, err)
	require.False(t, finish)
	assertChangedBytesNotRequested(t, nbsClient)
}
