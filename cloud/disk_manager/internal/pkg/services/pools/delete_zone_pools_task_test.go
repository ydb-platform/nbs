package pools

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	pools_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/mocks"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// Pools of the zone are deleted until there are none: a pool may be
// configured again after it has been deleted. Pools of other zones are not
// touched.
func TestDeleteZonePoolsTask(t *testing.T) {
	ctx := newContext()
	s := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("task")
	execCtx.On("SaveState", ctx).Return(nil)

	task := &deleteZonePoolsTask{
		scheduler:  scheduler,
		storage:    s,
		zonePolicy: newZonePolicy("zone"),
		request:    &protos.DeleteZonePoolsRequest{ZoneId: "zone"},
		state:      &protos.DeleteZonePoolsTaskState{},
	}

	expectDeletion := func(imageID string, generation int, taskID string) {
		scheduler.On(
			"ScheduleTask",
			headers.SetIncomingIdempotencyKey(
				ctx,
				fmt.Sprintf("task_%v_%v", imageID, generation),
			),
			"pools.DeletePool",
			mock.Anything, // description
			mock.MatchedBy(func(request *protos.DeletePoolRequest) bool {
				return request.ImageId == imageID && request.ZoneId == "zone"
			}),
		).Return(taskID, nil).Once()
		scheduler.On("WaitTask", ctx, execCtx, taskID).Return(nil, nil).Once()
	}

	otherPool := pools_storage.PoolInfo{ImageID: "image-2", ZoneID: "other"}

	s.On("GetReadyPoolInfos", ctx).Return([]pools_storage.PoolInfo{
		{ImageID: "image-1", ZoneID: "zone"},
		otherPool,
		{ImageID: "image-3", ZoneID: "zone"},
	}, nil).Once()
	expectDeletion("image-1", 1, "delete-1")
	expectDeletion("image-3", 1, "delete-3")

	// One of the pools is configured again meanwhile.
	s.On("GetReadyPoolInfos", ctx).Return([]pools_storage.PoolInfo{
		otherPool,
		{ImageID: "image-3", ZoneID: "zone"},
	}, nil).Once()
	expectDeletion("image-3", 2, "delete-3-again")

	s.On("GetReadyPoolInfos", ctx).
		Return([]pools_storage.PoolInfo{otherPool}, nil).Once()

	require.NoError(t, task.Run(ctx, execCtx))
	require.Empty(t, task.state.ImageIds)
	mock.AssertExpectationsForObjects(t, s, scheduler, execCtx)
}

// The task goes on with the pass that is saved in its state: deletion tasks
// of this pass are not scheduled twice.
func TestDeleteZonePoolsTaskResumesSavedPass(t *testing.T) {
	ctx := newContext()
	s := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("task")
	execCtx.On("SaveState", ctx).Return(nil)

	task := &deleteZonePoolsTask{
		scheduler:  scheduler,
		storage:    s,
		zonePolicy: newZonePolicy("zone"),
		request:    &protos.DeleteZonePoolsRequest{ZoneId: "zone"},
		state: &protos.DeleteZonePoolsTaskState{
			ImageIds:   []string{"image-1"},
			Generation: 5,
		},
	}

	scheduler.On(
		"ScheduleTask",
		headers.SetIncomingIdempotencyKey(ctx, "task_image-1_5"),
		"pools.DeletePool",
		mock.Anything, // description
		mock.Anything, // request
	).Return("delete-1", nil).Once()
	scheduler.On("WaitTask", ctx, execCtx, "delete-1").Return(nil, nil).Once()
	s.On("GetReadyPoolInfos", ctx).
		Return([]pools_storage.PoolInfo{}, nil).Once()

	require.NoError(t, task.Run(ctx, execCtx))
	mock.AssertExpectationsForObjects(t, s, scheduler, execCtx)
}

// Pools of a zone are deleted only when the zone is disabled in the config
// of the host that runs the task.
func TestDeleteZonePoolsTaskInZoneThatIsNotDisabled(t *testing.T) {
	ctx := newContext()
	s := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := &deleteZonePoolsTask{
		scheduler:  scheduler,
		storage:    s,
		zonePolicy: newZonePolicy("other"),
		request:    &protos.DeleteZonePoolsRequest{ZoneId: "zone"},
		state:      &protos.DeleteZonePoolsTaskState{},
	}

	err := task.Run(ctx, execCtx)
	require.True(
		t,
		task_errors.Is(err, task_errors.NewEmptyRetriableError()),
		"%v",
		err,
	)
	mock.AssertExpectationsForObjects(t, s, scheduler, execCtx)
}
