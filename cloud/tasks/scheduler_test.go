package tasks

import (
	"context"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/golang/protobuf/ptypes/timestamp"
	"github.com/golang/protobuf/ptypes/wrappers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	metrics_empty "github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/storage/mocks"
	"github.com/ydb-platform/nbs/library/go/test/assertpb"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

func defaultConfig() *tasks_config.TasksConfig {
	pollForTaskUpdatesPeriod := "100ms"
	taskWaitingTimeout := "500ms"
	scheduleRegularTasksPeriodMin := "100ms"
	scheduleRegularTasksPeriodMax := "200ms"
	endedTaskExpirationTimeout := "1s"
	clearEndedTasksTaskScheduleInterval := "1s"

	return &tasks_config.TasksConfig{
		PollForTaskUpdatesPeriod:            &pollForTaskUpdatesPeriod,
		TaskWaitingTimeout:                  &taskWaitingTimeout,
		ScheduleRegularTasksPeriodMin:       &scheduleRegularTasksPeriodMin,
		ScheduleRegularTasksPeriodMax:       &scheduleRegularTasksPeriodMax,
		EndedTaskExpirationTimeout:          &endedTaskExpirationTimeout,
		ClearEndedTasksTaskScheduleInterval: &clearEndedTasksTaskScheduleInterval,
	}
}

////////////////////////////////////////////////////////////////////////////////

// It's impossible to use ExecutionContextMock from mocks/, because of circular
// package dependency.
type executionContextMock struct {
	mock.Mock
}

func (c *executionContextMock) SaveState(ctx context.Context) error {
	args := c.Called(ctx)
	return args.Error(0)
}

func (c *executionContextMock) SaveStateWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	args := c.Called(ctx, preparation)
	return args.Error(0)
}

func (c *executionContextMock) GetTaskType() string {
	args := c.Called()
	return args.String(0)
}

func (c *executionContextMock) GetTaskID() string {
	args := c.Called()
	return args.String(0)
}

func (c *executionContextMock) IsNonCancellable() bool {
	args := c.Called()
	return args.Bool(0)
}

func (c *executionContextMock) AddTaskDependency(
	ctx context.Context,
	taskID string,
) error {

	args := c.Called(ctx, taskID)
	return args.Error(0)
}

func (c *executionContextMock) IsHanging() bool {
	args := c.Called()
	return args.Bool(0)
}

func (c *executionContextMock) SetEstimatedInflightDuration(estimatedInflightDuration time.Duration) {
	c.Called(estimatedInflightDuration)
}

func (c *executionContextMock) SetEstimatedStallingDuration(estimatedStallingDuration time.Duration) {
	c.Called(estimatedStallingDuration)
}

func (c *executionContextMock) HasEvent(ctx context.Context, event int64) bool {
	args := c.Called(ctx, event)
	return args.Bool(0)
}

func (c *executionContextMock) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	args := c.Called(ctx, preparation)
	return args.Error(0)
}

func (c *executionContextMock) FinishCancellationWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	args := c.Called(ctx, preparation)
	return args.Error(0)
}

func (c *executionContextMock) FinishWithNonCancellableErrorAndPreparation(
	ctx context.Context,
	taskError error,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	args := c.Called(ctx, taskError, preparation)
	return args.Error(0)
}

func newExecutionContextMock() ExecutionContext {
	execCtx := &executionContextMock{}
	execCtx.On("GetTaskID").Return("toplevel_task_id")
	return execCtx
}

////////////////////////////////////////////////////////////////////////////////

func TestSchedulerScheduleTask(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	request := &wrappers.UInt64Value{
		Value: 123,
	}
	marshalledRequest, err := proto.Marshal(request)
	require.NoError(t, err)

	storage.On("CreateTask", mock.Anything, mock.MatchedBy(func(state tasks_storage.TaskState) bool {
		ok := true
		ok = assert.Zero(t, state.ID) && ok
		ok = assert.Equal(t, "task", state.TaskType) && ok
		ok = assert.Equal(t, "Some task", state.Description) && ok
		ok = assert.EqualValues(t, 0, state.GenerationID) && ok
		ok = assert.Equal(t, tasks_storage.TaskStatusReadyToRun, state.Status) && ok
		ok = assert.Equal(t, grpc_codes.OK, state.ErrorCode) && ok
		ok = assert.Equal(t, "", state.ErrorMessage) && ok
		ok = assert.Equal(t, marshalledRequest, state.Request) && ok
		ok = assert.Zero(t, state.ReceivedAt) && ok
		ok = assert.Zero(t, state.AvailableAt) && ok
		ok = assert.Equal(t, "", state.ZoneID) && ok
		return ok
	})).Return("taskID", nil)

	taskID, err := scheduler.ScheduleTask(
		ctx,
		"task",
		"Some task",
		request,
	)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assert.Equal(t, "taskID", taskID)
}

func TestSchedulerScheduleTaskAt(t *testing.T) {
	ctx := headers.SetIncomingIdempotencyKey(newContext(), "key")
	storage := mocks.NewStorageMock()
	s := &scheduler{storage: storage}
	request := &wrappers.UInt64Value{Value: 123}
	data, err := proto.Marshal(request)
	require.NoError(t, err)

	// ReceivedAt keeps its sub-microsecond precision. Rounding NotBefore
	// up to YDB's microsecond precision can cross a second boundary.
	base := time.Now().Truncate(time.Second)
	receivedAt := base.Add(time.Nanosecond)
	deadline := base.Add(time.Hour)
	for _, fraction := range []time.Duration{
		0,
		time.Nanosecond,
		time.Microsecond - time.Nanosecond,
		time.Microsecond,
		time.Second - time.Nanosecond,
	} {
		timing := TaskScheduleTiming{
			ReceivedAt: receivedAt,
			NotBefore:  deadline.Add(fraction),
		}
		storage.On("CreateTask", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			state := args.Get(1).(tasks_storage.TaskState)
			require.Equal(t, "task", state.TaskType)
			require.Equal(t, "key", state.IdempotencyKey)
			require.Equal(t, data, state.Request)
			require.Equal(t, tasks_storage.TaskStatusReadyToRun, state.Status)
			require.Equal(t, receivedAt, state.ReceivedAt)
			require.Zero(t, time.Duration(state.AvailableAt.Nanosecond())%time.Microsecond)
			diff := state.AvailableAt.Sub(timing.NotBefore)
			require.GreaterOrEqual(t, diff, time.Duration(0))
			require.Less(t, diff, time.Microsecond)
		}).Return("taskID", nil).Once()
		id, err := s.ScheduleTaskAt(ctx, "task", "", timing, request)
		require.NoError(t, err)
		require.Equal(t, "taskID", id)
	}
	storage.AssertExpectations(t)
}

func TestSchedulerScheduleZonalTask(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	request := &wrappers.UInt64Value{
		Value: 123,
	}
	marshalledRequest, err := proto.Marshal(request)
	require.NoError(t, err)

	storage.On("CreateTask", mock.Anything, mock.MatchedBy(func(state tasks_storage.TaskState) bool {
		ok := true
		ok = assert.Zero(t, state.ID) && ok
		ok = assert.Equal(t, "task", state.TaskType) && ok
		ok = assert.Equal(t, "Some task", state.Description) && ok
		ok = assert.EqualValues(t, 0, state.GenerationID) && ok
		ok = assert.Equal(t, tasks_storage.TaskStatusReadyToRun, state.Status) && ok
		ok = assert.Equal(t, grpc_codes.OK, state.ErrorCode) && ok
		ok = assert.Equal(t, "", state.ErrorMessage) && ok
		ok = assert.Equal(t, marshalledRequest, state.Request) && ok
		ok = assert.Zero(t, state.ReceivedAt) && ok
		ok = assert.Zero(t, state.AvailableAt) && ok
		ok = assert.Equal(t, "zone", state.ZoneID) && ok
		return ok
	})).Return("taskID", nil)

	taskID, err := scheduler.ScheduleZonalTask(
		ctx,
		"task",
		"Some task",
		"zone",
		request,
	)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assert.Equal(t, "taskID", taskID)
}

func TestSchedulerScheduleNonCancellableTask(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	request := &wrappers.UInt64Value{
		Value: 123,
	}
	marshalledRequest, err := proto.Marshal(request)
	require.NoError(t, err)

	storage.On("CreateTask", mock.Anything, mock.MatchedBy(func(state tasks_storage.TaskState) bool {
		ok := true
		ok = assert.Zero(t, state.ID) && ok
		ok = assert.Equal(t, "task", state.TaskType) && ok
		ok = assert.Equal(t, "Some task", state.Description) && ok
		ok = assert.EqualValues(t, 0, state.GenerationID) && ok
		ok = assert.Equal(t, tasks_storage.TaskStatusReadyToRun, state.Status) && ok
		ok = assert.Equal(t, grpc_codes.OK, state.ErrorCode) && ok
		ok = assert.Equal(t, "", state.ErrorMessage) && ok
		ok = assert.Equal(t, marshalledRequest, state.Request) && ok
		ok = assert.Zero(t, state.ReceivedAt) && ok
		ok = assert.Zero(t, state.AvailableAt) && ok
		ok = assert.Equal(t, "zone", state.ZoneID) && ok
		ok = assert.True(t, state.NonCancellable) && ok
		return ok
	})).Return("taskID", nil)

	taskID, err := scheduler.ScheduleNonCancellableTask(
		ctx,
		"task",
		"Some task",
		"zone",
		request,
	)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assert.Equal(t, "taskID", taskID)
}

func TestSchedulerScheduleTaskFailOnCreateTask(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	storage.On("CreateTask", mock.Anything, mock.Anything).Return("", assert.AnError)

	taskID, err := scheduler.ScheduleTask(
		ctx,
		"task",
		"Some task",
		&empty.Empty{},
	)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.Error(t, err)
	assert.Zero(t, taskID)
}

func TestSchedulerCancelTask(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	storage.On("MarkForCancellation", mock.Anything, "taskID", mock.Anything).Return(true, nil)

	cancelling, err := scheduler.CancelTask(ctx, "taskID")
	mock.AssertExpectationsForObjects(t, storage)
	assert.NoError(t, err)
	assert.True(t, cancelling)
}

func TestSchedulerGetEndedTasks(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	scheduler, err := NewScheduler(
		ctx,
		NewRegistry(),
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	statuses := map[string]tasks_storage.TaskStatus{
		"running":    tasks_storage.TaskStatusRunning,
		"cancelling": tasks_storage.TaskStatusCancelling,
		"finished":   tasks_storage.TaskStatusFinished,
		"cancelled":  tasks_storage.TaskStatusCancelled,
	}
	for taskID, status := range statuses {
		storage.On("GetTask", mock.Anything, taskID).Return(
			tasks_storage.TaskState{ID: taskID, Status: status},
			nil,
		)
	}
	storage.On("GetTask", mock.Anything, "cleared").Return(
		tasks_storage.TaskState{},
		errors.NewNonRetriableError(errors.NewNotFoundErrorWithTaskID("cleared")),
	)

	// A cancelling task has not ended yet: its Cancel still runs.
	ended, err := scheduler.GetEndedTasks(
		ctx,
		[]string{"running", "cancelling", "finished", "cancelled", "cleared"},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"finished", "cancelled", "cleared"}, ended)
	mock.AssertExpectationsForObjects(t, storage)
}

func TestSchedulerGetTaskMetadata(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType: "task",
		Request:  []byte{1, 2, 3},
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)

	metadata, err := scheduler.GetTaskMetadata(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, metadata, &empty.Empty{})
}

func TestSchedulerGetOperationReadyToRun(t *testing.T) {
	testSchedulerGetOperationReady(t, tasks_storage.TaskStatusReadyToRun)
}

func TestSchedulerGetOperationReadyToRunDelayed(t *testing.T) {
	testSchedulerGetOperationReady(t, tasks_storage.TaskStatusReadyToRunDelayed)
}

func testSchedulerGetOperationReady(t *testing.T, status tasks_storage.TaskStatus) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType:    "task",
		Request:     []byte{1, 2, 3},
		CreatedAt:   time.Unix(1, 2),
		ModifiedAt:  time.Unix(3, 4),
		ID:          taskID,
		Description: "Some task",
		CreatedBy:   "Some UID",
		Status:      status,
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)

	expectedMetadata, _ := ptypes.MarshalAny(&empty.Empty{})

	op, err := scheduler.GetOperation(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, op, &operation.Operation{
		Id:          taskID,
		Description: "Some task",
		CreatedAt: &timestamp.Timestamp{
			Seconds: 1,
			Nanos:   2,
		},
		CreatedBy: "Some UID",
		ModifiedAt: &timestamp.Timestamp{
			Seconds: 3,
			Nanos:   4,
		},
		Done:     false,
		Metadata: expectedMetadata,
	})
}

func TestSchedulerGetOperationRunning(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType:    "task",
		Request:     []byte{1, 2, 3},
		CreatedAt:   time.Unix(1, 2),
		ModifiedAt:  time.Unix(3, 4),
		ID:          taskID,
		Description: "Some task",
		CreatedBy:   "Some UID",
		Status:      tasks_storage.TaskStatusRunning,
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)

	expectedMetadata, _ := ptypes.MarshalAny(&empty.Empty{})

	op, err := scheduler.GetOperation(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, op, &operation.Operation{
		Id:          taskID,
		Description: "Some task",
		CreatedAt: &timestamp.Timestamp{
			Seconds: 1,
			Nanos:   2,
		},
		CreatedBy: "Some UID",
		ModifiedAt: &timestamp.Timestamp{
			Seconds: 3,
			Nanos:   4,
		},
		Done:     false,
		Metadata: expectedMetadata,
	})
}

func TestSchedulerGetOperationFinished(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType:    "task",
		Request:     []byte{1, 2, 3},
		CreatedAt:   time.Unix(1, 2),
		ModifiedAt:  time.Unix(3, 4),
		ID:          taskID,
		Description: "Some task",
		CreatedBy:   "Some UID",
		Status:      tasks_storage.TaskStatusFinished,
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)
	task.On("GetResponse").Return(&empty.Empty{})

	expectedMetadata, _ := ptypes.MarshalAny(&empty.Empty{})
	expectedResponse, _ := ptypes.MarshalAny(&empty.Empty{})

	op, err := scheduler.GetOperation(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, op, &operation.Operation{
		Id:          taskID,
		Description: "Some task",
		CreatedAt: &timestamp.Timestamp{
			Seconds: 1,
			Nanos:   2,
		},
		CreatedBy: "Some UID",
		ModifiedAt: &timestamp.Timestamp{
			Seconds: 3,
			Nanos:   4,
		},
		Done:     true,
		Metadata: expectedMetadata,
		Result: &operation.Operation_Response{
			Response: expectedResponse,
		},
	})
}

func TestSchedulerGetOperationReadyToCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskError := grpc_status.New(grpc_codes.Canceled, "An error")
	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType:     "task",
		Request:      []byte{1, 2, 3},
		CreatedAt:    time.Unix(1, 2),
		ModifiedAt:   time.Unix(3, 4),
		ID:           taskID,
		Description:  "Some task",
		CreatedBy:    "Some UID",
		Status:       tasks_storage.TaskStatusReadyToCancel,
		ErrorCode:    taskError.Code(),
		ErrorMessage: taskError.Message(),
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)

	expectedMetadata, _ := ptypes.MarshalAny(&empty.Empty{})

	op, err := scheduler.GetOperation(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, op, &operation.Operation{
		Id:          taskID,
		Description: "Some task",
		CreatedAt: &timestamp.Timestamp{
			Seconds: 1,
			Nanos:   2,
		},
		CreatedBy: "Some UID",
		ModifiedAt: &timestamp.Timestamp{
			Seconds: 3,
			Nanos:   4,
		},
		Done:     true,
		Metadata: expectedMetadata,
		Result: &operation.Operation_Error{
			Error: taskError.Proto(),
		},
	})
}

func TestSchedulerGetOperationCancelling(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskError := grpc_status.New(grpc_codes.Canceled, "An error")
	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType:     "task",
		Request:      []byte{1, 2, 3},
		CreatedAt:    time.Unix(1, 2),
		ModifiedAt:   time.Unix(3, 4),
		ID:           taskID,
		Description:  "Some task",
		CreatedBy:    "Some UID",
		Status:       tasks_storage.TaskStatusCancelling,
		ErrorCode:    taskError.Code(),
		ErrorMessage: taskError.Message(),
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)

	expectedMetadata, _ := ptypes.MarshalAny(&empty.Empty{})

	op, err := scheduler.GetOperation(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, op, &operation.Operation{
		Id:          taskID,
		Description: "Some task",
		CreatedAt: &timestamp.Timestamp{
			Seconds: 1,
			Nanos:   2,
		},
		CreatedBy: "Some UID",
		ModifiedAt: &timestamp.Timestamp{
			Seconds: 3,
			Nanos:   4,
		},
		Done:     true,
		Metadata: expectedMetadata,
		Result: &operation.Operation_Error{
			Error: taskError.Proto(),
		},
	})
}

func TestSchedulerGetOperationCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	storage := mocks.NewStorageMock()
	registry := NewRegistry()
	scheduler, err := NewScheduler(
		ctx,
		registry,
		storage,
		defaultConfig(),
		metrics_empty.NewRegistry(),
	)
	require.NoError(t, err)

	task := NewTaskMock()
	err = registry.Register("task", func() Task { return task })
	require.NoError(t, err)

	taskError := grpc_status.New(grpc_codes.Canceled, "An error")
	taskID := "taskID"

	storage.On("GetTask", mock.Anything, taskID).Return(tasks_storage.TaskState{
		TaskType:     "task",
		Request:      []byte{1, 2, 3},
		CreatedAt:    time.Unix(1, 2),
		ModifiedAt:   time.Unix(3, 4),
		ID:           taskID,
		Description:  "Some task",
		CreatedBy:    "Some UID",
		Status:       tasks_storage.TaskStatusCancelled,
		ErrorCode:    taskError.Code(),
		ErrorMessage: taskError.Message(),
	}, nil)
	task.On("Load", []byte{1, 2, 3}, []byte(nil)).Return(nil)
	task.On("GetMetadata", mock.Anything).Return(&empty.Empty{}, nil)

	expectedMetadata, _ := ptypes.MarshalAny(&empty.Empty{})

	op, err := scheduler.GetOperation(ctx, taskID)
	mock.AssertExpectationsForObjects(t, task, storage)
	assert.NoError(t, err)
	assertpb.Equal(t, op, &operation.Operation{
		Id:          taskID,
		Description: "Some task",
		CreatedAt: &timestamp.Timestamp{
			Seconds: 1,
			Nanos:   2,
		},
		CreatedBy: "Some UID",
		ModifiedAt: &timestamp.Timestamp{
			Seconds: 3,
			Nanos:   4,
		},
		Done:     true,
		Metadata: expectedMetadata,
		Result: &operation.Operation_Error{
			Error: taskError.Proto(),
		},
	})
}
