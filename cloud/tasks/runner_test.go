package tasks

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	metrics_mocks "github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/storage/mocks"
	grpc_codes "google.golang.org/grpc/codes"
)

////////////////////////////////////////////////////////////////////////////////

const (
	taskID                 = "taskID"
	inflightDurationTaskID = "inflightDurationTaskID"
)

type mockCallback struct {
	mock.Mock
}

func (c *mockCallback) Run() {
	c.Called()
}

////////////////////////////////////////////////////////////////////////////////

type mockRunnerMetrics struct {
	mock.Mock
}

func (m *mockRunnerMetrics) OnExecutionStarted(execCtx ExecutionContext) {
	m.Called(execCtx)
}

func (m *mockRunnerMetrics) OnInitialRunStarted(state storage.TaskState, startedAt time.Time) {
	m.Called(state, startedAt)
}

func (m *mockRunnerMetrics) OnExecutionStopped() {
	m.Called()
}

func (m *mockRunnerMetrics) OnExecutionError(err error) {
	m.Called(err)
}

func (m *mockRunnerMetrics) OnExecutionErrorIgnoreSilence(err error) {
	m.Called(err)
}

func (m *mockRunnerMetrics) OnError(err error) {
	m.Called(err)
}

////////////////////////////////////////////////////////////////////////////////

type mockRunner struct {
	mock.Mock
}

func (r *mockRunner) receiveTask(ctx context.Context) (taskHandle, error) {
	args := r.Called()
	return args.Get(0).(taskHandle), args.Error(1)
}

func (r *mockRunner) lockTask(
	ctx context.Context,
	taskInfo storage.TaskInfo,
) (storage.TaskState, error) {

	args := r.Called(ctx, taskInfo)
	return args.Get(0).(storage.TaskState), args.Error(1)
}

func (r *mockRunner) executeTask(
	ctx context.Context,
	execCtx *executionContext,
	task Task,
) {

	r.Called(ctx, execCtx, task)
}

func (r *mockRunner) lockAndExecuteTask(
	ctx context.Context,
	taskInfo storage.TaskInfo,
) error {

	args := r.Called(ctx, taskInfo)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

type mockTaskWithRetryPolicy struct {
	Task
	ignoreRetryLimit bool
}

func (t *mockTaskWithRetryPolicy) IgnoreRetryLimit() bool {
	return t.ignoreRetryLimit
}

////////////////////////////////////////////////////////////////////////////////

type mockTaskWithPreparedCompletion struct {
	Task
	runError    error
	preparation func(context.Context, *persistence.Transaction) error
}

func (t *mockTaskWithPreparedCompletion) Run(
	ctx context.Context,
	execCtx ExecutionContext,
) error {

	err := execCtx.FinishWithNonCancellableErrorAndPreparation(
		ctx, t.runError, t.preparation,
	)
	if err != nil {
		return err
	}

	return t.runError
}

func (t *mockTaskWithPreparedCompletion) Cancel(
	ctx context.Context,
	execCtx ExecutionContext,
) error {

	return execCtx.FinishCancellationWithPreparation(ctx, t.preparation)
}

////////////////////////////////////////////////////////////////////////////////

func newContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
}

////////////////////////////////////////////////////////////////////////////////

func matchesState(
	t *testing.T,
	expected storage.TaskState,
) func(storage.TaskState) bool {

	modifiedAtLowBound := time.Now()
	return func(actual storage.TaskState) bool {
		modifiedAtHighBound := time.Now()
		require.WithinRange(
			t, actual.ModifiedAt, modifiedAtLowBound, modifiedAtHighBound,
		)
		actual.ModifiedAt = expected.ModifiedAt

		if actual.ID == inflightDurationTaskID {
			require.GreaterOrEqual(
				t,
				actual.InflightDuration,
				expected.InflightDuration,
			)
		}
		actual.InflightDuration = expected.InflightDuration

		require.Contains(t, actual.ErrorMessage, expected.ErrorMessage)
		expected.ErrorMessage = ""
		actual.ErrorMessage = ""

		require.Equal(t, expected, actual)

		return true
	}
}

////////////////////////////////////////////////////////////////////////////////

func matchesStateCallback(
	t *testing.T,
	expected storage.TaskState,
) func(mock.Arguments) {

	callback := matchesState(t, expected)
	return func(args mock.Arguments) {
		state := args[1].(storage.TaskState)
		callback(state)
	}
}

func waitForContextCancelCallback(t *testing.T) func(mock.Arguments) {
	return func(args mock.Arguments) {
		ctx := args.Get(0).(context.Context)

		timeout := 5 * time.Second
		select {
		case <-ctx.Done():
		case <-time.After(timeout):
			require.FailNow(t, "expected context to cancel")
		}
	}
}

func toCallback(function func()) func(mock.Arguments) {
	return func(mock.Arguments) { function() }
}

// mergeCallbacks merges several callbacks into one
// as testify/mock accepts only one callback.
// https://github.com/stretchr/testify/blob/a53be35c3b0cfcd5189cffcfd75df60ea581104c/mock/mock.go#L186
func mergeCallbacks(callbacks ...func(mock.Arguments)) func(mock.Arguments) {
	return func(args mock.Arguments) {
		for _, callback := range callbacks {
			callback(args)
		}
	}
}

////////////////////////////////////////////////////////////////////////////////

func newTestExecutionContext(
	task Task,
	taskStorage storage.Storage,
	state storage.TaskState,
) *executionContext {

	return newExecutionContext(
		task,
		taskStorage,
		state,
		24*time.Hour,   // hangingTaskTimeout
		time.Hour,      // inflightHangingTaskTimeout
		30*time.Minute, // stallingHangingTaskTimeout
		2,              // missedEstimatesUntilTaskIsHanging
	)
}

////////////////////////////////////////////////////////////////////////////////

func TestExecutionContextSaveState(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Request: []byte{1, 2, 3},
		},
	)

	state := storage.TaskState{
		ID:      taskID,
		Request: []byte{1, 2, 3},
		State:   []byte{2, 3, 4},
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	err := execCtx.SaveState(ctx)
	mock.AssertExpectationsForObjects(t, task, taskStorage)
	require.NoError(t, err)
}

func TestExecutionContextSaveStateFailOnError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Request: []byte{1, 2, 3},
		},
	)

	state := storage.TaskState{
		ID:      taskID,
		Request: []byte{1, 2, 3},
		State:   []byte{2, 3, 4},
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, assert.AnError)

	err := execCtx.SaveState(ctx)
	mock.AssertExpectationsForObjects(t, task, taskStorage)
	require.Equal(t, assert.AnError, err)
}

func TestExecutionContextGetTaskType(t *testing.T) {
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:       taskID,
			TaskType: "taskType",
		},
	)

	require.Equal(t, "taskType", execCtx.GetTaskType())
}

func TestExecutionContextGetTaskID(t *testing.T) {
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	require.Equal(t, taskID, execCtx.GetTaskID())
}

func TestExecutionContextAddTaskDependency(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	inflightDuration := 42 * time.Second

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:           inflightDurationTaskID,
			ModifiedAt:   time.Now().Add(-inflightDuration),
			Dependencies: common.NewStringSet(),
		},
	)

	state := storage.TaskState{
		ID:               inflightDurationTaskID,
		Dependencies:     common.NewStringSet("dependencyTaskId"),
		InflightDuration: inflightDuration,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	err := execCtx.AddTaskDependency(ctx, "dependencyTaskId")
	mock.AssertExpectationsForObjects(t, task, taskStorage)
	require.NoError(t, err)
}

func TestExecutionContextHasEvent(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Events: []int64{1},
		},
	)

	require.Equal(t, true, execCtx.HasEvent(ctx, 1))
	require.Equal(t, false, execCtx.HasEvent(ctx, 0))
}

func TestExecutionContextHasEventWithEmptyEvents(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	require.Equal(t, false, execCtx.HasEvent(ctx, 1))
}

func TestExecutionContextAddAnotherTaskDependency(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage, storage.TaskState{
			ID:           "taskId1",
			Dependencies: common.NewStringSet("taskId2"),
		},
	)

	state := storage.TaskState{
		ID:           "taskId1",
		Dependencies: common.NewStringSet("taskId2", "taskId3"),
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	err := execCtx.AddTaskDependency(ctx, "taskId3")
	mock.AssertExpectationsForObjects(t, task, taskStorage)
	require.NoError(t, err)
}

func TestExecutionContextShouldNotBeHangingByDefault(t *testing.T) {
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:        taskID,
			CreatedAt: time.Now(),
		},
	)

	require.Equal(t, false, execCtx.IsHanging())
}

func TestExecutionContextIsHanging(t *testing.T) {
	hangingTaskTimeout := 24 * time.Hour
	inflightHangingTaskTimeout := time.Hour
	stallingHangingTaskTimeout := 30 * time.Minute
	missedEstimatedUntilTaskIsHanging := uint64(2)

	testCases := []struct {
		name                      string
		createdAt                 time.Time
		inflightDuration          time.Duration
		estimatedInflightDuration time.Duration
		stallingDuration          time.Duration
		estimatedStallingDuration time.Duration
		isHanging                 bool
	}{
		{
			name:             "no estimate, inflight duration exceeds base timeout",
			createdAt:        time.Now(),
			inflightDuration: inflightHangingTaskTimeout + time.Minute,
			isHanging:        true,
		},
		{
			name:                      "inflight estimate exceeded (missed twice)",
			createdAt:                 time.Now(),
			inflightDuration:          2*42*time.Hour + time.Minute,
			estimatedInflightDuration: 42 * time.Hour,
			isHanging:                 true,
		},
		{
			name:                      "inflight estimate not exceeded",
			createdAt:                 time.Now(),
			inflightDuration:          2*42*time.Hour - time.Minute,
			estimatedInflightDuration: 42 * time.Hour,
			isHanging:                 false,
		},
		{
			name:                      "stalling estimate exceeded (missed twice)",
			createdAt:                 time.Now(),
			stallingDuration:          2*42*time.Hour + time.Minute,
			estimatedStallingDuration: 42 * time.Hour,
			isHanging:                 true,
		},
		{
			name:                      "stalling estimate not exceeded",
			createdAt:                 time.Now(),
			stallingDuration:          2*42*time.Hour - time.Minute,
			estimatedStallingDuration: 42 * time.Hour,
			isHanging:                 false,
		},
		{
			name:                      "below both base thresholds",
			createdAt:                 time.Now(),
			inflightDuration:          inflightHangingTaskTimeout - time.Minute,
			estimatedInflightDuration: 0,
			stallingDuration:          stallingHangingTaskTimeout - time.Minute,
			estimatedStallingDuration: 0,
			isHanging:                 false,
		},
		{
			name:                      "estimate exceeded, but not missed twice",
			createdAt:                 time.Now(),
			inflightDuration:          42*time.Minute + time.Minute,
			estimatedInflightDuration: 42 * time.Minute,
			stallingDuration:          42*time.Minute + time.Minute,
			estimatedStallingDuration: 42 * time.Minute,
			isHanging:                 false,
		},
		{
			name:                      "inflight estimate exceeded, but below threshold",
			createdAt:                 time.Now(),
			inflightDuration:          inflightHangingTaskTimeout - time.Minute,
			estimatedInflightDuration: time.Minute,
			isHanging:                 false,
		},
		{
			name:                      "stalling estimate exceeded, but below threshold",
			createdAt:                 time.Now(),
			stallingDuration:          stallingHangingTaskTimeout - time.Minute,
			estimatedStallingDuration: time.Minute,
			isHanging:                 false,
		},
		{
			name:      "total duration exceeded",
			createdAt: time.Now().Add(-hangingTaskTimeout).Add(-time.Minute),
			isHanging: true,
		},
		{
			name:      "total duration not exceeded",
			createdAt: time.Now().Add(-hangingTaskTimeout).Add(time.Hour),
			isHanging: false,
		},
		{
			name:                      "all durations exceeded",
			createdAt:                 time.Now().Add(-hangingTaskTimeout).Add(-time.Minute),
			inflightDuration:          2*42*time.Minute + time.Minute,
			estimatedInflightDuration: 42 * time.Minute,
			stallingDuration:          2*42*time.Minute + time.Minute,
			estimatedStallingDuration: 42 * time.Minute,
			isHanging:                 true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			taskState := storage.TaskState{
				ID:                        taskID,
				CreatedAt:                 testCase.createdAt,
				InflightDuration:          testCase.inflightDuration,
				EstimatedInflightDuration: testCase.estimatedInflightDuration,
				StallingDuration:          testCase.stallingDuration,
				EstimatedStallingDuration: testCase.estimatedStallingDuration,
			}
			execCtx := newExecutionContext(
				NewTaskMock(),
				mocks.NewStorageMock(),
				taskState,
				hangingTaskTimeout,
				inflightHangingTaskTimeout,
				stallingHangingTaskTimeout,
				missedEstimatedUntilTaskIsHanging,
			)

			require.Equal(t, testCase.isHanging, execCtx.IsHanging())
		})
	}
}

func TestExecutionContextDelayedTaskHanging(t *testing.T) {
	now := time.Now()
	old := now.Add(-48 * time.Hour) // Exceeds the test context's 24h timeout.
	recent := now.Add(-time.Hour)
	state := storage.TaskState{CreatedAt: old, AvailableAt: old}
	check := func(expected bool) {
		t.Helper()
		execCtx := newTestExecutionContext(NewTaskMock(), mocks.NewStorageMock(), state)
		require.Equal(t, expected, execCtx.IsHanging())
	}

	state.Status = storage.TaskStatusReadyToRunDelayed
	check(false)
	state.Status = storage.TaskStatusReadyToRun
	check(true)
	state.AvailableAt = recent
	check(false)
	state.CreatedAt, state.AvailableAt = recent, old
	check(false)

	state.CreatedAt = old
	state.Status = storage.TaskStatusCancelling
	check(true) // Both cancellation timestamps are missing.
	state.ChangedStateAt = recent
	check(false)
	state.CancelRequestedAt = old
	check(true)
	state.CancelRequestedAt = recent
	state.ChangedStateAt = old
	check(false)
	state.FirstRunStartedAt = recent
	check(true) // Cancellation after a run keeps the time spent waiting for a runner.
	state.FirstRunStartedAt = time.Time{}
	state.AvailableAt = time.Time{}
	check(true) // Ordinary tasks always use CreatedAt.
}

func TestExecutionContextFinish(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	inflightDuration := 42 * time.Second

	execCtx := newTestExecutionContext(
		task,
		taskStorage, storage.TaskState{
			ID:         inflightDurationTaskID,
			ModifiedAt: time.Now().Add(-inflightDuration),
		},
	)

	state := storage.TaskState{
		ID:               inflightDurationTaskID,
		Status:           storage.TaskStatusFinished,
		InflightDuration: inflightDuration,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On(
		"UpdateTask", ctx, mock.MatchedBy(matchesState(t, state)),
	).Return(state, nil).Once()

	err := execCtx.FinishWithPreparation(ctx, nil /* preparation */)
	require.NoError(t, err)

	// Check for idempotency
	err = execCtx.FinishWithPreparation(ctx, nil)
	require.NoError(t, err)

	mock.AssertExpectationsForObjects(t, task, taskStorage)
}

////////////////////////////////////////////////////////////////////////////////

func TestRunnerForRun(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Status:  storage.TaskStatusReadyToRun,
			Request: []byte{1, 2, 3},
		},
	)

	state := storage.TaskState{
		ID:      taskID,
		Status:  storage.TaskStatusFinished,
		Request: []byte{1, 2, 3},
		State:   []byte{2, 3, 4},
	}
	task.On("Save").Return(state.State, nil)
	task.On("Run", mock.Anything, execCtx).Return(nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunCtxCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {
		cancel()
	}).Return(assert.AnError)

	runnerMetrics := &mockRunnerMetrics{}

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunGotAbortedError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Status:  storage.TaskStatusRunning,
			Request: []byte{1, 2, 3},
			State:   []byte{2, 3, 4},
		},
	)

	err := errors.NewAbortedError(assert.AnError)

	task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {}).Return(err)

	state := storage.TaskState{
		ID:      taskID,
		Status:  storage.TaskStatusRunning,
		Request: []byte{1, 2, 3},
	}
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForRun{
		metrics: runnerMetrics,
	}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunGotPanic(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusRunning,
		},
	)

	task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {
		panic("test panic")
	}).Return(nil)

	state := storage.TaskState{
		ID:         taskID,
		Status:     storage.TaskStatusRunning,
		PanicCount: 1,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", mock.AnythingOfType("*errors.PanicError")).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics, maxPanicCount: 10}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunPanicCountExceeded(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:         taskID,
			Status:     storage.TaskStatusRunning,
			PanicCount: 1,
		},
	)

	task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {
		panic("test panic")
	}).Return(nil)

	state := storage.TaskState{
		ID:           taskID,
		Status:       storage.TaskStatusReadyToCancel,
		ErrorCode:    grpc_codes.Unknown,
		ErrorMessage: "panic: test panic",
		PanicCount:   1,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", mock.AnythingOfType("*errors.PanicError")).Return().Once()
	runnerMetrics.On("OnExecutionError", mock.AnythingOfType("*errors.NonRetriableError")).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics, maxPanicCount: 1}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunGotRetriableError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:                  taskID,
			Status:              storage.TaskStatusRunning,
			RetriableErrorCount: 0,
		},
	)

	err := errors.NewRetriableError(assert.AnError)

	task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {}).Return(err)

	state := storage.TaskState{
		ID:                  taskID,
		Status:              storage.TaskStatusRunning,
		RetriableErrorCount: 1,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForRun{
		metrics:                       runnerMetrics,
		maxRetriableErrorCountDefault: 1,
	}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunRetriableErrorCountExceeded(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:                  taskID,
			Status:              storage.TaskStatusRunning,
			RetriableErrorCount: 1,
		},
	)

	err := errors.NewRetriableError(assert.AnError)

	task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {}).Return(err)

	state := storage.TaskState{
		ID:                  taskID,
		Status:              storage.TaskStatusReadyToCancel,
		ErrorCode:           grpc_codes.Unknown,
		ErrorMessage:        err.Error(),
		RetriableErrorCount: 1,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()
	runnerMetrics.On("OnExecutionError", mock.AnythingOfType("*errors.NonRetriableError")).Return().Once()

	runner := runnerForRun{
		metrics:                       runnerMetrics,
		maxRetriableErrorCountDefault: 1,
	}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunIgnoreRetryLimit(t *testing.T) {
	for _, count := range []uint64{0, 1, 2} {
		t.Run(fmt.Sprintf("error_count_%d", count), func(t *testing.T) {
			ctx := newContext()
			taskStorage := mocks.NewStorageMock()
			task := NewTaskMock()

			execCtx := newTestExecutionContext(
				task,
				taskStorage,
				storage.TaskState{
					ID:                  taskID,
					Status:              storage.TaskStatusRunning,
					RetriableErrorCount: count,
					State:               []byte("before retry"),
				},
			)

			err := errors.NewRetriableErrorWithIgnoreRetryLimit(
				assert.AnError,
			)
			task.On("Run", mock.Anything, execCtx).Return(err).Once()

			state := storage.TaskState{
				ID:                  taskID,
				Status:              storage.TaskStatusRunning,
				RetriableErrorCount: count,
				State:               []byte("after retry"),
			}
			task.On("Save").Return(state.State, nil).Once()
			taskStorage.On(
				"UpdateTask",
				ctx,
				mock.MatchedBy(matchesState(t, state)),
			).Return(state, nil).Once()

			runnerMetrics := &mockRunnerMetrics{}
			runnerMetrics.On("OnExecutionError", err).Return().Once()

			runner := runnerForRun{
				metrics:                       runnerMetrics,
				maxRetriableErrorCountDefault: 1,
			}
			runner.executeTask(ctx, execCtx, task)
			mock.AssertExpectationsForObjects(
				t,
				task,
				taskStorage,
				runnerMetrics,
			)
		})
	}
}

func TestRunnerForRunGotNonRetriableError1(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	// Non retriable error beats retriable error.
	failure := errors.NewNonRetriableError(errors.NewRetriableError(assert.AnError))
	task.On("Run", mock.Anything, execCtx).Return(failure)

	state := storage.TaskState{
		ID:           taskID,
		Status:       storage.TaskStatusReadyToCancel,
		ErrorCode:    grpc_codes.Unknown,
		ErrorMessage: failure.Error(),
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", failure).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunGotNonRetriableError2(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	// Non retriable error beats retriable error.
	failure := errors.NewRetriableError(errors.NewNonRetriableError(assert.AnError))
	task.On("Run", mock.Anything, execCtx).Return(failure)

	state := storage.TaskState{
		ID:           taskID,
		Status:       storage.TaskStatusReadyToCancel,
		ErrorCode:    grpc_codes.Unknown,
		ErrorMessage: failure.Error(),
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", failure).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunGotNonRetriableErrorForNonCancellableTask(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:             taskID,
			Status:         storage.TaskStatusReadyToRun,
			NonCancellable: true,
		},
	)

	// Non retriable error beats retriable error.
	failure := errors.NewNonRetriableError(errors.NewRetriableError(assert.AnError))
	task.On("Run", mock.Anything, execCtx).Return(failure)

	state := storage.TaskState{
		ID:             taskID,
		Status:         storage.TaskStatusReadyToCancel,
		ErrorCode:      grpc_codes.Unknown,
		ErrorMessage:   failure.Error(),
		NonCancellable: true,
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionErrorIgnoreSilence", failure).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunGotNonCancellableError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	failure := errors.NewRetriableError(errors.NewNonCancellableError(assert.AnError))
	task.On("Run", mock.Anything, execCtx).Return(failure)

	state := storage.TaskState{
		ID:           taskID,
		Status:       storage.TaskStatusCancelled,
		ErrorCode:    grpc_codes.Unknown,
		ErrorMessage: failure.Error(),
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", failure).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunWrongGeneration(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	err := errors.NewWrongGenerationError()

	task.On("Run", mock.Anything, execCtx).Return(err)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunWrongGenerationWrappedIntoRetriableError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:                  taskID,
			Status:              storage.TaskStatusReadyToRun,
			RetriableErrorCount: 0,
		},
	)

	err := errors.NewRetriableError(errors.NewWrongGenerationError())

	task.On("Run", mock.Anything, execCtx).Return(err)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForRun{
		metrics:                       runnerMetrics,
		maxRetriableErrorCountDefault: 0,
	}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunInterruptExecution(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	err := errors.NewInterruptExecutionError()

	task.On("Run", mock.Anything, execCtx).Return(err)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunInterruptExecutionWrappedIntoRetriableError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:                  taskID,
			Status:              storage.TaskStatusReadyToRun,
			RetriableErrorCount: 0,
		},
	)

	err := errors.NewRetriableError(errors.NewInterruptExecutionError())

	task.On("Run", mock.Anything, execCtx).Return(err)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForRun{
		metrics:                       runnerMetrics,
		maxRetriableErrorCountDefault: 0,
	}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForRunFailWithError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToRun,
		},
	)

	task.On("Run", mock.Anything, execCtx).Return(assert.AnError)
	state := storage.TaskState{
		ID:           taskID,
		Status:       storage.TaskStatusReadyToCancel,
		ErrorCode:    grpc_codes.Unknown,
		ErrorMessage: assert.AnError.Error(),
	}
	task.On("Save").Return(state.State, nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", assert.AnError).Return().Once()

	runner := runnerForRun{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForCancel(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Status:  storage.TaskStatusReadyToCancel,
			Request: []byte{1, 2, 3},
		},
	)

	state := storage.TaskState{
		ID:      taskID,
		Status:  storage.TaskStatusCancelled,
		Request: []byte{1, 2, 3},
		State:   []byte{2, 3, 4},
	}
	task.On("Save").Return(state.State, nil)
	task.On("Cancel", mock.Anything, execCtx).Return(nil)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}

	runner := runnerForCancel{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForCancelCtxCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToCancel,
		},
	)

	task.On("Cancel", mock.Anything, execCtx).Run(func(args mock.Arguments) {
		cancel()
	}).Return(assert.AnError)

	runnerMetrics := &mockRunnerMetrics{}

	runner := runnerForCancel{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForCancelWrongGeneration(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToCancel,
		},
	)

	err := errors.NewWrongGenerationError()

	task.On("Cancel", mock.Anything, execCtx).Return(err)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForCancel{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForCancelFailWithError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:     taskID,
			Status: storage.TaskStatusReadyToCancel,
		},
	)

	task.On("Cancel", mock.Anything, execCtx).Return(assert.AnError)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", assert.AnError).Return().Once()

	runner := runnerForCancel{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForCancelGotNonRetriableError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Status:  storage.TaskStatusReadyToCancel,
			Request: []byte{1, 2, 3},
		},
	)

	err := errors.NewNonRetriableError(assert.AnError)

	state := storage.TaskState{
		ID:      taskID,
		Status:  storage.TaskStatusCancelled,
		Request: []byte{1, 2, 3},
		State:   []byte{2, 3, 4},
	}
	task.On("Save").Return(state.State, nil)
	task.On("Cancel", mock.Anything, execCtx).Return(err)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForCancel{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestRunnerForCancelGotNonCancellableError(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:      taskID,
			Status:  storage.TaskStatusReadyToCancel,
			Request: []byte{1, 2, 3},
		},
	)

	err := errors.NewNonCancellableError(assert.AnError)

	state := storage.TaskState{
		ID:      taskID,
		Status:  storage.TaskStatusCancelled,
		Request: []byte{1, 2, 3},
		State:   []byte{2, 3, 4},
	}
	task.On("Save").Return(state.State, nil)
	task.On("Cancel", mock.Anything, execCtx).Return(err)
	taskStorage.On("UpdateTask", ctx, mock.MatchedBy(matchesState(t, state))).Return(state, nil)

	runnerMetrics := &mockRunnerMetrics{}
	runnerMetrics.On("OnExecutionError", err).Return().Once()

	runner := runnerForCancel{metrics: runnerMetrics}
	runner.executeTask(ctx, execCtx, task)
	mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
}

func TestTaskPingerOnce(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	state := storage.TaskState{
		ID: taskID,
	}
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Run(toCallback(cancel)).Return(state, nil)

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestTaskPingerImmediateFailure(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:         taskID,
			ModifiedAt: time.Now(),
		},
	)

	state := storage.TaskState{
		ID:         taskID,
		ModifiedAt: time.Now(),
	}
	taskStorage.On(
		"UpdateTask",
		mock.Anything,
		mock.MatchedBy(matchesState(t, state)),
	).Return(state, assert.AnError)
	onError.On("Run")

	go func() {
		// Cancel runner loop on first iteration.
		// TODO: This is bad.
		<-time.After(pingPeriod / 2)
		cancel()
	}()

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestTaskPingerTwice(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	state := storage.TaskState{
		ID: taskID,
	}
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Return(state, nil).Once()
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Run(toCallback(cancel)).Return(state, nil).Once()

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestTaskPingerFailureOnSecondIteration(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	state := storage.TaskState{
		ID: taskID,
	}
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Return(state, nil).Once()
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Return(state, assert.AnError).Once()

	onError.On("Run")

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestTaskPingerShouldNotCallErrorCallbackWhenContextIsCancelled(
	t *testing.T,
) {

	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	go func() {
		// Cancel pinger after several iterations
		<-time.After(2 * pingPeriod)
		cancel()
	}()

	state := storage.TaskState{
		ID: taskID,
	}
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Return(state, nil)

	// Callback should not be called

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestTaskPingerCancelledContextInUpdateTask(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID: taskID,
		},
	)

	state := storage.TaskState{
		ID: taskID,
	}
	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state)),
	).Run(toCallback(cancel)).Return(state, context.Canceled).Once()

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestTaskPingerAccumulatesInflightDuration(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	pingsCount := 5
	initialInflightDuration := 42 * time.Second

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()
	taskStorage := mocks.NewStorageMock()
	task := NewTaskMock()
	onError := &mockCallback{}

	execCtx := newTestExecutionContext(
		task,
		taskStorage,
		storage.TaskState{
			ID:               inflightDurationTaskID,
			ModifiedAt:       time.Now(),
			InflightDuration: initialInflightDuration,
		},
	)

	for i := 0; i < pingsCount; i++ {
		spent := time.Duration(i) * pingPeriod
		state := storage.TaskState{
			ID:               inflightDurationTaskID,
			ModifiedAt:       time.Now().Add(spent),
			InflightDuration: initialInflightDuration + spent,
		}

		callback := matchesStateCallback(t, state)

		// Cancel context on the last ping
		if i == pingsCount-1 {
			callback = mergeCallbacks(callback, toCallback(cancel))
		}

		taskStorage.On(
			"UpdateTask", mock.Anything, mock.Anything,
		).Run(callback).Return(state, nil).Once()
	}

	taskPinger(ctx, execCtx, pingPeriod, pingTimeout, onError.Run)
	// There is no need to additionally ensure order,
	// since code provided in On().Run() argument is executed in the order On() functions were called.
	// https://github.com/stretchr/testify/blob/a53be35c3b0cfcd5189cffcfd75df60ea581104c/mock/mock.go#L531
	mock.AssertExpectationsForObjects(t, task, taskStorage, onError)
}

func TestInitialRunDelayMetrics(t *testing.T) {
	registry := metrics_mocks.NewRegistryMock()
	tags := map[string]string{"type": "snapshot"}
	received := time.Now()
	const planned = time.Minute
	const queued = 5 * time.Second
	for name, delay := range map[string]time.Duration{
		"initialRun/plannedDelay": planned,
		"initialRun/queueDelay":   queued,
		"initialRun/actualDelay":  planned + queued,
	} {
		registry.GetDurationHistogram(name, tags, taskDelayBuckets).
			On("RecordDuration", delay).Once()
	}
	metrics := newRunnerMetrics(newContext(), registry, nil)
	metrics.OnInitialRunStarted(storage.TaskState{
		TaskType:    "snapshot",
		ReceivedAt:  received,
		AvailableAt: received.Add(planned),
	}, received.Add(planned+queued))
	registry.AssertAllExpectations(t)
}

func TestInitialRunMetricsAfterPing(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name        string
		firstRun    bool
		receivedAt  time.Time
		availableAt time.Time
		report      bool
	}{
		{"initial", true, now.Add(-time.Minute), now, true},
		{"retry", false, now.Add(-time.Minute), now, false},
		{"ordinary", true, time.Time{}, time.Time{}, false},
		{"missing receipt", true, time.Time{}, now, false},
		{"missing deadline", true, now, time.Time{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(newContext(), 5*time.Second)
			defer cancel()
			taskStorage := mocks.NewStorageMock()
			registry := NewRegistry()
			runner := &mockRunner{}
			metrics := &mockRunnerMetrics{}
			task := NewTaskMock()
			require.NoError(t, registry.RegisterForExecution("snapshot", func() Task { return task }))
			info := storage.TaskInfo{ID: taskID, TaskType: "snapshot"}
			state := storage.TaskState{
				ID: taskID, TaskType: info.TaskType, Status: storage.TaskStatusRunning,
				CreatedAt: now, ModifiedAt: now, FirstRunStartedAt: now,
				FirstRun: tc.firstRun, ReceivedAt: tc.receivedAt, AvailableAt: tc.availableAt,
			}
			runner.On("lockTask", ctx, info).Return(state, nil)
			task.On("Load", state.Request, state.State).Return(nil)

			pinged := make(chan struct{})
			updated := state
			updated.FirstRun = false
			taskStorage.On("UpdateTask", mock.Anything, mock.Anything).
				Run(func(mock.Arguments) { close(pinged) }).Return(updated, nil).Once()
			metrics.On("OnExecutionStarted", mock.Anything).Run(func(args mock.Arguments) {
				select {
				case <-pinged:
					// Acquire the same mutex to wait for the pinger to install updated.
					require.Equal(t, taskID, args.Get(0).(ExecutionContext).GetTaskID())
				case <-ctx.Done():
					t.Fatal("first ping did not complete")
				}
			})
			if tc.report {
				metrics.On("OnInitialRunStarted", state, mock.Anything).Once()
			}
			runner.On("executeTask", mock.Anything, mock.Anything, task)
			metrics.On("OnExecutionStopped")

			err := lockAndExecuteTask(
				ctx, taskStorage, registry, metrics, time.Hour, time.Minute,
				runner, info, time.Hour, time.Hour, time.Hour, 1, nil, nil, 0,
			)
			require.NoError(t, err)
			mock.AssertExpectationsForObjects(t, taskStorage, runner, metrics, task)
		})
	}
}

func TestTryExecutingTask(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	registry := NewRegistry()
	runner := &mockRunner{}
	runnerMetrics := &mockRunnerMetrics{}

	task := NewTaskMock()
	err := registry.RegisterForExecution("task", func() Task { return task })
	require.NoError(t, err)

	taskInfo := storage.TaskInfo{
		ID:           taskID,
		GenerationID: 2,
	}

	state := storage.TaskState{
		ID:               taskID,
		TaskType:         "task",
		Request:          []byte{1, 2, 3},
		State:            []byte{2, 3, 4},
		CreatedAt:        time.Now().Add(-2 * time.Hour),
		GenerationID:     3,
		InflightDuration: 45 * time.Minute,
		StallingDuration: 20 * time.Minute,
	}
	runner.On("lockTask", ctx, taskInfo).Return(state, nil)
	task.On("Load", state.Request, state.State).Return(nil)
	taskStorage.On("UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state))).Return(state, nil).Maybe()
	runnerMetrics.On("OnExecutionStarted", mock.Anything)
	runner.On("executeTask", mock.Anything, mock.Anything, task).Run(
		func(args mock.Arguments) {
			execCtx := args.Get(1).(*executionContext)
			require.False(t, execCtx.IsHanging())
		},
	)
	runnerMetrics.On("OnExecutionStopped")

	err = lockAndExecuteTask(
		ctx,
		taskStorage,
		registry,
		runnerMetrics,
		pingPeriod,
		pingTimeout,
		runner,
		taskInfo,
		24*time.Hour,   // hangingTaskTimeout
		time.Hour,      // inflightHangingTaskTimeout
		30*time.Minute, // stallingHangingTaskTimeout
		2,              // missedEstimatesUntilTaskIsHanging,
		nil,            // estimatedInflightDurationOverrideByTaskType
		nil,            // estimatedStallingDurationOverrideByTaskType
		100,            // maxSampledTaskGeneration
	)
	mock.AssertExpectationsForObjects(t, taskStorage, runner, runnerMetrics, task)
	require.NoError(t, err)
}

func TestTryExecutingTaskFailToPing(t *testing.T) {
	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	registry := NewRegistry()
	runner := &mockRunner{}
	runnerMetrics := &mockRunnerMetrics{}

	task := NewTaskMock()
	err := registry.RegisterForExecution("task", func() Task { return task })
	require.NoError(t, err)

	taskInfo := storage.TaskInfo{
		ID:           taskID,
		GenerationID: 2,
	}

	state := storage.TaskState{
		ID:           taskID,
		TaskType:     "task",
		Request:      []byte{1, 2, 3},
		State:        []byte{2, 3, 4},
		GenerationID: 3,
	}

	updateTaskErr := errors.NewWrongGenerationError()

	runner.On("lockTask", ctx, taskInfo).Return(state, nil)
	task.On("Load", state.Request, state.State).Return(nil)
	taskStorage.On("UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, state))).Return(
		state,
		updateTaskErr,
	).Once()

	runnerMetrics.On("OnExecutionStarted", mock.Anything)
	runner.On(
		"executeTask", mock.Anything, mock.Anything, task,
	).Run(waitForContextCancelCallback(t))
	runnerMetrics.On("OnExecutionStopped")

	err = lockAndExecuteTask(
		ctx,
		taskStorage,
		registry,
		runnerMetrics,
		pingPeriod,
		pingTimeout,
		runner,
		taskInfo,
		24*time.Hour,   // hangingTaskTimeout
		time.Hour,      // inflightHangingTaskTimeout
		30*time.Minute, // stallingHangingTaskTimeout
		2,              // missedEstimatesUntilTaskIsHanging
		nil,            // estimatedInflightDurationOverrideByTaskType
		nil,            // estimatedStallingDurationOverrideByTaskType
		100,            // maxSampledTaskGeneration
	)
	require.NoError(t, err)

	mock.AssertExpectationsForObjects(t, taskStorage, runner, runnerMetrics, task)
}

func testTryExecutingTaskWithEstimatedDurationOverride(
	t *testing.T,
	overrideEstimatedInflightDuration bool,
	overrideEstimatedStallingDuration bool,
) {

	pingPeriod := 100 * time.Millisecond
	pingTimeout := 100 * time.Second
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	registry := NewRegistry()
	runner := &mockRunner{}
	runnerMetrics := &mockRunnerMetrics{}

	task := NewTaskMock()
	err := registry.RegisterForExecution("task", func() Task { return task })
	require.NoError(t, err)

	taskInfo := storage.TaskInfo{
		ID:           taskID,
		GenerationID: 2,
	}

	estimatedInflightDuration := 42 * time.Hour
	estimatedStallingDuration := 42 * time.Minute

	state := storage.TaskState{
		ID:           taskID,
		TaskType:     "task",
		GenerationID: 3,
	}
	runner.On("lockTask", ctx, taskInfo).Return(state, nil)
	task.On("Load", state.Request, state.State).Return(nil)

	updatedState := state.DeepCopy()
	if overrideEstimatedInflightDuration {
		updatedState.EstimatedInflightDuration = estimatedInflightDuration
	}
	if overrideEstimatedStallingDuration {
		updatedState.EstimatedStallingDuration = estimatedStallingDuration
	}

	taskStorage.On(
		"UpdateTask", mock.Anything, mock.MatchedBy(matchesState(t, updatedState)),
	).Run(toCallback(cancel)).Return(updatedState, nil)

	runnerMetrics.On("OnExecutionStarted", mock.Anything)
	runner.On(
		"executeTask", mock.Anything, mock.Anything, task,
	).Run(waitForContextCancelCallback(t))
	runnerMetrics.On("OnExecutionStopped")

	estimatedInflightDurationOverrideByTaskType := map[string]time.Duration{}
	if overrideEstimatedInflightDuration {
		estimatedInflightDurationOverrideByTaskType["task"] = estimatedInflightDuration
	}

	estimatedStallingDurationOverrideByTaskType := map[string]time.Duration{}
	if overrideEstimatedStallingDuration {
		estimatedStallingDurationOverrideByTaskType["task"] = estimatedStallingDuration
	}

	err = lockAndExecuteTask(
		ctx,
		taskStorage,
		registry,
		runnerMetrics,
		pingPeriod,
		pingTimeout,
		runner,
		taskInfo,
		24*time.Hour,   // hangingTaskTimeout
		time.Hour,      // inflightHangingTaskTimeout
		30*time.Minute, // stallingHangingTaskTimeout
		2,              // missedEstimatesUntilTaskIsHanging
		estimatedInflightDurationOverrideByTaskType,
		estimatedStallingDurationOverrideByTaskType,
		100, // maxSampledTaskGeneration
	)
	require.NoError(t, err)

	mock.AssertExpectationsForObjects(t, taskStorage, runner, runnerMetrics, task)
}

func TestTryExecutingTaskWithEstimatedDurationOverride(t *testing.T) {
	testTryExecutingTaskWithEstimatedDurationOverride(t, false, false)
	testTryExecutingTaskWithEstimatedDurationOverride(t, true, false)
	testTryExecutingTaskWithEstimatedDurationOverride(t, false, true)
	testTryExecutingTaskWithEstimatedDurationOverride(t, true, true)
}

func TestRunnerLoopReceiveTaskFailure(t *testing.T) {
	ctx := newContext()
	taskStorage := mocks.NewStorageMock()
	registry := NewRegistry()
	runner := &mockRunner{}
	handle := taskHandle{
		task: storage.TaskInfo{
			ID: taskID,
		},
		onClose: func() {},
	}

	runner.On("receiveTask", mock.Anything).Return(handle, assert.AnError)
	runnerLoop(ctx, registry, runner)
	mock.AssertExpectationsForObjects(t, taskStorage, runner)
}

func TestRunnerLoopSucceeds(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	taskStorage := mocks.NewStorageMock()
	registry := NewRegistry()
	runner := &mockRunner{}
	onCloseCallback := &mockCallback{}
	handle := taskHandle{
		task: storage.TaskInfo{
			ID: taskID,
		},
		onClose: onCloseCallback.Run,
	}

	runner.On("receiveTask", mock.Anything).Return(handle, nil)
	runner.On("lockAndExecuteTask", ctx, handle.task).Return(nil)
	onCloseCallback.On("Run").Run(toCallback(cancel))

	runnerLoop(ctx, registry, runner)
	mock.AssertExpectationsForObjects(t, taskStorage, runner, onCloseCallback)
}

func testListerLoop(
	t *testing.T,
	listenersPerChannel int,
	channelCount int,
	taskCount int,
) {

	ctx, cancel := context.WithCancel(newContext())
	tasks := make([]storage.TaskInfo, 0)
	for i := 0; i < taskCount; i++ {
		tasks = append(tasks, storage.TaskInfo{
			ID: fmt.Sprintf("TaskID%v", i),
		})
	}
	lister := newLister(
		ctx,
		func(ctx context.Context, limit uint64) ([]storage.TaskInfo, error) {
			return tasks, nil
		},
		uint64(channelCount),   // channelsCount
		100,                    // tasksToListLimit
		50*time.Millisecond,    // pollForTasksPeriodMin
		100*time.Millisecond,   // pollForTasksPeriodMax
		make(map[string]int64), // inflightTaskLimits
	)

	receivedTasks := make([]storage.TaskInfo, 0)
	var receivedTasksMutex sync.Mutex

	var wg sync.WaitGroup
	listenerCount := channelCount * listenersPerChannel
	wg.Add(listenerCount)

	listenerCtx := context.Background()

	for i := 0; i < channelCount; i++ {
		channel := lister.channels[i]

		for j := 0; j < listenersPerChannel; j++ {
			go func() {
				defer wg.Done()

				handle, _ := channel.receive(listenerCtx)
				defer handle.close()

				receivedTasksMutex.Lock()
				defer receivedTasksMutex.Unlock()
				receivedTasks = append(receivedTasks, handle.task)
			}()
		}
	}
	wg.Wait()

	require.Equal(t, listenerCount, len(receivedTasks))
	for _, task := range receivedTasks {
		require.Contains(t, tasks, task)
	}

	cancel()
	// Ensure that channels are closed.
	for _, channel := range lister.channels {
		_, err := channel.receive(listenerCtx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "closed")
	}
}

func TestListerLoop(t *testing.T) {
	testListerLoop(t, 1, 1, 2)
	testListerLoop(t, 1, 2, 1)
	testListerLoop(t, 1, 10, 3)
	testListerLoop(t, 1, 10, 21)
	testListerLoop(t, 3, 1, 2)
	testListerLoop(t, 3, 2, 1)
	testListerLoop(t, 3, 10, 3)
	testListerLoop(t, 3, 10, 21)
}

func TestListerLoopCancellingWhileReceiving(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	taskCount := 10
	channelCount := taskCount

	tasks := make([]storage.TaskInfo, 0)
	for i := 0; i < taskCount; i++ {
		tasks = append(tasks, storage.TaskInfo{
			ID: fmt.Sprintf("TaskID%v", i),
		})
	}
	lister := newLister(
		ctx,
		func(ctx context.Context, limit uint64) ([]storage.TaskInfo, error) {
			return tasks, nil
		},
		uint64(channelCount),   // channelsCount
		100,                    // tasksToListLimit
		50*time.Millisecond,    // pollForTasksPeriodMin
		100*time.Millisecond,   // pollForTasksPeriodMax
		make(map[string]int64), // inflightTaskLimits
	)

	receivedTasks := make([]storage.TaskInfo, 0)
	var receivedTasksMutex sync.Mutex

	var wg sync.WaitGroup
	wg.Add(channelCount)

	for i := 0; i < channelCount; i++ {
		channel := lister.channels[i]
		go func() {
			defer wg.Done()

			handle, err := channel.receive(ctx)
			if err == nil {
				defer handle.close()
				receivedTasksMutex.Lock()
				defer receivedTasksMutex.Unlock()
				receivedTasks = append(receivedTasks, handle.task)
			}

			if rand.Intn(2) == 0 {
				cancel()
			}
		}()
	}
	wg.Wait()

	for _, task := range receivedTasks {
		require.Contains(t, tasks, task)
	}
}

func TestHeartbeats(t *testing.T) {
	const host = "host-1"
	ctx, cancel := context.WithCancel(newContext())

	taskStorage := mocks.NewStorageMock()

	idx := uint32(0)
	wg := sync.WaitGroup{}
	inflightTasksReporter := func() uint32 {
		idx += 1
		return idx
	}

	taskStorage.On(
		"HeartbeatNode",
		mock.Anything,
		host,
		mock.Anything,
		uint32(1),
	).Return(nil).Once()
	taskStorage.On(
		"HeartbeatNode",
		mock.Anything,
		host,
		mock.Anything,
		uint32(2),
	).Return(nil).Once()
	taskStorage.On(
		"HeartbeatNode",
		mock.Anything,
		host,
		mock.Anything,
		uint32(3),
	).Run(
		func(args mock.Arguments) {
			cancel()
			wg.Done()
		},
	).Return(nil).Once()

	wg.Add(1)
	go startHeartbeats(ctx, 10*time.Millisecond, host, taskStorage, inflightTasksReporter)
	wg.Wait()
	mock.AssertExpectationsForObjects(t, taskStorage)
}

func TestRunnerForRunTaskRetryPolicy(t *testing.T) {
	retriableErr := errors.NewRetriableError(assert.AnError)
	unlimitedErr := errors.NewRetriableErrorWithIgnoreRetryLimit(
		assert.AnError,
	)

	for _, test := range []struct {
		name        string
		ignoreLimit bool
		err         error
		status      storage.TaskStatus
		count       uint64
		exceeded    bool
	}{
		{
			name:        "enabled",
			ignoreLimit: true,
			err:         retriableErr,
			status:      storage.TaskStatusRunning,
			count:       2,
		},
		{
			name:     "disabled",
			err:      retriableErr,
			status:   storage.TaskStatusReadyToCancel,
			count:    1,
			exceeded: true,
		},
		{
			name:   "error_flag",
			err:    unlimitedErr,
			status: storage.TaskStatusRunning,
			count:  1,
		},
		{
			name:        "non_retriable",
			ignoreLimit: true,
			err:         errors.NewNonRetriableError(retriableErr),
			status:      storage.TaskStatusReadyToCancel,
			count:       1,
		},
		{
			name:        "non_cancellable",
			ignoreLimit: true,
			err: errors.NewNonCancellableError(
				retriableErr,
			),
			status: storage.TaskStatusCancelled,
			count:  1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := newContext()
			taskStorage := mocks.NewStorageMock()
			task := NewTaskMock()
			policyTask := &mockTaskWithRetryPolicy{
				Task:             task,
				ignoreRetryLimit: test.ignoreLimit,
			}

			state := storage.TaskState{
				ID:                  taskID,
				Status:              storage.TaskStatusRunning,
				RetriableErrorCount: 1,
			}
			execCtx := newTestExecutionContext(
				policyTask, taskStorage, state,
			)
			task.On(
				"Run", mock.Anything, execCtx,
			).Return(test.err).Once()

			state.Status = test.status
			state.RetriableErrorCount = test.count
			if test.status != storage.TaskStatusRunning {
				state.ErrorCode = grpc_codes.Unknown
				state.ErrorMessage = test.err.Error()
			}

			task.On("Save").Return(state.State, nil).Once()
			taskStorage.On(
				"UpdateTask",
				ctx,
				mock.MatchedBy(matchesState(t, state)),
			).Return(state, nil).Once()

			runnerMetrics := &mockRunnerMetrics{}
			runnerMetrics.On(
				"OnExecutionError", test.err,
			).Return().Once()
			if test.exceeded {
				runnerMetrics.On(
					"OnExecutionError", mock.Anything,
				).Return().Once()
			}

			runner := runnerForRun{
				metrics:                       runnerMetrics,
				maxRetriableErrorCountDefault: 1,
			}
			runner.executeTask(ctx, execCtx, policyTask)
			mock.AssertExpectationsForObjects(
				t, task, taskStorage, runnerMetrics,
			)
		})
	}
}

func TestRunnerFinishCancellationWithPreparation(t *testing.T) {
	operationError := errors.NewDetailedErrorFull(
		fmt.Errorf("operation failed"),
		&errors.ErrorDetails{Code: 42, Message: "operation failure"},
		true, // Silent.
	)

	for _, test := range []struct {
		name          string
		originalError error
		result        error
	}{
		{
			name: "cancel",
		},
		{
			name:          "cancel_after_failure",
			originalError: operationError,
		},
		{
			name:          "cancel_with_terminal_error",
			originalError: operationError,
			result: errors.NewNonRetriableError(
				assert.AnError,
			),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := newContext()
			taskStorage := mocks.NewStorageMock()
			task := NewTaskMock()
			state := storage.TaskState{
				ID:           taskID,
				GenerationID: 42,
				Status:       storage.TaskStatusCancelling,
				State:        []byte{1},
			}

			if test.originalError != nil {
				state.SetError(test.originalError)
			}

			execCtx := newTestExecutionContext(
				task, taskStorage, state,
			)
			state.Status = storage.TaskStatusCancelled
			state.State = []byte{2}
			storedState := state
			storedState.EndedAt = time.Now()

			tx := &persistence.Transaction{}
			preparationCalls := 0
			preparation := func(
				ctx context.Context,
				actualTx *persistence.Transaction,
			) error {

				require.Same(t, tx, actualTx)
				preparationCalls++
				return nil
			}
			task.On("Save").Return(state.State, nil).Once()
			taskStorage.On(
				"UpdateTaskWithPreparation",
				mock.Anything,
				mock.MatchedBy(matchesState(t, state)),
				mock.Anything,
			).Run(func(args mock.Arguments) {
				prepare := args.Get(2).(func(
					context.Context,
					*persistence.Transaction,
				) error)
				err := prepare(
					args.Get(0).(context.Context), tx,
				)
				require.NoError(t, err)
			}).Return(storedState, nil).Once()

			complete := execCtx.FinishCancellationWithPreparation
			task.On(
				"Cancel", mock.Anything, execCtx,
			).Run(func(args mock.Arguments) {
				ctx := args.Get(0).(context.Context)
				err := complete(ctx, preparation)
				require.NoError(t, err)

				// Do not repeat preparation.
				err = complete(ctx, preparation)
				require.NoError(t, err)
			}).Return(test.result).Once()

			runnerMetrics := &mockRunnerMetrics{}
			if test.result != nil {
				runnerMetrics.On(
					"OnExecutionError", test.result,
				).Return().Once()
			}

			runner := runnerForCancel{metrics: runnerMetrics}
			runner.executeTask(ctx, execCtx, task)

			require.Equal(t, 1, preparationCalls)
			require.Equal(t, storedState, execCtx.taskState)
			mock.AssertExpectationsForObjects(
				t, task, taskStorage, runnerMetrics,
			)
		})
	}
}

func TestExecutionContextFinishCancellationRetry(t *testing.T) {
	for _, test := range []struct {
		name        string
		saveError   error
		updateError error
	}{
		{
			name:      "serialization",
			saveError: assert.AnError,
		},
		{
			name:        "storage",
			updateError: errors.NewRetriableError(assert.AnError),
		},
		{
			name:        "generation",
			updateError: errors.NewWrongGenerationError(),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := newContext()
			taskStorage := mocks.NewStorageMock()
			task := NewTaskMock()
			initialState := storage.TaskState{
				ID:           taskID,
				GenerationID: 42,
				Status:       storage.TaskStatusCancelling,
				State:        []byte{1},
			}

			initialState.SetError(errors.NewNonRetriableError(
				assert.AnError,
			))
			execCtx := newTestExecutionContext(
				task, taskStorage, initialState,
			)
			state := initialState
			state.State = []byte{2}
			state.Status = storage.TaskStatusCancelled

			preparation := func(
				context.Context, *persistence.Transaction,
			) error {

				return nil
			}
			if test.saveError != nil {
				task.On("Save").Return(
					[]byte(nil), test.saveError,
				).Once()
			} else {
				task.On("Save").Return(state.State, nil).Once()
				taskStorage.On(
					"UpdateTaskWithPreparation",
					ctx,
					mock.Anything,
					mock.Anything,
				).Run(
					matchesStateCallback(t, state),
				).Return(
					storage.TaskState{}, test.updateError,
				).Once()
			}

			err := execCtx.FinishCancellationWithPreparation(
				ctx, preparation,
			)
			expectedError := test.updateError
			if test.saveError != nil {
				expectedError = test.saveError
			}

			require.ErrorIs(t, err, expectedError)
			require.Equal(t, initialState, execCtx.taskState)
			require.False(t, execCtx.finished)

			// Resume from the last saved state with a new generation.
			initialState.GenerationID++
			state.GenerationID = initialState.GenerationID
			execCtx = newTestExecutionContext(
				task, taskStorage, initialState,
			)
			storedState := state
			storedState.EndedAt = time.Now()

			task.On("Save").Return(state.State, nil).Once()
			checkState := matchesStateCallback(t, state)
			taskStorage.On(
				"UpdateTaskWithPreparation",
				ctx,
				mock.Anything,
				mock.Anything,
			).Run(func(args mock.Arguments) {
				checkState(args)
				prepare := args.Get(2).(func(
					context.Context,
					*persistence.Transaction,
				) error)
				err := prepare(ctx, &persistence.Transaction{})
				require.NoError(t, err)
			}).Return(storedState, nil).Once()

			err = execCtx.FinishCancellationWithPreparation(
				ctx, preparation,
			)
			require.NoError(t, err)
			require.True(t, execCtx.finished)
			require.Equal(t, storedState, execCtx.taskState)
			mock.AssertExpectationsForObjects(t, task, taskStorage)
		})
	}
}

func TestRunnerFinishWithNonCancellableErrorAndPreparation(t *testing.T) {
	for _, test := range []struct {
		name           string
		nonCancellable bool
		errorMetric    string
	}{
		{
			name:        "cancellable",
			errorMetric: "OnExecutionError",
		},
		{
			name:           "non_cancellable",
			nonCancellable: true,
			errorMetric:    "OnExecutionErrorIgnoreSilence",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := newContext()
			taskStorage := mocks.NewStorageMock()
			task := NewTaskMock()
			state := storage.TaskState{
				ID:             taskID,
				GenerationID:   42,
				Status:         storage.TaskStatusRunning,
				State:          []byte{1},
				NonCancellable: test.nonCancellable,
			}

			execCtx := newTestExecutionContext(task, taskStorage, state)
			operationError := errors.NewDetailedErrorFull(
				fmt.Errorf("operation failed"),
				&errors.ErrorDetails{Code: 42, Message: "operation failure"},
				true, // Silent.
			)
			taskError := errors.NewNonCancellableError(operationError)
			state.Status = storage.TaskStatusCancelled
			state.State = []byte{2}
			state.SetError(taskError)
			storedState := state
			storedState.EndedAt = time.Now()

			tx := &persistence.Transaction{}
			preparationCalls := 0
			preparation := func(
				ctx context.Context,
				actualTx *persistence.Transaction,
			) error {

				require.Same(t, tx, actualTx)
				preparationCalls++
				return nil
			}
			task.On("Save").Return(state.State, nil).Once()
			taskStorage.On(
				"UpdateTaskWithPreparation",
				mock.Anything,
				mock.MatchedBy(matchesState(t, state)),
				mock.Anything,
			).Run(func(args mock.Arguments) {
				prepare := args.Get(2).(func(
					context.Context, *persistence.Transaction,
				) error)
				err := prepare(args.Get(0).(context.Context), tx)
				require.NoError(t, err)
			}).Return(storedState, nil).Once()

			task.On("Run", mock.Anything, execCtx).Run(func(args mock.Arguments) {
				ctx := args.Get(0).(context.Context)
				err := execCtx.FinishWithNonCancellableErrorAndPreparation(
					ctx, taskError, preparation,
				)
				require.NoError(t, err)

				// Do not repeat preparation.
				err = execCtx.FinishWithNonCancellableErrorAndPreparation(
					ctx, taskError, preparation,
				)
				require.NoError(t, err)
			}).Return(taskError).Once()

			runnerMetrics := &mockRunnerMetrics{}
			runnerMetrics.On(test.errorMetric, taskError).Return().Once()
			runner := runnerForRun{metrics: runnerMetrics}
			runner.executeTask(ctx, execCtx, task)

			require.Equal(t, 1, preparationCalls)
			require.Equal(t, storedState, execCtx.taskState)
			mock.AssertExpectationsForObjects(t, task, taskStorage, runnerMetrics)
		})
	}
}

func TestRunnerPreparedCompletionFailure(t *testing.T) {
	for _, test := range []struct {
		name   string
		run    bool
		err    error
		status storage.TaskStatus
	}{
		{
			name:   "cancel_retriable",
			err:    errors.NewRetriableError(assert.AnError),
			status: storage.TaskStatusCancelling,
		},
		{
			name:   "cancel_non_retriable",
			err:    errors.NewNonRetriableError(assert.AnError),
			status: storage.TaskStatusCancelled,
		},
		{
			name:   "run_retriable",
			run:    true,
			err:    errors.NewRetriableError(assert.AnError),
			status: storage.TaskStatusRunning,
		},
		{
			name:   "run_non_retriable",
			run:    true,
			err:    errors.NewNonRetriableError(assert.AnError),
			status: storage.TaskStatusReadyToCancel,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := newContext()
			taskStorage := mocks.NewStorageMock()
			taskStorage.Test(t)
			taskMock := NewTaskMock()
			taskMock.Test(t)
			runnerMetrics := &mockRunnerMetrics{}
			runnerMetrics.Test(t)
			initialState := storage.TaskState{
				ID:           taskID,
				GenerationID: 42,
				Status:       storage.TaskStatusCancelling,
				State:        []byte{1},
			}

			if test.run {
				initialState.Status = storage.TaskStatusRunning
			} else {
				initialState.SetError(errors.NewNonRetriableErrorf(
					"original task error",
				))
			}

			preparationCalls := 0
			task := &mockTaskWithPreparedCompletion{
				Task: taskMock,
				runError: errors.NewNonCancellableErrorf(
					"run failed",
				),
				preparation: func(
					context.Context, *persistence.Transaction,
				) error {

					preparationCalls++
					return test.err
				},
			}

			execCtx := newTestExecutionContext(
				task, taskStorage, initialState,
			)
			savedState := []byte{2}
			preparedState := initialState
			preparedState.State = savedState
			preparedState.Status = storage.TaskStatusCancelled
			if test.run {
				preparedState.SetError(task.runError)
			}

			checkPreparedState := matchesStateCallback(t, preparedState)
			taskStorage.On(
				"UpdateTaskWithPreparation",
				mock.Anything,
				mock.Anything,
				mock.Anything,
			).Run(func(args mock.Arguments) {
				checkPreparedState(args)
				prepare := args.Get(2).(func(
					context.Context, *persistence.Transaction,
				) error)
				err := prepare(
					args.Get(0).(context.Context),
					&persistence.Transaction{},
				)
				require.ErrorIs(t, err, test.err)
			}).Return(storage.TaskState{}, test.err).Once()

			state := initialState
			state.Status = test.status
			writeState := test.run ||
				test.status == storage.TaskStatusCancelled
			saveCount := 1
			if writeState {
				saveCount++
				state.State = savedState
				if test.run {
					if test.status == storage.TaskStatusRunning {
						state.RetriableErrorCount++
					} else {
						state.SetError(test.err)
					}
				}
			}

			storedState := state
			if test.status == storage.TaskStatusCancelled {
				storedState.EndedAt = time.Now()
			}

			taskMock.On("Save").Return(savedState, nil).Times(saveCount)
			if writeState {
				taskStorage.On(
					"UpdateTask",
					ctx,
					mock.Anything,
				).Run(
					matchesStateCallback(t, state),
				).Return(storedState, nil).Once()
			}

			runnerMetrics.On(
				"OnExecutionError", test.err,
			).Return().Once()
			if test.run {
				runner := runnerForRun{
					metrics:                       runnerMetrics,
					maxRetriableErrorCountDefault: 1,
				}

				runner.executeTask(ctx, execCtx, task)
			} else {
				runner := runnerForCancel{metrics: runnerMetrics}
				runner.executeTask(ctx, execCtx, task)
			}

			require.Equal(t, 1, preparationCalls)
			require.Equal(t, storedState, execCtx.taskState)
			require.Equal(
				t,
				test.status == storage.TaskStatusCancelled,
				execCtx.finished,
			)
			mock.AssertExpectationsForObjects(
				t, taskMock, taskStorage, runnerMetrics,
			)
		})
	}
}
