package snapshots

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

// The task holds the snapshot whatever the config says: the mode comes from
// the state.
func newHoldingExportSnapshotTask(
	scheduler tasks.Scheduler,
	storage resources.Storage,
	state *protos.ExportSnapshotTaskState,
) (*exportSnapshotTask, tasks.Task) {

	state.HoldResource = true
	task := &exportSnapshotTask{
		scheduler: scheduler,
		storage:   storage,
		config:    &server_config.ExportConfig{},
		request: &api.ExportSnapshotRequest{
			SnapshotId: "snapshot",
			FolderId:   "folder",
		},
		state: state,
	}
	return task, tasks.NewExclusiveAccessTask(
		task,
		&snapshotExportHold{task: task},
	)
}

////////////////////////////////////////////////////////////////////////////////

// A new task takes the mode from the config. A task with a saved state keeps
// its mode when the config changes.
func TestExportSnapshotKeepsHoldModeOfStartedTask(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config bool
		state  *protos.ExportSnapshotTaskState
		holds  bool
	}{
		{
			name: "new task without hold",
		},
		{
			name:   "new task with hold",
			config: true,
			holds:  true,
		},
		{
			name: "holding task after the hold is disabled",
			state: &protos.ExportSnapshotTaskState{
				DataplaneTaskId: "copy-task",
				HoldResource:    true,
			},
			holds: true,
		},
		{
			name:   "task started without hold",
			config: true,
			state: &protos.ExportSnapshotTaskState{
				DataplaneTaskId: "copy-task",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var state []byte
			if tc.state != nil {
				var err error
				state, err = proto.Marshal(tc.state)
				require.NoError(t, err)
			}

			task := &exportSnapshotTask{
				config: &server_config.ExportConfig{HoldResource: &tc.config},
			}
			require.NoError(t, task.Load(nil, state))

			hold := &snapshotExportHold{task: task}
			require.Equal(t, tc.holds, hold.IsExclusive())
			// The export keeps the retry limit in both modes.
			require.False(t, hold.IgnoreRetryLimit())
		})
	}
}

func TestExportSnapshotHoldsSnapshotUntilTaskEnds(t *testing.T) {
	ctx := headers.Append(context.Background(), map[string]string{
		"x-task-id": "compute-export-task",
	})
	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewPreparingExecutionContextMock()
	task, wrapped := newHoldingExportSnapshotTask(
		scheduler,
		storage,
		&protos.ExportSnapshotTaskState{},
	)

	// The mode is saved in the transaction that takes the hold.
	var calls []string
	execCtx.On("GetTaskID").Return("export-task")
	storage.On(
		"HoldSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Run(func(mock.Arguments) {
		require.True(t, task.state.HoldResource)
		calls = append(calls, "hold")
	}).Return(nil).Once()

	// The export runs under the hold.
	storage.On("GetSnapshotMeta", ctx, "snapshot").Return(
		&resources.SnapshotMeta{
			ID:       "snapshot",
			FolderID: "folder",
			Ready:    true,
		},
		nil,
	).Run(func(mock.Arguments) {
		calls = append(calls, "export")
	}).Once()
	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"dataplane.ExportSnapshotToS3",
		"",
		// The task holds the snapshot, so the copy does not lock it.
		mock.MatchedBy(func(req *dataplane_protos.ExportSnapshotRequest) bool {
			return req.SkipSnapshotLock
		}),
	).Return("copy-task", nil).Once()
	execCtx.On("SaveState", ctx).Return(nil).Times(3)
	scheduler.On("WaitTask", ctx, mock.Anything, "copy-task").Return(
		&api.ExportResponse{},
		nil,
	).Once()

	// The task releases the snapshot when it finishes.
	storage.On(
		"ReleaseSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Run(func(mock.Arguments) {
		calls = append(calls, "release")
	}).Return(nil).Once()

	require.NoError(t, wrapped.Run(ctx, execCtx))
	require.Equal(t, []string{"hold", "export", "release"}, calls)
	require.NotNil(t, task.state.Response)
	mock.AssertExpectationsForObjects(
		t,
		storage,
		scheduler,
		execCtx.ExecutionContextMock,
	)
}

// The client can act on these errors, so they get their own messages.
func TestExportSnapshotHoldErrorsArePublic(t *testing.T) {
	for _, tc := range []struct {
		err     error
		message string
	}{
		{
			err: &resources.NotReadyForExportError{
				ResourceID: "snapshot",
				Reason:     "not ready",
			},
			message: "The snapshot is being deleted or does not exist.",
		},
		{
			err: &resources.ExportInProgressError{
				ResourceID: "snapshot",
				TaskID:     "other-export-task",
			},
			message: "Export of the snapshot is already in progress.",
		},
	} {
		t.Run(tc.message, func(t *testing.T) {
			ctx := context.Background()
			storage := resources_mocks.NewStorageMock()
			execCtx := tasks_mocks.NewPreparingExecutionContextMock()
			_, wrapped := newHoldingExportSnapshotTask(
				nil,
				storage,
				&protos.ExportSnapshotTaskState{},
			)

			// The mocks fail the test if the export starts without the hold.
			execCtx.On("GetTaskID").Return("export-task")
			storage.On(
				"HoldSnapshotForExport",
				ctx,
				mock.Anything,
				"snapshot",
				"export-task",
			).Return(errors.NewSilentNonRetriableError(tc.err)).Once()

			err := wrapped.Run(ctx, execCtx)
			require.Equal(t, grpc_codes.Aborted, grpc_status.Code(err))
			require.Equal(t, tc.message, grpc_status.Convert(err).Message())
			require.True(t, errors.IsPublic(err))
			require.True(t, errors.IsSilent(err))

			// The operation gets the same message.
			var state tasks_storage.TaskState
			state.SetError(err)
			require.Equal(t, grpc_codes.Aborted, state.ErrorCode)
			require.Equal(t, tc.message, state.ErrorMessage)
			require.False(t, errors.CanRetry(err))
			mock.AssertExpectationsForObjects(
				t,
				storage,
				execCtx.ExecutionContextMock,
			)
		})
	}
}

// The deletion can mark the snapshot after the hold is taken: the client gets
// the same message as when the hold is refused.
func TestExportSnapshotReportsDeletionAfterHold(t *testing.T) {
	ctx := headers.Append(context.Background(), map[string]string{
		"x-task-id": "compute-export-task",
	})
	storage := resources_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewPreparingExecutionContextMock()
	_, wrapped := newHoldingExportSnapshotTask(
		nil,
		storage,
		&protos.ExportSnapshotTaskState{},
	)

	// The mocks fail the test if the copy starts.
	execCtx.On("GetTaskID").Return("export-task")
	storage.On(
		"HoldSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Return(nil).Once()
	storage.On("GetSnapshotMeta", ctx, "snapshot").Return(
		&resources.SnapshotMeta{
			ID:       "snapshot",
			FolderID: "folder",
			Ready:    false,
		},
		nil,
	).Once()

	err := wrapped.Run(ctx, execCtx)
	require.Equal(t, grpc_codes.Aborted, grpc_status.Code(err))
	require.Equal(
		t,
		"The snapshot is being deleted or does not exist.",
		grpc_status.Convert(err).Message(),
	)
	require.True(t, errors.IsPublic(err))
	require.False(t, errors.CanRetry(err))
	mock.AssertExpectationsForObjects(
		t,
		storage,
		execCtx.ExecutionContextMock,
	)
}

// The cancellation releases the snapshot only after the copy has ended.
func TestExportSnapshotReleasesSnapshotAfterCopyEnds(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewPreparingExecutionContextMock()
	_, wrapped := newHoldingExportSnapshotTask(
		scheduler,
		storage,
		&protos.ExportSnapshotTaskState{
			DataplaneTaskId: "copy-task",
			HoldResource:    true,
		},
	)

	scheduler.On("CancelTask", ctx, "copy-task").Return(true, nil).Twice()
	scheduler.On("WaitTaskEnded", ctx, "copy-task").Return(
		errors.NewInterruptExecutionError(),
	).Once()
	err := wrapped.Cancel(ctx, execCtx)
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())

	scheduler.On("WaitTaskEnded", ctx, "copy-task").Return(nil).Once()
	execCtx.On("GetTaskID").Return("export-task").Once()
	storage.On(
		"ReleaseSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Return(nil).Once()
	require.NoError(t, wrapped.Cancel(ctx, execCtx))
	mock.AssertExpectationsForObjects(
		t,
		storage,
		scheduler,
		execCtx.ExecutionContextMock,
	)
}

// The state can be lost after the copy is scheduled. The restored task finds
// the copy by the saved request and releases the snapshot only after the copy
// has ended.
func TestExportSnapshotCancelsCopyWithUnsavedID(t *testing.T) {
	ctx := headers.Append(context.Background(), map[string]string{
		"x-task-id": "compute-export-task",
	})
	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewPreparingExecutionContextMock()
	task, wrapped := newHoldingExportSnapshotTask(
		scheduler,
		storage,
		&protos.ExportSnapshotTaskState{},
	)

	var calls []string
	var requests []proto.Message
	execCtx.On("GetTaskID").Return("export-task")
	storage.On(
		"HoldSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Return(nil).Once()
	storage.On("GetSnapshotMeta", ctx, "snapshot").Return(
		&resources.SnapshotMeta{
			ID:       "snapshot",
			FolderID: "folder",
			Ready:    true,
		},
		nil,
	).Once()
	scheduler.On(
		"ScheduleTask",
		mock.MatchedBy(func(ctx context.Context) bool {
			return headers.GetIdempotencyKey(ctx) == "export-task_export"
		}),
		"dataplane.ExportSnapshotToS3",
		"",
		mock.Anything,
	).Run(func(args mock.Arguments) {
		calls = append(calls, "schedule")
		requests = append(requests, args.Get(3).(proto.Message))
	}).Return("copy-task", nil).Twice()

	// The state with the request is saved, the one with the ID of the copy
	// is lost.
	var saved []byte
	execCtx.On("SaveState", ctx).Run(func(mock.Arguments) {
		var err error
		saved, err = task.Save()
		require.NoError(t, err)
	}).Return(nil).Once()
	execCtx.On("SaveState", ctx).Return(
		errors.NewRetriableErrorf("lost"),
	).Once()
	require.Error(t, wrapped.Run(ctx, execCtx))

	state := &protos.ExportSnapshotTaskState{}
	require.NoError(t, proto.Unmarshal(saved, state))
	require.Empty(t, state.DataplaneTaskId)
	_, restored := newHoldingExportSnapshotTask(scheduler, storage, state)

	scheduler.On("CancelTask", ctx, "copy-task").Run(func(mock.Arguments) {
		calls = append(calls, "cancel")
	}).Return(true, nil).Once()
	scheduler.On("WaitTaskEnded", ctx, "copy-task").Run(func(mock.Arguments) {
		calls = append(calls, "wait")
	}).Return(nil).Once()
	storage.On(
		"ReleaseSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Run(func(mock.Arguments) {
		calls = append(calls, "release")
	}).Return(nil).Once()

	require.NoError(t, restored.Cancel(ctx, execCtx))
	require.Equal(
		t,
		[]string{"schedule", "schedule", "cancel", "wait", "release"},
		calls,
	)
	require.True(t, proto.Equal(requests[0], requests[1]))
	mock.AssertExpectationsForObjects(
		t,
		storage,
		scheduler,
		execCtx.ExecutionContextMock,
	)
}

// The task saves the request before it schedules the copy, so without the
// request there is no copy to cancel.
func TestExportSnapshotReleasesWithoutCopy(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewPreparingExecutionContextMock()
	_, wrapped := newHoldingExportSnapshotTask(
		scheduler,
		storage,
		&protos.ExportSnapshotTaskState{},
	)

	// The scheduler mock fails the test if the task schedules or cancels a
	// copy.
	execCtx.On("GetTaskID").Return("export-task").Once()
	storage.On(
		"ReleaseSnapshotForExport",
		ctx,
		mock.Anything,
		"snapshot",
		"export-task",
	).Return(nil).Once()
	require.NoError(t, wrapped.Cancel(ctx, execCtx))
	mock.AssertExpectationsForObjects(
		t,
		storage,
		scheduler,
		execCtx.ExecutionContextMock,
	)
}
