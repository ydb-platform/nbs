package dataplane

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestExportFromPrimaryStorageDoesNotLockSnapshot(t *testing.T) {
	ctx := newContext()
	storageMock := storage_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	// The mocks fail the test on a call without an expectation, such as
	// LockSnapshot.
	storageMock.On("CheckSnapshotReady", ctx, "snapshot").Return(
		storage.SnapshotMeta{ID: "snapshot", Ready: true},
		nil,
	).Once()
	execCtx.On("SaveState", ctx).Return(nil).Once()

	task := &exportSnapshotTask{
		config: &server_config.ExportConfig{
			SourceStorage: server_config.ExportConfig_PRIMARY.Enum(),
		},
		storage: storageMock,
		request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
		state:   &protos.ExportSnapshotTaskState{},
	}

	_, err := task.selectSource(
		ctx,
		execCtx,
		newSnapshotExportSourceRetries(task.state, 30*time.Minute),
	)
	require.NoError(t, err)
	require.Equal(t, "primary", task.state.Source)
	mock.AssertExpectationsForObjects(t, storageMock, execCtx)
}

func TestExportReleasesLockTakenBeforeUpdate(t *testing.T) {
	ctx := newContext()
	storageMock := storage_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	execCtx.On("GetTaskID").Return("task").Once()
	storageMock.On("UnlockSnapshot", ctx, "snapshot", "task").Return(nil).Once()

	task := &exportSnapshotTask{
		storage: storageMock,
		request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
		state:   &protos.ExportSnapshotTaskState{},
	}

	require.NoError(t, task.release(ctx, execCtx))
	mock.AssertExpectationsForObjects(t, storageMock, execCtx)
}

func TestExportDistinguishesSnapshotThatIsNotReady(t *testing.T) {
	testCases := []struct {
		name     string
		err      error
		notReady bool
	}{
		{
			name:     "not ready",
			err:      errors.NewSilentNonRetriableErrorf("not ready"),
			notReady: true,
		},
		{
			name: "storage is unavailable",
			err:  errors.NewRetriableErrorf("storage is unavailable"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newContext()
			storageMock := storage_mocks.NewStorageMock()
			execCtx := tasks_mocks.NewExecutionContextMock()

			storageMock.On("CheckSnapshotReady", ctx, "snapshot").Return(
				storage.SnapshotMeta{},
				tc.err,
			).Once()

			task := &exportSnapshotTask{
				config: &server_config.ExportConfig{
					SourceStorage: server_config.ExportConfig_PRIMARY.Enum(),
				},
				storage: storageMock,
				request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
				state:   &protos.ExportSnapshotTaskState{},
			}

			_, err := task.selectSource(
				ctx,
				execCtx,
				newSnapshotExportSourceRetries(task.state, 30*time.Minute),
			)
			require.ErrorIs(t, err, tc.err)

			var notReady *snapshotExportSourceNotReadyError
			require.Equal(t, tc.notReady, errors.As(err, &notReady))
			mock.AssertExpectationsForObjects(t, storageMock, execCtx)
		})
	}
}
