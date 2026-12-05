package dataplane

import (
	"fmt"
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

// The snapshot is read only under the hold. The hold is refused when another
// export holds the snapshot or when it is being deleted.
func TestExportHoldsPrimarySnapshot(t *testing.T) {
	for _, holdErr := range []error{
		nil,
		errors.NewSilentNonRetriableError(
			&storage.SnapshotExportInProgressError{
				SnapshotID: "snapshot",
				TaskID:     "other",
			},
		),
		errors.NewSilentNonRetriableError(&storage.SnapshotNotReadyError{
			SnapshotID: "snapshot",
			Reason:     "not ready",
		}),
	} {
		t.Run(fmt.Sprint(holdErr), func(t *testing.T) {
			ctx := newContext()
			storageMock := storage_mocks.NewStorageMock()
			execCtx := tasks_mocks.NewExecutionContextMock()

			// The mocks fail the test on a call without an expectation, such
			// as LockSnapshot.
			execCtx.On("GetTaskID").Return("task")
			storageMock.On("HoldSnapshotForExport", ctx, "snapshot", "task").
				Return(holdErr).Once()
			if holdErr == nil {
				storageMock.On("CheckSnapshotReady", ctx, "snapshot").Return(
					storage.SnapshotMeta{ID: "snapshot", Ready: true},
					nil,
				).Once()
				execCtx.On("SaveState", ctx).Return(nil).Once()
			}

			task := &exportSnapshotTask{
				config: &server_config.ExportConfig{
					SourceStorage: server_config.ExportConfig_PRIMARY.Enum(),
				},
				storage: storageMock,
				request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
				state:   &protos.ExportSnapshotTaskState{},
			}

			_, meta, err := task.selectSource(
				ctx,
				execCtx,
				newSnapshotExportSourceRetries(task.state, 30*time.Minute),
			)
			if holdErr == nil {
				require.NoError(t, err)
				require.Equal(t, "snapshot", meta.ID)
				require.Equal(t, "primary", task.state.Source)
			} else {
				require.Equal(t, holdErr, err)
			}
			mock.AssertExpectationsForObjects(t, storageMock, execCtx)
		})
	}
}

func TestExportReleasesSnapshot(t *testing.T) {
	ctx := newContext()
	storageMock := storage_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	execCtx.On("GetTaskID").Return("task")
	storageMock.On("ReleaseSnapshotForExport", ctx, "snapshot", "task").
		Return(nil).Once()
	storageMock.On("UnlockSnapshot", ctx, "snapshot", "task").Return(nil).Once()

	task := &exportSnapshotTask{
		storage: storageMock,
		request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
		state:   &protos.ExportSnapshotTaskState{},
	}

	require.NoError(t, task.release(ctx, execCtx))
	mock.AssertExpectationsForObjects(t, storageMock, execCtx)
}
