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

// The export does not lock the snapshot: it only checks that the snapshot is
// ready, so that incremental snapshots of the disk do not wait for it.
func TestExportReadsPrimarySnapshotWithoutLock(t *testing.T) {
	for _, tc := range []struct {
		name     string
		checkErr error
	}{
		{
			name: "ready",
		},
		{
			name: "not ready",
			checkErr: errors.NewSilentNonRetriableError(
				&storage.SnapshotNotReadyError{
					SnapshotID: "snapshot",
					Reason:     "not ready",
				},
			),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newContext()
			storageMock := storage_mocks.NewStorageMock()
			execCtx := tasks_mocks.NewExecutionContextMock()
			task := &exportSnapshotTask{
				config: &server_config.ExportConfig{
					SourceStorage: server_config.ExportConfig_PRIMARY.Enum(),
				},
				storage: storageMock,
				request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
				state:   &protos.ExportSnapshotTaskState{},
			}

			// Choosing the source does not touch the snapshot: the mocks fail
			// the test on a call without an expectation, such as LockSnapshot.
			execCtx.On("SaveState", ctx).Return(nil).Once()
			source, err := task.selectSource(
				ctx,
				execCtx,
				newSnapshotExportSourceRetries(task.state, 30*time.Minute),
			)
			require.NoError(t, err)
			require.Equal(t, "primary", task.state.Source)

			// The export checks the snapshot once, through the source.
			storageMock.On("CheckSnapshotReady", ctx, "snapshot").Return(
				storage.SnapshotMeta{ID: "snapshot", Ready: true},
				tc.checkErr,
			).Once()
			_, err = source.CheckSnapshotReady(ctx, "snapshot")
			require.Equal(t, tc.checkErr, err)
			mock.AssertExpectationsForObjects(t, storageMock, execCtx)
		})
	}
}
