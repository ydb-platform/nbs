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

// The export does not lock the snapshot: it only checks that the snapshot is
// ready, so that incremental snapshots of the disk do not wait for it.
func TestExportReadsPrimarySnapshotWithoutLock(t *testing.T) {
	for _, checkErr := range []error{
		nil,
		errors.NewSilentNonRetriableError(&storage.SnapshotNotReadyError{
			SnapshotID: "snapshot",
			Reason:     "not ready",
		}),
	} {
		t.Run(fmt.Sprint(checkErr), func(t *testing.T) {
			ctx := newContext()
			storageMock := storage_mocks.NewStorageMock()
			execCtx := tasks_mocks.NewExecutionContextMock()

			// The mocks fail the test on a call without an expectation, such
			// as LockSnapshot.
			storageMock.On("CheckSnapshotReady", ctx, "snapshot").Return(
				storage.SnapshotMeta{ID: "snapshot", Ready: true},
				checkErr,
			).Once()
			if checkErr == nil {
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

			_, err := task.selectSource(
				ctx,
				execCtx,
				newSnapshotExportSourceRetries(task.state, 30*time.Minute),
			)
			if checkErr == nil {
				require.NoError(t, err)
				require.Equal(t, "primary", task.state.Source)
			} else {
				require.Equal(t, checkErr, err)
			}
			mock.AssertExpectationsForObjects(t, storageMock, execCtx)
		})
	}
}
