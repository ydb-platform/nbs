package dataplane

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// The export locks the primary snapshot, as before, unless the parent task
// holds the resource: then incremental snapshots of the disk do not wait for
// the export.
func TestExportLocksPrimarySnapshotOnlyWithoutHold(t *testing.T) {
	for _, tc := range []struct {
		name     string
		skipLock bool
		locked   bool
	}{
		{
			name:     "held by the parent task",
			skipLock: true,
		},
		{
			name:   "locked",
			locked: true,
		},
		{
			name: "deleted before the lock",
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
				request: &protos.ExportSnapshotRequest{
					SnapshotId:       "snapshot",
					SkipSnapshotLock: tc.skipLock,
				},
				state: &protos.ExportSnapshotTaskState{},
			}

			// The mocks fail the test on a call without an expectation, such
			// as LockSnapshot of a held snapshot.
			if !tc.skipLock {
				execCtx.On("GetTaskID").Return("task")
				storageMock.On("LockSnapshot", ctx, "snapshot", "task").Return(
					tc.locked,
					nil,
				).Once()
			}
			if tc.skipLock || tc.locked {
				execCtx.On("SaveState", ctx).Return(nil).Once()
			}

			_, err := task.selectSource(
				ctx,
				execCtx,
				newSnapshotExportSourceRetries(task.state, 30*time.Minute),
			)
			if tc.skipLock || tc.locked {
				require.NoError(t, err)
				require.Equal(t, "primary", task.state.Source)
			} else {
				require.True(
					t,
					errors.Is(err, errors.NewEmptyNonRetriableError()),
				)
			}
			mock.AssertExpectationsForObjects(t, storageMock, execCtx)
		})
	}
}
