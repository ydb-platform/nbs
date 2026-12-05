package snapshots

import (
	"testing"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// The task only drives dataplane.DeleteBackupSnapshotData, which deletes the
// meta and the chunk map.
func TestDeleteBackupMetaTask(t *testing.T) {
	ctx := test.NewContext()

	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("delete-meta")

	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"dataplane.DeleteBackupSnapshotData",
		"",
		mock.MatchedBy(func(request *dataplane_protos.DeleteBackupSnapshotDataRequest) bool {
			return request.SnapshotId == "snap1"
		}),
	).Return("dataplane1", nil)
	scheduler.On(
		"WaitTask",
		mock.Anything,
		execCtx,
		"dataplane1",
	).Return(&empty.Empty{}, nil)
	storage.On(
		"GetSnapshotBackupDeleteQueue",
		mock.Anything,
		10,
	).Return([]resources.SnapshotBackupID{{
		DiskID:     "disk1",
		SnapshotID: "snap1",
	}}, nil).Once()
	storage.On(
		"GetSnapshotBackupDeleteQueue",
		mock.Anything,
		10,
	).Return([]resources.SnapshotBackupID{}, nil).Once()
	storage.On(
		"SnapshotBackupDeletionsCompleted",
		mock.Anything,
		[]string{"snap1"},
	).Return(nil)

	task := &deleteBackupMetaTask{
		scheduler: scheduler,
		storage:   storage,
		batchSize: 10,
	}

	err := task.Run(ctx, execCtx)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)

}
