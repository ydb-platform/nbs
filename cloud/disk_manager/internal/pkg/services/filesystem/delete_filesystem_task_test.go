package filesystem

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestDeleteFilesystemTaskRun(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsDeleter := nfs_mocks.NewDeleterMock()
	execCtx := newExecutionContextMock()

	filesystem := &protos.FilesystemId{ZoneId: "zone", FilesystemId: "filesystem"}
	request := &protos.DeleteFilesystemRequest{Filesystem: filesystem}

	task := &deleteFilesystemTask{
		storage: storage,
		factory: nfsFactory,
		request: request,
		state:   &protos.DeleteFilesystemTaskState{},
	}

	storage.On(
		"DeleteFilesystem",
		ctx,
		"filesystem",
		"toplevel_task_id",
		mock.Anything,
	).Return(&resources.FilesystemMeta{
		DeleteTaskID: "toplevel_task_id",
	}, nil)
	storage.On("FilesystemDeleted", ctx, "filesystem", mock.Anything).Return(nil)

	nfsFactory.On("NewDeleter", ctx, "zone").Return(nfsDeleter, nil)
	nfsDeleter.On("Delete", ctx, "filesystem", false).Return(nil)
	nfsDeleter.On("Close").Return(nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, nfsFactory, nfsDeleter, execCtx)
	require.NoError(t, err)
}

func TestDeleteFilesystemTaskCancel(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsDeleter := nfs_mocks.NewDeleterMock()
	execCtx := newExecutionContextMock()

	filesystem := &protos.FilesystemId{ZoneId: "zone", FilesystemId: "filesystem"}
	request := &protos.DeleteFilesystemRequest{Filesystem: filesystem}

	task := &deleteFilesystemTask{
		storage: storage,
		factory: nfsFactory,
		request: request,
		state:   &protos.DeleteFilesystemTaskState{},
	}

	storage.On(
		"DeleteFilesystem",
		ctx,
		"filesystem",
		"toplevel_task_id",
		mock.Anything,
	).Return(&resources.FilesystemMeta{
		DeleteTaskID: "toplevel_task_id",
	}, nil)
	storage.On("FilesystemDeleted", ctx, "filesystem", mock.Anything).Return(nil)

	nfsFactory.On("NewDeleter", ctx, "zone").Return(nfsDeleter, nil)
	nfsDeleter.On("Delete", ctx, "filesystem", false).Return(nil)
	nfsDeleter.On("Close").Return(nil)

	err := task.Cancel(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, nfsFactory, nfsDeleter, execCtx)
	require.NoError(t, err)
}

func TestDeleteExternalFilesystemTaskRun(t *testing.T) {
	ctx := context.Background()
	scheduler := tasks_mocks.NewSchedulerMock()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	execCtx := newExecutionContextMock()

	filesystem := &protos.FilesystemId{ZoneId: "zone", FilesystemId: "filesystem"}
	request := &protos.DeleteFilesystemRequest{Filesystem: filesystem}

	task := &deleteFilesystemTask{
		storage:   storage,
		factory:   nfsFactory,
		scheduler: scheduler,
		request:   request,
		state:     &protos.DeleteFilesystemTaskState{},
	}

	externalTask := &deleteExternalFilesystemTask{
		storage:    storage,
		zonePolicy: zones.NewPolicy(nil),
		factory:    nfsFactory,
		request:    request,
		state:      &protos.DeleteFilesystemTaskState{},
	}

	scheduler.On("WaitTask", mock.Anything, mock.Anything).Return(mock.Anything, externalTask.Run(ctx, execCtx))
	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"filesystem.DeleteExternalFilesystem",
		mock.Anything,
		mock.Anything,
	).Return(mock.Anything, nil)

	execCtx.On("SaveState", mock.Anything).Return(nil)

	storage.On(
		"DeleteFilesystem",
		ctx,
		"filesystem",
		"toplevel_task_id",
		mock.Anything,
	).Return(&resources.FilesystemMeta{
		DeleteTaskID: "toplevel_task_id",
		IsExternal:   true,
	}, nil)
	storage.On("FilesystemDeleted", ctx, "filesystem", mock.Anything).Return(nil)

	err := task.Run(ctx, execCtx)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	mock.AssertExpectationsForObjects(t, scheduler, nfsFactory, execCtx)
}

// The task that waits for manual deletion of an external filesystem gets the
// zone from the metadata of the filesystem, not from the request.
func TestDeleteFilesystemTaskUsesActualZoneOfExternalFilesystem(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	execCtx := newExecutionContextMock()

	task := &deleteFilesystemTask{
		storage:   storage,
		factory:   nfsFactory,
		scheduler: scheduler,
		request: &protos.DeleteFilesystemRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
		},
		state: &protos.DeleteFilesystemTaskState{},
	}

	storage.On(
		"DeleteFilesystem",
		ctx,
		"filesystem",
		"toplevel_task_id",
		mock.Anything,
	).Return(&resources.FilesystemMeta{
		ZoneID:       "zone-shard1",
		DeleteTaskID: "toplevel_task_id",
		IsExternal:   true,
	}, nil)
	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"filesystem.DeleteExternalFilesystem",
		"",
		mock.MatchedBy(func(request *protos.DeleteFilesystemRequest) bool {
			return request.GetFilesystem().GetZoneId() == "zone-shard1" &&
				request.GetFilesystem().GetFilesystemId() == "filesystem"
		}),
	).Return("external", nil).Once()
	execCtx.On("SaveState", mock.Anything).Return(nil)
	scheduler.On("WaitTask", mock.Anything, mock.Anything, "external").
		Return(nil, nil).Once()
	storage.On("FilesystemDeleted", ctx, "filesystem", mock.Anything).
		Return(nil)

	err := task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(t, storage, scheduler, nfsFactory, execCtx)
}
