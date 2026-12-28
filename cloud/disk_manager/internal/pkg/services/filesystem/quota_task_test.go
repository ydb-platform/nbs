package filesystem

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func newCreateQuotaTask(
	storage resources.Storage,
	nfsFactory *nfs_mocks.FactoryMock,
) *createQuotaTask {

	return &createQuotaTask{
		storage: storage,
		factory: nfsFactory,
		request: &protos.CreateQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
			QuotaId:  "quota",
			MaxBytes: 1024,
			MaxNodes: 10,
		},
		state: &protos.CreateQuotaTaskState{},
	}
}

func expectDeleteQuota(
	ctx context.Context,
	storage *resources_mocks.StorageMock,
	nfsClient *nfs_mocks.ClientMock,
) {

	storage.On(
		"DeleteFilesystemQuota",
		ctx,
		"filesystem",
		"quota",
		"toplevel_task_id",
		mock.Anything,
	).Return(&resources.FilesystemQuotaMeta{
		DeleteTaskID: "toplevel_task_id",
	}, nil)
	nfsClient.On("DeleteQuota", ctx, "filesystem", "quota").Return(nil)
	storage.On(
		"FilesystemQuotaDeleted",
		ctx,
		"filesystem",
		"quota",
		mock.Anything,
	).Return(nil)
}

////////////////////////////////////////////////////////////////////////////////

func TestCreateQuotaTaskRun(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()
	execCtx := newExecutionContextMock()

	task := newCreateQuotaTask(storage, nfsFactory)

	storage.On(
		"CreateFilesystemQuota",
		ctx,
		mock.MatchedBy(func(quota resources.FilesystemQuotaMeta) bool {
			return quota.FilesystemID == "filesystem" &&
				quota.QuotaID == "quota" &&
				quota.MaxBytes == 1024 &&
				quota.MaxNodes == 10 &&
				quota.CreateTaskID == "toplevel_task_id"
		}),
	).Return(&resources.FilesystemQuotaMeta{
		FilesystemID: "filesystem",
		QuotaID:      "quota",
	}, nil)
	storage.On("FilesystemQuotaCreated", ctx, mock.Anything).Return(nil)

	nfsFactory.On("NewClient", ctx, "zone").Return(nfsClient, nil)
	nfsClient.On(
		"SetQuota",
		ctx,
		"filesystem",
		"quota",
		uint64(1024),
		uint64(10),
	).Return(nil)
	nfsClient.On("Close").Return(nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, storage, nfsFactory, nfsClient, execCtx)
	require.NoError(t, err)
}

func TestCreateQuotaTaskRunNotAccepted(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	execCtx := newExecutionContextMock()

	task := newCreateQuotaTask(storage, nfsFactory)

	storage.On(
		"CreateFilesystemQuota",
		ctx,
		mock.Anything,
	).Return((*resources.FilesystemQuotaMeta)(nil), nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, storage, execCtx)
	nfsFactory.AssertNotCalled(t, "NewClient", mock.Anything, mock.Anything)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonCancellableError()))
}

func TestCreateQuotaTaskCancel(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()
	execCtx := newExecutionContextMock()

	task := newCreateQuotaTask(storage, nfsFactory)

	expectDeleteQuota(ctx, storage, nfsClient)
	nfsFactory.On("NewClient", ctx, "zone").Return(nfsClient, nil)
	nfsClient.On("Close").Return(nil)

	err := task.Cancel(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, storage, nfsFactory, nfsClient, execCtx)
	require.NoError(t, err)
}

func TestDeleteQuotaTaskRun(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()
	execCtx := newExecutionContextMock()

	task := &deleteQuotaTask{
		storage: storage,
		factory: nfsFactory,
		request: &protos.DeleteQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
			QuotaId: "quota",
		},
		state: &protos.DeleteQuotaTaskState{},
	}

	expectDeleteQuota(ctx, storage, nfsClient)
	nfsFactory.On("NewClient", ctx, "zone").Return(nfsClient, nil)
	nfsClient.On("Close").Return(nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, storage, nfsFactory, nfsClient, execCtx)
	require.NoError(t, err)
}

func TestDeleteQuotaTaskRunInDisabledZone(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.WarnLevel),
	)
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	execCtx := newExecutionContextMock()

	task := &deleteQuotaTask{
		storage:       storage,
		factory:       nfsFactory,
		disabledZones: common.NewDisabledZones([]string{"zone"}),
		request: &protos.DeleteQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
			QuotaId: "quota",
		},
		state: &protos.DeleteQuotaTaskState{},
	}

	storage.On(
		"DeleteFilesystemQuota",
		ctx,
		"filesystem",
		"quota",
		"toplevel_task_id",
		mock.Anything,
	).Return(&resources.FilesystemQuotaMeta{}, nil)
	storage.On(
		"FilesystemQuotaDeleted",
		ctx,
		"filesystem",
		"quota",
		mock.Anything,
	).Return(nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, storage, execCtx)
	nfsFactory.AssertNotCalled(t, "NewClient", mock.Anything, mock.Anything)
	require.NoError(t, err)
}

func TestDeleteQuotaZone(t *testing.T) {
	testCases := []struct {
		name           string
		filesystemMeta *resources.FilesystemMeta
		expectedZoneID string
	}{
		{
			name:           "no filesystem record",
			filesystemMeta: nil,
			expectedZoneID: "zone",
		},
		{
			name:           "zone from filesystem record",
			filesystemMeta: &resources.FilesystemMeta{ZoneID: "cell"},
			expectedZoneID: "cell",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			storage := resources_mocks.NewStorageMock()
			nfsFactory := nfs_mocks.NewFactoryMock()
			scheduler := &tasks_mocks.SchedulerMock{}

			s := &service{
				scheduler:       scheduler,
				factory:         nfsFactory,
				resourceStorage: storage,
			}

			storage.On(
				"GetFilesystemMeta",
				ctx,
				"filesystem",
			).Return(testCase.filesystemMeta, nil)
			if testCase.filesystemMeta == nil {
				nfsFactory.On("HasZone", "zone").Return(true)
			}
			scheduler.On(
				"ScheduleNonCancellableTask",
				ctx,
				"filesystem.DeleteQuota",
				"",
				"",
				mock.MatchedBy(func(request *protos.DeleteQuotaRequest) bool {
					return request.Filesystem.ZoneId == testCase.expectedZoneID
				}),
			).Return("task", nil)

			taskID, err := s.DeleteQuota(ctx, &disk_manager.DeleteQuotaRequest{
				FilesystemId: &disk_manager.FilesystemId{
					ZoneId:       "zone",
					FilesystemId: "filesystem",
				},
				QuotaId: "quota",
			})
			mock.AssertExpectationsForObjects(t, storage, nfsFactory, scheduler)
			require.NoError(t, err)
			require.Equal(t, "task", taskID)
		})
	}
}

func TestAttachQuotaTaskRun(t *testing.T) {
	ctx := context.Background()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()
	session := nfs_mocks.NewSessionMock()
	execCtx := newExecutionContextMock()

	task := &attachQuotaTask{
		factory: nfsFactory,
		request: &protos.AttachQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
			QuotaId: "quota",
			Path:    "/dir/subdir",
		},
		state: &protos.AttachQuotaTaskState{},
	}

	nfsFactory.On("NewClient", ctx, "zone").Return(nfsClient, nil)
	nfsClient.On("ListQuotas", ctx, "filesystem").Return(
		[]nfs.Quota{
			{QuotaID: 1, Name: "other"},
			{QuotaID: 2, Name: "quota"},
		},
		nil,
	)
	nfsClient.On(
		"CreateSession",
		ctx,
		"filesystem",
		"",
		false,
	).Return(session, nil)
	nfsClient.On("Close").Return(nil)

	session.On(
		"GetNodeAttr",
		ctx,
		nfs.RootNodeID,
		"dir",
	).Return(nfs.Node{NodeID: 10}, nil)
	session.On(
		"GetNodeAttr",
		ctx,
		uint64(10),
		"subdir",
	).Return(nfs.Node{NodeID: 20}, nil)
	session.On("SetNodeQuotaID", ctx, uint64(20), uint32(2)).Return(nil)
	session.On("Close", ctx).Return(nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, nfsFactory, nfsClient, session)
	require.NoError(t, err)
}

func TestAttachQuotaTaskRunQuotaNotFound(t *testing.T) {
	ctx := context.Background()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()
	execCtx := newExecutionContextMock()

	task := &attachQuotaTask{
		factory: nfsFactory,
		request: &protos.AttachQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
			QuotaId: "quota",
			Path:    "/dir",
		},
		state: &protos.AttachQuotaTaskState{},
	}

	nfsFactory.On("NewClient", ctx, "zone").Return(nfsClient, nil)
	nfsClient.On("ListQuotas", ctx, "filesystem").Return([]nfs.Quota{}, nil)
	nfsClient.On("Close").Return(nil)

	err := task.Run(ctx, execCtx)
	mock.AssertExpectationsForObjects(t, nfsFactory, nfsClient)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}
