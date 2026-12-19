package images

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	service_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

func TestExportImageStartsCopyOnlyWhenReady(t *testing.T) {
	for _, ready := range []bool{false, true} {
		name := "CREATING"
		if ready {
			name = "READY"
		}

		t.Run(name, func(t *testing.T) {
			ctx := headers.Append(context.Background(), map[string]string{
				"x-task-id":      "compute-export-task",
				"x-operation-id": "compute-operation",
			})
			storage := resources_mocks.NewStorageMock()
			scheduler := tasks_mocks.NewSchedulerMock()
			execCtx := tasks_mocks.NewExecutionContextMock()
			storage.On("GetImageMeta", mock.Anything, "image").Return(
				&resources.ImageMeta{
					ID:       "image",
					FolderID: "folder",
					Ready:    ready,
				},
				nil,
			).Once()

			if ready {
				execCtx.On("GetTaskID").Return("export-task").Once()
				// The request is saved before the copy is scheduled.
				execCtx.On("SaveState", mock.Anything).Return(nil).Twice()
				scheduler.On(
					"ScheduleTask", mock.Anything,
					"dataplane.ExportImageToS3", "",
					mock.MatchedBy(func(
						req *dataplane_protos.ExportSnapshotRequest,
					) bool {

						return req.SnapshotId == "image" &&
							req.ImageId == "image" &&
							req.FolderId == "folder" &&
							req.ComputeTaskId == "compute-export-task" &&
							// The task does not hold the resource, so the copy
							// locks the snapshot.
							!req.SkipSnapshotLock
					}),
				).Return("copy-task", nil).Once()
				scheduler.On(
					"WaitTask", mock.Anything, execCtx, "copy-task",
				).Return(nil, errors.NewInterruptExecutionError()).Once()
			}

			task := &exportImageTask{
				scheduler: scheduler,
				storage:   storage,
				config:    &server_config.ExportConfig{},
				request: &api.ExportImageRequest{
					ImageId:  "image",
					FolderId: "folder",
				},
				state: &protos.ExportImageTaskState{},
			}
			err := task.Run(ctx, execCtx)
			if ready {
				require.ErrorIs(t, err, errors.NewInterruptExecutionError())
				require.Equal(t, "copy-task", task.state.DataplaneTaskId)
				require.NotNil(t, task.state.DataplaneRequest)
			} else {
				require.Equal(t, codes.Aborted, status.Code(err))
				require.Equal(
					t,
					"The image is being deleted or does not exist.",
					status.Convert(err).Message(),
				)
				require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
				require.Empty(t, task.state.DataplaneTaskId)
				scheduler.AssertNotCalled(
					t, "ScheduleTask", mock.Anything, mock.Anything,
					mock.Anything, mock.Anything,
				)
				execCtx.AssertNotCalled(t, "SaveState", mock.Anything)
			}

			mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)
		})
	}
}

func TestExportImageRejectsForbiddenOrWrongFolder(t *testing.T) {
	for _, forbidden := range []bool{false, true} {
		ctx := headers.SetIncomingTaskID(
			context.Background(), "compute-task",
		)
		storage := resources_mocks.NewStorageMock()
		storage.On("GetImageMeta", mock.Anything, "image").Return(
			&resources.ImageMeta{Ready: true, FolderID: "actual-folder"},
			nil,
		).Once()
		scheduler := tasks_mocks.NewSchedulerMock()
		execCtx := tasks_mocks.NewExecutionContextMock()
		task := &exportImageTask{
			storage: storage, scheduler: scheduler,
			config: &server_config.ExportConfig{},
			request: &api.ExportImageRequest{
				ImageId: "image", FolderId: "wrong-folder",
			},
			state: &protos.ExportImageTaskState{},
		}
		if forbidden {
			task.request.FolderId = "actual-folder"
			task.config.ForbiddenFolderIds = []string{"actual-folder"}
		}

		err := task.Run(ctx, execCtx)
		require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
		if forbidden {
			require.ErrorContains(t, err, "is forbidden")
		} else {
			require.ErrorContains(t, err, "folder does not match")
		}

		require.Empty(t, task.state.DataplaneTaskId)
		scheduler.AssertNotCalled(t, "ScheduleTask", mock.Anything,
			mock.Anything, mock.Anything, mock.Anything)
		execCtx.AssertNotCalled(t, "SaveState", mock.Anything)
		storage.AssertExpectations(t)
	}
}

func TestExportImageResumesExistingCopy(t *testing.T) {
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	response := &api.ExportResponse{
		Bucket: "bucket", ManifestKey: "prefix/manifest.json",
	}
	scheduler.On(
		"WaitTask", mock.Anything, execCtx, "existing-copy",
	).Return(response, nil).Once()
	execCtx.On("SaveState", mock.Anything).Return(nil).Once()
	task := &exportImageTask{
		scheduler: scheduler,
		state: &protos.ExportImageTaskState{
			DataplaneTaskId: "existing-copy",
		},
	}
	require.NoError(t, task.Run(context.Background(), execCtx))
	require.Equal(t, response, task.GetResponse())
	scheduler.AssertNotCalled(t, "ScheduleTask", mock.Anything,
		mock.Anything, mock.Anything, mock.Anything)
	mock.AssertExpectationsForObjects(t, scheduler, execCtx)
}

// After a restart, the task schedules the saved request again without reading
// the image, which the deletion may have marked: the copy may already run, and
// the scheduler returns it by the idempotency key.
func TestExportImageSchedulesSavedRequestAgain(t *testing.T) {
	ctx := context.Background()
	// The storage mock fails the test if the task reads the image.
	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	request := &dataplane_protos.ExportSnapshotRequest{
		SnapshotId:    "image",
		ImageId:       "image",
		ComputeTaskId: "compute-export-task",
	}

	execCtx.On("GetTaskID").Return("export-task").Once()
	scheduler.On(
		"ScheduleTask",
		mock.MatchedBy(func(ctx context.Context) bool {
			return headers.GetIdempotencyKey(ctx) == "export-task_export"
		}),
		"dataplane.ExportImageToS3",
		"",
		request,
	).Return("copy-task", nil).Once()
	execCtx.On("SaveState", ctx).Return(nil).Once()
	scheduler.On("WaitTask", ctx, execCtx, "copy-task").Return(
		nil,
		errors.NewInterruptExecutionError(),
	).Once()

	task := &exportImageTask{
		scheduler: scheduler,
		storage:   storage,
		config:    &server_config.ExportConfig{},
		request: &api.ExportImageRequest{
			ImageId:  "image",
			FolderId: "folder",
		},
		state: &protos.ExportImageTaskState{DataplaneRequest: request},
	}
	err := task.Run(ctx, execCtx)
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())
	require.Equal(t, "copy-task", task.state.DataplaneTaskId)
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)
}

func TestExportImageRequiresComputeTaskID(t *testing.T) {
	ctx := headers.SetIncomingOperationID(
		context.Background(), "compute-operation",
	)
	task := &exportImageTask{
		state: &protos.ExportImageTaskState{},
	}
	err := task.Run(ctx, nil)
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(t, err, "missing from x-task-id")
}

func TestExportImageDisabledReturnsUnimplemented(t *testing.T) {
	s := &service{}
	taskID, err := s.ExportImage(context.Background(), nil)
	require.Empty(t, taskID)
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.True(t, errors.IsSilent(err))
	require.False(t, errors.CanRetry(err))
}

// Compute gets InvalidArgument with what is wrong, so that it does not retry
// the request.
func TestExportImageRejectsInvalidEndpoint(t *testing.T) {
	ctx := headers.Append(context.Background(), map[string]string{
		"x-task-id": "compute-export-task",
	})
	s := &service{exportConfig: &server_config.ExportConfig{}}
	taskID, err := s.ExportImage(ctx, &api.ExportImageRequest{
		ImageId:  "image",
		FolderId: "folder",
		Dst: &api.ExportDestination{
			Endpoint: "storage.example.com",
			Bucket:   "bucket",
		},
	})
	require.Empty(t, taskID)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Equal(
		t,
		"invalid S3 endpoint: it must start with https:// or http://",
		status.Convert(err).Message(),
	)
	require.False(t, errors.CanRetry(err))

	// Compute shows the message to the user.
	details := status.Convert(err).Details()
	require.Len(t, details, 1)
	require.IsType(t, &api.ErrorDetails{}, details[0])
	require.False(t, details[0].(*api.ErrorDetails).Internal)
}

// Compute fills these fields, so it gets an internal error when one is missing.
func TestExportImageRejectsMissingComputeField(t *testing.T) {
	dst := &api.ExportDestination{
		Endpoint: "https://storage.example.com",
		Bucket:   "bucket",
	}
	for _, tc := range []struct {
		message  string
		noTaskID bool
		request  *api.ExportImageRequest
	}{
		{
			message: "image_id is required",
			request: &api.ExportImageRequest{FolderId: "folder", Dst: dst},
		},
		{
			message: "folder_id is required",
			request: &api.ExportImageRequest{ImageId: "image", Dst: dst},
		},
		{
			message:  "x-task-id must contain the Compute export task ID",
			noTaskID: true,
			request: &api.ExportImageRequest{
				ImageId:  "image",
				FolderId: "folder",
				Dst:      dst,
			},
		},
		{
			message: "dst is required",
			request: &api.ExportImageRequest{
				ImageId:  "image",
				FolderId: "folder",
			},
		},
	} {
		t.Run(tc.message, func(t *testing.T) {
			ctx := context.Background()
			if !tc.noTaskID {
				ctx = headers.Append(ctx, map[string]string{
					"x-task-id": "compute-export-task",
				})
			}
			s := &service{exportConfig: &server_config.ExportConfig{}}
			taskID, err := s.ExportImage(ctx, tc.request)
			require.Empty(t, taskID)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.Equal(t, tc.message, status.Convert(err).Message())
			require.False(t, errors.CanRetry(err))

			// Compute does not show the message to the user.
			details := status.Convert(err).Details()
			require.Len(t, details, 1)
			require.IsType(t, &api.ErrorDetails{}, details[0])
			require.True(t, details[0].(*api.ErrorDetails).Internal)
		})
	}
}

func TestImageExportRegistrationRequiresConfig(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		registry := tasks.NewRegistry()
		scheduler := tasks_mocks.NewSchedulerMock()
		scheduler.On(
			"ScheduleRegularTasks",
			mock.Anything,
			mock.Anything,
			mock.Anything,
		).Return()

		var exportConfig *server_config.ExportConfig
		if enabled {
			exportConfig = &server_config.ExportConfig{}
		}

		err := RegisterForExecution(
			context.Background(),
			&service_config.ImagesConfig{},
			nil, // disabledZones
			registry,
			scheduler,
			nil, // storage
			nil, // nbsFactory
			nil, // poolService
			nil, // cellSelector
			nil, // backupS3
			nil, // backupMetricsRegistry
			exportConfig,
		)
		require.NoError(t, err)
		require.Contains(
			t,
			registry.TaskTypesForExecution(),
			"images.ClearDeletedImages",
		)

		if enabled {
			require.Contains(
				t,
				registry.TaskTypesForExecution(),
				"images.ExportImage",
			)
			_, err := registry.NewTask("images.ExportImage")
			require.NoError(t, err)
		} else {
			require.NotContains(t, registry.TaskTypes(), "images.ExportImage")
			_, err := registry.NewTask("images.ExportImage")
			require.Error(t, err)
		}
	}
}
