package dataplane

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/mocks"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

func newSnapshotTransferForTest() *transferFromSnapshotToDiskTask {
	request := newRestoreFromSnapshotRequest()
	return &transferFromSnapshotToDiskTask{
		request: &protos.TransferFromSnapshotToDiskRequest{
			SrcSnapshotId: request.SrcId, SrcKind: request.SrcKind,
			SrcDiskId: "source-disk", DstDisk: request.DstDisk,
			DstEncryption:    request.DstEncryption,
			ExpectedFolderId: request.ExpectedFolderId,
		},
		state:             &protos.TransferFromSnapshotToDiskTaskState{},
		config:            &config.DataplaneConfig{},
		performanceConfig: &performance_config.PerformanceConfig{},
	}
}

type snapshotTransferExecutionContext struct {
	*tasks_mocks.ExecutionContextMock
	save func(context.Context) error
}

func (c *snapshotTransferExecutionContext) SaveState(
	ctx context.Context,
) error {

	return c.save(ctx)
}

func TestSnapshotTransferBackupRetries(t *testing.T) {
	// Reload after interruption at every durable boundary.
	for _, boundary := range []string{
		"decision save",
		"schedule",
		"child save",
		"wait",
	} {
		t.Run(boundary, func(t *testing.T) {
			ctx := newContext()
			task := newSnapshotTransferForTest()
			snapshotStorage := storage_mocks.NewStorageMock()
			snapshotStorage.On(
				"CheckSnapshotReadyOrBackedUp",
				mock.Anything,
				"snapshot",
			).Return(
				nil,
				nil,
			)
			task.storage = snapshotStorage
			scheduler := tasks_mocks.NewSchedulerMock()
			task.scheduler = scheduler
			execCtx := &snapshotTransferExecutionContext{
				ExecutionContextMock: tasks_mocks.NewExecutionContextMock(),
			}

			execCtx.On("GetTaskID").Return("parent")
			interrupted := errors.NewRetriableErrorf("interrupted")
			var saved []byte
			saves := 0
			execCtx.save = func(context.Context) error {
				saves++
				if boundary == "decision save" && saves == 1 ||
					boundary == "child save" && saves == 2 {
					return interrupted
				}

				var err error
				saved, err = task.Save()
				return err
			}

			scheduleContext := mock.MatchedBy(
				func(ctx context.Context) bool {
					return headers.GetIdempotencyKey(ctx) == "parent_transfer_from_backup"
				},
			)
			childRequest := mock.MatchedBy(
				func(request *protos.TransferFromBackupToDiskRequest) bool {
					require.Equal(t, task.request.SrcKind, request.SrcKind)
					require.Equal(t, task.request.SrcSnapshotId, request.SrcId)
					require.Equal(t, task.request.SrcDiskId, request.SrcDiskId)
					require.Equal(t, task.request.ExpectedFolderId, request.ExpectedFolderId)
					require.True(t, proto.Equal(task.request.DstDisk, request.DstDisk))
					require.True(
						t,
						proto.Equal(
							task.request.DstEncryption,
							request.DstEncryption,
						),
					)
					require.True(t, request.WriteZeroChunks)
					return true
				},
			)
			if boundary == "schedule" {
				scheduler.On(
					"ScheduleZonalTask",
					scheduleContext,
					"dataplane.TransferFromBackupToDisk",
					"",
					restoreTestZoneID,
					childRequest,
				).Return("", interrupted).Once()
			}

			scheduler.On(
				"ScheduleZonalTask",
				scheduleContext,
				"dataplane.TransferFromBackupToDisk",
				"",
				restoreTestZoneID,
				childRequest,
			).Return("child", nil)
			if boundary == "wait" {
				scheduler.On(
					"WaitTask",
					mock.Anything,
					execCtx,
					"child",
				).Return(
					nil,
					interrupted,
				).Once()
			}

			scheduler.On(
				"WaitTask",
				mock.Anything,
				execCtx,
				"child",
			).Return(
				&empty.Empty{},
				nil,
			).Once()

			require.Same(t, interrupted, task.Run(ctx, execCtx))
			requestBytes, err := proto.Marshal(task.request)
			require.NoError(t, err)
			require.NoError(t, task.Load(requestBytes, saved))
			// A persisted backup source ignores subsequent database/flag changes.
			require.NoError(t, task.Run(ctx, execCtx))
			require.Equal(
				t,
				protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3,
				task.state.SelectedSource,
			)
			require.Equal(t, "child", task.state.TransferFromBackupTaskId)
			require.EqualValues(t, 1, task.state.Progress)
			checks := 1
			if boundary == "decision save" {
				checks = 2
			}

			snapshotStorage.AssertNumberOfCalls(
				t,
				"CheckSnapshotReadyOrBackedUp",
				checks,
			)
			schedules := 2
			if boundary == "decision save" {
				schedules = 1
			}

			scheduler.AssertNumberOfCalls(t, "ScheduleZonalTask", schedules)
			scheduler.AssertExpectations(t)
		},
		)
	}
}

func TestSnapshotTransferRejectsInvalidBackupRequest(t *testing.T) {
	for _, invalid := range []string{
		"unknown source kind",
		"no original disk",
		"no destination",
	} {
		t.Run(invalid, func(t *testing.T) {
			task := newSnapshotTransferForTest()
			task.state.SelectedSource =
				protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3
			switch invalid {
			case "unknown source kind":
				task.request.SrcKind =
					protos.BackupSourceKind_BACKUP_SOURCE_KIND_UNSPECIFIED
			case "no original disk":
				task.request.SrcDiskId = ""
			case "no destination":
				task.request.DstDisk = nil
			}

			task.scheduler = tasks_mocks.NewSchedulerMock()
			err := task.Run(newContext(), tasks_mocks.NewExecutionContextMock())
			require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
		},
		)
	}
}

func TestSnapshotTransferOrdinarySourceIsPinned(t *testing.T) {
	task := newSnapshotTransferForTest()
	snapshotStorage := storage_mocks.NewStorageMock()
	task.storage = snapshotStorage
	meta := storage.SnapshotMeta{
		ID:          "snapshot",
		ChunkCount:  3,
		StorageSize: chunkSize,
	}

	snapshotStorage.On(
		"CheckSnapshotReadyOrBackedUp",
		mock.Anything,
		"snapshot",
	).Return(
		&meta,
		nil,
	).Once()
	snapshotStorage.On(
		"CheckSnapshotReady",
		mock.Anything,
		"snapshot",
	).Return(
		meta,
		nil,
	).Twice()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("SaveState", mock.Anything).Return(nil)
	execCtx.On("SetEstimatedInflightDuration", mock.Anything)
	mountErr := errors.NewRetriableErrorf("mount failed")
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsFactory.On(
		"GetClient",
		mock.Anything,
		restoreTestZoneID,
	).Return(
		nil,
		mountErr,
	)
	task.nbsFactory = nbsFactory
	require.Same(t, mountErr, task.Run(newContext(), execCtx))
	require.Equal(
		t,
		protos.TransferFromSnapshotToDiskTaskState_SNAPSHOT_STORAGE,
		task.state.SelectedSource,
	)
	// A disappeared source must fail instead of changing backend.
	snapshotStorage.On(
		"CheckSnapshotReady",
		mock.Anything,
		"snapshot",
	).Return(
		storage.SnapshotMeta{},
		errors.NewSilentNonRetriableErrorf(
			"not found",
		),
	).Once()
	require.ErrorContains(t, task.Run(newContext(), execCtx), "not found")
	snapshotStorage.AssertExpectations(t)
}

func TestSnapshotTransferReadinessError(t *testing.T) {
	task := newSnapshotTransferForTest()
	snapshotStorage := storage_mocks.NewStorageMock()
	task.storage = snapshotStorage
	expected := errors.NewRetriableErrorf("database unavailable")
	snapshotStorage.On(
		"CheckSnapshotReadyOrBackedUp",
		mock.Anything,
		"snapshot",
	).Return(
		nil,
		expected,
	)
	require.Same(
		t,
		expected,
		task.Run(
			newContext(),
			tasks_mocks.NewExecutionContextMock(),
		),
	)
	require.Equal(
		t,
		protos.TransferFromSnapshotToDiskTaskState_UNDECIDED,
		task.state.SelectedSource,
	)
}

func TestSnapshotTransferBackupMetadata(t *testing.T) {
	task := newSnapshotTransferForTest()
	task.state.TransferFromBackupTaskId = "child"
	scheduler := tasks_mocks.NewSchedulerMock()
	task.scheduler = scheduler
	scheduler.On(
		"GetTaskMetadata",
		mock.Anything,
		"child",
	).Return(
		&protos.TransferFromBackupToDiskMetadata{
			Progress: 0.5,
		},
		nil,
	).Once()
	message, err := task.GetMetadata(newContext())
	require.NoError(t, err)
	require.Equal(
		t,
		&protos.TransferFromSnapshotToDiskMetadata{
			Progress:                 0.5,
			TransferFromBackupTaskId: "child",
		},
		message,
	)
	task.state.Progress = 1
	message, err = task.GetMetadata(newContext())
	require.NoError(t, err)
	require.EqualValues(
		t,
		1,
		message.(*protos.TransferFromSnapshotToDiskMetadata).Progress,
	)
	scheduler.AssertNumberOfCalls(t, "GetTaskMetadata", 1)
}

func TestCreateSnapshotFromSnapshotRejectsBackupOnlySource(t *testing.T) {
	snapshotStorage := storage_mocks.NewStorageMock()
	snapshotStorage.On(
		"CheckSnapshotReadyOrBackedUp",
		mock.Anything,
		"snapshot",
	).Return(
		nil,
		nil,
	).Once()
	task := createSnapshotFromSnapshotTask{
		storage: snapshotStorage,
		request: &protos.CreateSnapshotFromSnapshotRequest{
			SrcSnapshotId: "snapshot",
			DstSnapshotId: "copy",
		},
		state: &protos.CreateSnapshotFromSnapshotTaskState{},
	}

	err := task.Run(newContext(), tasks_mocks.NewExecutionContextMock())
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.ErrorContains(t, err, "cannot be shallow copied")
	snapshotStorage.AssertNotCalled(
		t,
		"CreateSnapshot",
		mock.Anything,
		mock.Anything,
	)
}

func TestSnapshotTransferBackupChildFailure(t *testing.T) {
	task := newSnapshotTransferForTest()
	task.state.SelectedSource =
		protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3
	task.state.TransferFromBackupTaskId = "child"
	scheduler := tasks_mocks.NewSchedulerMock()
	task.scheduler = scheduler
	expected := errors.NewSilentNonRetriableErrorf("backup not found")
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("parent").Once()
	execCtx.On("SaveState", mock.Anything).Return(nil).Once()
	scheduler.On(
		"ScheduleZonalTask",
		mock.Anything,
		"dataplane.TransferFromBackupToDisk",
		"",
		restoreTestZoneID,
		mock.Anything,
	).Return(
		"child",
		nil,
	).Once()
	scheduler.On(
		"WaitTask",
		mock.Anything,
		execCtx,
		"child",
	).Return(
		nil,
		expected,
	).Once()
	require.Same(t, expected, task.Run(newContext(), execCtx))
	require.Zero(t, task.state.Progress)
	scheduler.AssertExpectations(t)
}

func TestSnapshotTransferCancellation(t *testing.T) {
	for _, savedID := range []string{"", "child"} {
		for _, failure := range []string{
			"none",
			"schedule",
			"save",
			"cancel",
			"wait",
		} {
			if savedID != "" && (failure == "schedule" || failure == "save") {
				continue
			}

			t.Run(savedID+"/"+failure, func(t *testing.T) {
				ctx := newContext()
				task := newSnapshotTransferForTest()
				task.state.SelectedSource =
					protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3
				task.state.TransferFromBackupTaskId = savedID
				scheduler := tasks_mocks.NewSchedulerMock()
				task.scheduler = scheduler
				execCtx := tasks_mocks.NewExecutionContextMock()
				expected := errors.NewRetriableErrorf("interrupted")
				if savedID == "" {
					execCtx.On("GetTaskID").Return("parent").Once()
					var scheduleErr, saveErr error
					if failure == "schedule" {
						scheduleErr = expected
					}

					if failure == "save" {
						saveErr = expected
					}

					scheduler.On(
						"ScheduleZonalTask",
						mock.MatchedBy(func(ctx context.Context) bool {
							return headers.GetIdempotencyKey(ctx) ==
								"parent_transfer_from_backup"
						},
						),
						"dataplane.TransferFromBackupToDisk", "",
						restoreTestZoneID,
						mock.MatchedBy(
							func(request *protos.TransferFromBackupToDiskRequest) bool {
								return request.SrcId == task.request.SrcSnapshotId &&
									request.SrcKind == task.request.SrcKind &&
									request.SrcDiskId == task.request.SrcDiskId &&
									request.ExpectedFolderId == task.request.ExpectedFolderId &&
									proto.Equal(request.DstDisk, task.request.DstDisk) &&
									proto.Equal(request.DstEncryption, task.request.DstEncryption) &&
									request.WriteZeroChunks
							},
						),
					).Return("child", scheduleErr).Once()
					if failure != "schedule" {
						execCtx.On("SaveState", ctx).Return(saveErr).Once()
					}
				}

				if failure != "schedule" && failure != "save" {
					var cancelErr, waitErr error
					if failure == "cancel" {
						cancelErr = expected
					}

					if failure == "wait" {
						waitErr = expected
					}

					scheduler.On("CancelTask", ctx, "child").Return(
						true, cancelErr,
					).Once()
					if failure != "cancel" {
						scheduler.On("WaitTaskEnded", ctx, "child").Return(waitErr).Once()
					}
				}

				err := task.Cancel(ctx, execCtx)
				if failure == "none" {
					require.NoError(t, err)
				} else {
					require.Same(t, expected, err)
				}

				mock.AssertExpectationsForObjects(t, scheduler, execCtx)
			},
			)
		}
	}
}

func TestSnapshotTransferCancellationWithoutBackup(t *testing.T) {
	for _, source := range []protos.TransferFromSnapshotToDiskTaskState_Source{
		protos.TransferFromSnapshotToDiskTaskState_UNDECIDED,
		protos.TransferFromSnapshotToDiskTaskState_SNAPSHOT_STORAGE,
	} {
		task := newSnapshotTransferForTest()
		task.state.SelectedSource = source
		require.NoError(t, task.Cancel(newContext(), nil))
	}

	// Invalid requests cannot have scheduled a child before cancellation.
	task := newSnapshotTransferForTest()
	task.state.SelectedSource =
		protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3
	task.request.DstDisk = nil
	require.NoError(t, task.Cancel(newContext(), nil))
}

func TestSnapshotTransferBackupImageRequest(t *testing.T) {
	task := newSnapshotTransferForTest()
	task.request.SrcKind = protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE
	task.request.SrcDiskId = ""
	task.state.SelectedSource =
		protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3
	scheduler := tasks_mocks.NewSchedulerMock()
	task.scheduler = scheduler
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("parent")
	execCtx.On("SaveState", mock.Anything).Return(nil)
	scheduler.On(
		"ScheduleZonalTask",
		mock.Anything,
		"dataplane.TransferFromBackupToDisk",
		"",
		restoreTestZoneID,
		mock.MatchedBy(
			func(request *protos.TransferFromBackupToDiskRequest) bool {
				return request.SrcKind ==
					protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE &&
					request.SrcDiskId == ""
			},
		),
	).Return("child", nil).Once()
	scheduler.On(
		"WaitTask",
		mock.Anything,
		execCtx,
		"child",
	).Return(
		&empty.Empty{},
		nil,
	).Once()
	require.NoError(t, task.Run(newContext(), execCtx))
	scheduler.AssertExpectations(t)
}

func TestSnapshotTransferMetadataOnlyRegistration(t *testing.T) {
	scheduler := tasks_mocks.NewSchedulerMock()
	registry := tasks.NewRegistry()
	require.NoError(t, Register(newContext(), registry, scheduler))
	task, err := registry.NewTask("dataplane.TransferFromSnapshotToDisk")
	require.NoError(t, err)
	state, err := proto.Marshal(
		&protos.TransferFromSnapshotToDiskTaskState{
			TransferFromBackupTaskId: "child",
		},
	)
	require.NoError(t, err)
	require.NoError(t, task.Load(nil, state))
	scheduler.On(
		"GetTaskMetadata",
		mock.Anything,
		"child",
	).Return(
		&protos.TransferFromBackupToDiskMetadata{
			Progress: 0.25,
		},
		nil,
	).Once()
	message, err := task.GetMetadata(newContext())
	require.NoError(t, err)
	require.EqualValues(
		t,
		0.25,
		message.(*protos.TransferFromSnapshotToDiskMetadata).Progress,
	)
	scheduler.AssertExpectations(t)
}
