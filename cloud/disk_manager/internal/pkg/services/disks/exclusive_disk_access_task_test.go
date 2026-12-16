package disks

import (
	"context"
	"sync"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func TestDiskLockWaitsForExclusiveOwnerBeforeNbs(t *testing.T) {
	// Prepare a resize task with locking enabled.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	task := &resizeDiskTask{
		nbsFactory: factory,
		request: &protos.ResizeDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk: &types.Disk{
				ZoneId: "cell",
				DiskId: "leader",
			},
			Size: 8192,
		},
		state: &protos.ResizeDiskTaskState{},
	}

	// Simulate a lock held by another task.
	exec.On("GetTaskID").Return("resize-task")
	expectDiskOperationCheckpoint(
		t,
		ctx,
		exec,
		errors.NewInterruptExecutionError(),
	)
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "resize-task",
		},
	).Return(
		nil,
		errors.NewInterruptExecutionError(),
	).Once()

	// Verify that execution waits before contacting NBS.
	lockingTask := newExclusiveDiskAccessTask(task, storage)
	require.ErrorIs(
		t,
		lockingTask.Run(ctx, exec),
		errors.NewInterruptExecutionError(),
	)
	factory.AssertNotCalled(t, "GetClient", mock.Anything, mock.Anything)
	mock.AssertExpectationsForObjects(t, storage, exec, factory)
}

func TestDiskLockStaysHeldWhileWaiting(
	t *testing.T,
) {

	// Prepare a migration that has already started replication.
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	task := &migrateDiskTask{
		scheduler: scheduler,
		request: &protos.MigrateDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk: &types.Disk{
				ZoneId: "cell",
				DiskId: "leader",
			},
			DstZoneId: "target",
		},
		state: &protos.MigrateDiskTaskState{
			Status:          protos.MigrationStatus_Replicating,
			ReplicateTaskID: "replicate",
		},
	}

	// Allow the migration to acquire the source disk lock.
	exec.On("GetTaskID").Return("migration-task")
	expectDiskOperationCheckpoint(t, ctx, exec, nil)
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "migration-task",
		},
	).Return(
		&resources.DiskMeta{
			CreateTaskID: "create-task",
			LockTaskID:   "migration-task",
		},
		nil,
	).Once()

	// Interrupt execution while the replication task is pending.
	scheduler.On(
		"WaitTask",
		ctx,
		mock.Anything,
		"replicate",
	).Return(nil, errors.NewInterruptExecutionError()).Once()
	lockingTask := newExclusiveDiskAccessTask(task, storage)
	require.ErrorIs(
		t,
		lockingTask.Run(ctx, exec),
		errors.NewInterruptExecutionError(),
	)

	// Waiting for replication must leave the lock held.
	storage.AssertNotCalled(
		t,
		"UnlockDisk",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	)
	mock.AssertExpectationsForObjects(t, storage, exec, scheduler)
}

func TestResizeFinishesAndUnlocksDiskTogether(t *testing.T) {
	// Prepare a resize task for a disk that supports resizing.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	client := nbs_mocks.NewClientMock()
	task := &resizeDiskTask{
		nbsFactory: factory,
		request: &protos.ResizeDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk: &types.Disk{
				ZoneId: "cell",
				DiskId: "leader",
			},
			Size: 8192,
		},
		state: &protos.ResizeDiskTaskState{},
	}

	// Allow lock acquisition and the resize state checkpoint.
	exec.On("GetTaskID").Return("resize-task")
	exec.On("SaveState", ctx).Return(nil)
	expectDiskOperationCheckpoint(t, ctx, exec, nil)
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "resize-task",
		},
	).Return(&resources.DiskMeta{CreateTaskID: "create-task"}, nil).Once()

	// Mock a successful resize in NBS.
	factory.On("GetClient", ctx, "cell").Return(client, nil).Once()
	client.On(
		"Describe",
		ctx,
		"leader",
	).Return(nbs.DiskParams{Kind: types.DiskKind_DISK_KIND_SSD}, nil).Once()
	client.On(
		"Resize",
		ctx,
		mock.Anything,
		"leader",
		uint64(8192),
	).Run(func(args mock.Arguments) {
		require.NoError(t, args.Get(1).(func() error)())
	}).Return(nil).Once()

	// Expect the finish callback to release the disk lock.
	storage.On(
		"UnlockDisk",
		ctx,
		mock.Anything,
		"leader",
		"resize-task",
	).Return(nil).Once()
	exec.On(
		"FinishWithPreparation",
		ctx,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		require.NoError(
			t,
			args.Get(1).(func(
				context.Context,
				*persistence.Transaction,
			) error)(ctx, nil),
		)
	}).Return(nil).Once()

	// Run the resize and verify both completion expectations.
	require.NoError(
		t,
		newExclusiveDiskAccessTask(
			task,
			storage,
		).Run(ctx, exec),
	)
	mock.AssertExpectationsForObjects(t, storage, exec, factory, client)
}

func TestDiskLockRetriesNonCancellableCompletion(t *testing.T) {
	// Prepare a resize task whose completion will be retried.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	client := nbs_mocks.NewClientMock()
	request := &protos.ResizeDiskRequest{
		PreventConcurrentDiskModifications: true,
		Disk: &types.Disk{
			ZoneId: "cell",
			DiskId: "leader",
		},
		Size: 8192,
	}

	task := &resizeDiskTask{
		nbsFactory: factory,
		request:    request,
		state:      &protos.ResizeDiskTaskState{},
	}

	// Both runs acquire the lock and encounter a local disk.
	exec.On("GetTaskID").Return("resize-task")
	expectDiskOperationCheckpoint(t, ctx, exec, nil)
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "resize-task",
		},
	).Return(&resources.DiskMeta{CreateTaskID: "create-task"}, nil).Twice()
	factory.On("GetClient", ctx, "cell").Return(client, nil).Twice()
	client.On("Describe", ctx, "leader").Return(
		nbs.DiskParams{Kind: types.DiskKind_DISK_KIND_SSD_LOCAL},
		nil,
	).Twice()
	storage.On(
		"UnlockDisk",
		ctx,
		mock.Anything,
		"leader",
		"resize-task",
	).Return(nil).Twice()

	// Capture the resize error passed to atomic completion.
	failure := errors.NewRetriableErrorf("cancellation commit failed")
	var taskError error
	expectCompletion := func(result error) {
		exec.On(
			"FinishWithNonCancellableErrorAndPreparation",
			ctx,
			mock.MatchedBy(errors.IsNonCancellable),
			mock.Anything,
		).Run(func(args mock.Arguments) {
			taskError = args.Error(1)
			require.ErrorContains(
				t,
				taskError,
				"local disk resize is forbidden",
			)
			prepare := args.Get(2).(func(
				context.Context, *persistence.Transaction,
			) error)
			require.NoError(t, prepare(ctx, nil))
		}).Return(result).Once()
	}

	// A failed commit returns a retriable error to the runner.
	persisted, err := task.Save()
	require.NoError(t, err)
	expectCompletion(failure)
	lockingTask := newExclusiveDiskAccessTask(task, storage)
	err = lockingTask.Run(ctx, exec)
	require.Same(t, failure, err)

	// Reload the task from its saved request and state.
	requestBytes, err := proto.Marshal(request)
	require.NoError(t, err)
	restored := &resizeDiskTask{nbsFactory: factory}
	lockingTask = newExclusiveDiskAccessTask(restored, storage)
	require.NoError(t, lockingTask.Load(requestBytes, persisted))

	// A successful retry returns the original non-cancellable error.
	expectDiskOperationCheckpoint(t, ctx, exec, nil)
	expectCompletion(nil)
	err = lockingTask.Run(ctx, exec)
	require.Same(t, taskError, err)

	mock.AssertExpectationsForObjects(t, storage, exec, factory, client)
}

func expectDiskOperationCheckpoint(
	t *testing.T,
	ctx context.Context,
	exec *tasks_mocks.ExecutionContextMock,
	result error,
) {

	t.Helper()
	exec.On(
		"SaveStateWithPreparation",
		ctx,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		err := args.Get(1).(func(
			context.Context,
			*persistence.Transaction,
		) error)(ctx, nil)
		if errors.Is(result, errors.NewEmptyNonRetriableError()) ||
			errors.IsNonCancellable(result) ||
			errors.Is(result, errors.NewInterruptExecutionError()) {

			require.Error(t, err)
			require.Equal(
				t,
				errors.ErrorForTracing(result),
				errors.ErrorForTracing(err),
			)
		} else {
			require.NoError(t, err)
		}
	}).Return(result).Once()
}

func expectDiskOperationCancellation(
	t *testing.T,
	ctx context.Context,
	exec *tasks_mocks.ExecutionContextMock,
	result error,
) {

	t.Helper()
	exec.On(
		"FinishCancellationWithPreparation",
		ctx,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		prepare := args.Get(1).(func(
			context.Context, *persistence.Transaction,
		) error)
		require.NoError(t, prepare(ctx, nil))
	}).Return(result).Once()
}

func TestDiskLockPreservesCancelErrors(t *testing.T) {
	// Cover retryable cleanup errors and terminal completion paths.
	for _, test := range []struct {
		name      string
		err       error
		release   bool
		finishErr error
	}{
		{
			name:    "non-retriable",
			err:     errors.NewNonRetriableErrorf("destination unavailable"),
			release: true,
		},
		{
			name:    "non-cancellable",
			err:     errors.NewNonCancellableErrorf("cleanup rejected"),
			release: true,
		},
		{
			name: "retry",
			err:  errors.NewRetriableErrorf("destination unavailable"),
		},
		{
			name: "ordinary error",
			err:  errors.New("destination unavailable"),
		},
		{
			name:    "completion error",
			err:     errors.NewNonCancellableErrorf("cleanup rejected"),
			release: true,
			finishErr: errors.NewRetriableErrorf(
				"cancellation commit failed",
			),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Prepare a migration whose destination needs cleanup.
			ctx := logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.DebugLevel),
			)
			storage := storage_mocks.NewStorageMock()
			exec := tasks_mocks.NewExecutionContextMock()
			factory := nbs_mocks.NewFactoryMock()
			deleter := nbs_mocks.NewDeleterMock()
			task := &migrateDiskTask{
				nbsFactory: factory,
				request: &protos.MigrateDiskRequest{
					PreventConcurrentDiskModifications: true,
					Disk: &types.Disk{
						ZoneId: "cell",
						DiskId: "leader",
					},
					DstZoneId: "target",
				},
				state: &protos.MigrateDiskTaskState{
					FillGeneration: 7,
				},
			}

			// Fail the destination lookup during cleanup.
			exec.On("GetTaskID").Return("migration-task")
			exec.On(
				"HasEvent",
				ctx,
				int64(protos.MigrateDiskTaskEvents_FINISH_MIGRATION),
			).Return(false).Once()
			factory.On("GetDeleter", ctx, "target").Return(
				deleter,
				test.err,
			).Once()

			// Finish atomically after a terminal cleanup result.
			if test.release {
				storage.On(
					"UnlockDisk",
					ctx,
					mock.Anything,
					"leader",
					"migration-task",
				).Return(nil).Once()
				expectDiskOperationCancellation(
					t,
					ctx,
					exec,
					test.finishErr,
				)
			}

			// Prefer the completion error over the cleanup error.
			lockingTask := newExclusiveDiskAccessTask(
				task,
				storage,
			)
			expected := test.err
			if test.finishErr != nil {
				expected = test.finishErr
			}

			// Cancel and verify the result returned to the runner.
			err := lockingTask.Cancel(ctx, exec)
			require.Equal(t, expected, err)

			// Retriable cleanup errors must leave the disk locked.
			if !test.release {
				storage.AssertNotCalled(
					t,
					"UnlockDisk",
					mock.Anything,
					mock.Anything,
					mock.Anything,
					mock.Anything,
				)
			}

			mock.AssertExpectationsForObjects(t, storage, exec, factory, deleter)
		})
	}
}

func TestDiskLockStopsObsoleteExecutionBeforeNbs(t *testing.T) {
	// Prepare a resize task with locking enabled.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	task := &resizeDiskTask{
		nbsFactory: factory,
		request: &protos.ResizeDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk: &types.Disk{
				ZoneId: "cell",
				DiskId: "leader",
			},
			Size: 8192,
		},
		state: &protos.ResizeDiskTaskState{},
	}

	// The lock update prepares before the generation check rejects it.
	exec.On("GetTaskID").Return("resize-task")
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "resize-task",
		},
	).Return(&resources.DiskMeta{CreateTaskID: "create-task"}, nil).Once()
	expectDiskOperationCheckpoint(
		t,
		ctx,
		exec,
		errors.NewWrongGenerationError(),
	)

	// Run the stale execution and verify it never contacts NBS.
	require.ErrorIs(
		t,
		newExclusiveDiskAccessTask(
			task,
			storage,
		).Run(ctx, exec),
		errors.NewWrongGenerationError(),
	)

	factory.AssertNotCalled(t, "GetClient", mock.Anything, mock.Anything)
	mock.AssertExpectationsForObjects(t, storage, exec, factory)
}

func TestDiskLockCancelsUnstartedMigration(t *testing.T) {
	// Load a persisted migration request without migration state.
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	deleter := nbs_mocks.NewDeleterMock()
	request, err := proto.Marshal(&protos.MigrateDiskRequest{
		PreventConcurrentDiskModifications: true,
		Disk: &types.Disk{
			ZoneId: "cell",
			DiskId: "leader",
		},
		DstZoneId: "target",
	})
	require.NoError(t, err)
	task := &migrateDiskTask{nbsFactory: factory}
	lockingTask := newExclusiveDiskAccessTask(task, storage)
	require.NoError(t, lockingTask.Load(request, nil))

	// Simulate cancellation before the finish signal.
	exec.On("GetTaskID").Return("migration-task")
	exec.On(
		"HasEvent",
		ctx,
		int64(protos.MigrateDiskTaskEvents_FINISH_MIGRATION),
	).Return(false).Once()
	factory.On("GetDeleter", ctx, "target").Return(deleter, nil).Once()

	// Expect cancellation to finish with disk lock release.
	storage.On(
		"UnlockDisk",
		ctx,
		mock.Anything,
		"leader",
		"migration-task",
	).Return(nil).Once()
	expectDiskOperationCancellation(t, ctx, exec, nil)

	// Cancel and verify that no destination volume is deleted.
	require.NoError(t, lockingTask.Cancel(ctx, exec))
	deleter.AssertNotCalled(
		t,
		"DeleteWithFillGeneration",
		mock.Anything,
		mock.Anything,
		mock.Anything,
	)
	mock.AssertExpectationsForObjects(t, storage, exec, factory, deleter)
}

// The framework holds its execution-context mutex while running preparation.
// Fail immediately on reentry instead of hanging until the test suite
// times out.
type preparationLockedExecutionContext struct {
	tasks.ExecutionContext
	t     *testing.T
	mutex sync.Mutex
}

func (c *preparationLockedExecutionContext) GetTaskID() string {
	require.True(
		c.t,
		c.mutex.TryLock(),
		"GetTaskID reentered the execution context during preparation",
	)
	defer c.mutex.Unlock()
	return c.ExecutionContext.GetTaskID()
}

func (c *preparationLockedExecutionContext) FinishCancellationWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.ExecutionContext.FinishCancellationWithPreparation(
		ctx,
		preparation,
	)
}

func (c *preparationLockedExecutionContext) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.ExecutionContext.FinishWithPreparation(ctx, preparation)
}

func TestDiskLockReleasesWithoutReenteringExecutionContext(
	t *testing.T,
) {

	// Exercise the success and cancellation completion paths.
	for _, method := range []string{
		"FinishCancellationWithPreparation",
		"FinishWithPreparation",
	} {
		t.Run(method, func(t *testing.T) {
			// Expect completion to release the disk lock.
			ctx := context.Background()
			storage := storage_mocks.NewStorageMock()
			exec := tasks_mocks.NewExecutionContextMock()
			exec.On("GetTaskID").Return("resize-task").Once()
			exec.On(method, ctx, mock.Anything).Run(func(args mock.Arguments) {
				require.NoError(
					t,
					args.Get(1).(func(
						context.Context,
						*persistence.Transaction,
					) error)(ctx, nil),
				)
			}).Return(nil).Once()
			storage.On(
				"UnlockDisk",
				ctx,
				mock.Anything,
				"leader",
				"resize-task",
			).Return(nil).Once()

			// Create the task and model the context mutex.
			task := &resizeDiskTask{
				request: &protos.ResizeDiskRequest{
					PreventConcurrentDiskModifications: true,
					Disk: &types.Disk{
						ZoneId: "cell",
						DiskId: "leader",
					},
				},
				state: &protos.ResizeDiskTaskState{},
			}

			lockingTask := newExclusiveDiskAccessTask(
				task,
				storage,
			).(*exclusiveDiskAccessTask)
			locked := &preparationLockedExecutionContext{
				ExecutionContext: exec,
				t:                t,
			}

			// Complete without reentering the locked context.
			if method == "FinishWithPreparation" {
				lockCtx := &diskOperationExecutionContext{
					ExecutionContext: locked,
					task:             lockingTask,
				}

				require.NoError(
					t,
					lockCtx.FinishWithPreparation(ctx, nil),
				)
			} else {
				require.NoError(
					t,
					lockingTask.Cancel(ctx, locked),
				)
			}

			mock.AssertExpectationsForObjects(t, storage, exec)
		})
	}
}

func TestDiskLockPreservesAcquisitionError(t *testing.T) {
	// Prepare a resize task with locking enabled.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	task := &resizeDiskTask{
		nbsFactory: factory,
		request: &protos.ResizeDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk:                               &types.Disk{DiskId: "leader"},
		},
		state: &protos.ResizeDiskTaskState{},
	}

	// Fail lock acquisition because the disk is missing.
	failure := errors.NewNonRetriableErrorf("unable to find disk %q", "leader")
	exec.On("GetTaskID").Return("resize-task")
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "resize-task",
		},
	).Return(nil, failure).Once()
	expectDiskOperationCheckpoint(t, ctx, exec, failure)

	// Preserve the acquisition error and skip all NBS calls.
	lockingTask := newExclusiveDiskAccessTask(task, storage)
	require.Equal(t, failure, lockingTask.Run(ctx, exec))
	factory.AssertNotCalled(t, "GetClient", mock.Anything, mock.Anything)
	mock.AssertExpectationsForObjects(t, storage, exec, factory)
}

func TestDiskLockRetriesFailedFinishPreparation(t *testing.T) {
	// Prepare the locking context used to finish a resize.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	task := &resizeDiskTask{
		request: &protos.ResizeDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk:                               &types.Disk{DiskId: "leader"},
		},
		state: &protos.ResizeDiskTaskState{},
	}

	lockingTask := newExclusiveDiskAccessTask(
		task,
		storage,
	).(*exclusiveDiskAccessTask)
	lockCtx := &diskOperationExecutionContext{
		ExecutionContext: exec,
		task:             lockingTask,
	}

	// Make the task-specific preparation fail.
	failure := errors.NewRetriableErrorf("preparation failed")
	exec.On("GetTaskID").Return("resize-task").Twice()
	exec.On("FinishWithPreparation", ctx, mock.Anything).Run(
		func(args mock.Arguments) {
			prepare := args.Get(1).(func(
				context.Context, *persistence.Transaction,
			) error)
			require.ErrorIs(t, prepare(ctx, nil), failure)
		},
	).Return(failure).Once()
	err := lockCtx.FinishWithPreparation(
		ctx,
		func(context.Context, *persistence.Transaction) error {
			return failure
		},
	)
	require.Same(t, failure, err)

	// A failed preparation must leave the disk locked.
	storage.AssertNotCalled(
		t,
		"UnlockDisk",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	)

	// Retry and require successful preparation before unlocking.
	prepared := false
	exec.On("FinishWithPreparation", ctx, mock.Anything).Run(
		func(args mock.Arguments) {
			prepare := args.Get(1).(func(
				context.Context, *persistence.Transaction,
			) error)
			require.NoError(t, prepare(ctx, nil))
		},
	).Return(nil).Once()
	storage.On(
		"UnlockDisk",
		ctx,
		mock.Anything,
		"leader",
		"resize-task",
	).Run(func(mock.Arguments) {
		require.True(t, prepared)
	}).Return(nil).Once()
	err = lockCtx.FinishWithPreparation(
		ctx,
		func(context.Context, *persistence.Transaction) error {
			prepared = true
			return nil
		},
	)
	require.NoError(t, err)

	mock.AssertExpectationsForObjects(t, storage, exec)
}

func TestDiskLockPreservesMigrationAcquisitionError(
	t *testing.T,
) {

	// Prepare a migration resuming in the finishing phase.
	ctx := context.Background()
	storage := storage_mocks.NewStorageMock()
	exec := tasks_mocks.NewExecutionContextMock()
	factory := nbs_mocks.NewFactoryMock()
	task := &migrateDiskTask{
		nbsFactory: factory,
		request: &protos.MigrateDiskRequest{
			PreventConcurrentDiskModifications: true,
			Disk: &types.Disk{
				ZoneId: "cell",
				DiskId: "leader",
			},
			DstZoneId: "target",
		},
		state: &protos.MigrateDiskTaskState{
			Status: protos.MigrationStatus_Finishing,
		},
	}

	// Fail the transaction after the lock update is prepared.
	failure := errors.NewRetriableErrorf("reservation commit timed out")
	exec.On("GetTaskID").Return("migration-task")
	storage.On(
		"LockDisk",
		ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "migration-task",
		},
	).Return(
		&resources.DiskMeta{
			LockTaskID: "migration-task",
		},
		nil,
	).Once()
	expectDiskOperationCheckpoint(t, ctx, exec, failure)

	// Return the lock transaction error to the runner unchanged.
	lockingTask := newExclusiveDiskAccessTask(task, storage)
	err := lockingTask.Run(ctx, exec)
	require.Same(t, failure, err)

	// Skip migration finalization and keep the lock.
	factory.AssertNotCalled(t, "GetClient", mock.Anything, mock.Anything)
	storage.AssertNotCalled(
		t,
		"UnlockDisk",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	)
	mock.AssertExpectationsForObjects(t, storage, exec, factory)
}
