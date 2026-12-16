package disks

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

func (e *transferFinishTest) expectIncrementalCleanup(key string) *mock.Call {
	return e.scheduler.On(
		"ScheduleTask",
		mock.MatchedBy(func(ctx context.Context) bool {
			return headers.GetIdempotencyKey(ctx) == key
		}),
		"dataplane.DeleteDiskFromIncremental",
		"",
		&dataplane_protos.DeleteDiskFromIncrementalRequest{
			Disk: &types.Disk{ZoneId: "source", DiskId: "disk"},
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func TestTransferFinishesDiskAfterSourceCleanup(t *testing.T) {
	for _, test := range []struct {
		name       string
		targetCell string
		targetBase string
	}{
		{"same-cell-overlay", "source", "image-base"},
		{"cross-cell-overlay", "target", "remote-base"},
		{"cross-cell-standalone", "target", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferFinishTest(t)
			e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
			e.task.state.DstDisk.ZoneId = test.targetCell
			if test.targetBase != "" {
				e.task.state.SourceBaseDiskId = "image-base"
				e.task.state.TargetBaseDiskId = test.targetBase
				e.task.state.SlotGeneration = 3
			}

			// NBS has removed the source tag. DM clears its own task tag.
			link := e.task.volumeLink()
			e.factory.On("GetClient", e.ctx, test.targetCell).Return(e.client, nil)
			e.expectOwnerTagRemoval(t, link, nil).Return(nil)
			e.expectTargetRead(link).Return(nbs.DiskParams{}, nil).Once()
			e.exec.On("SaveState", e.ctx).Return(nil)

			// Verify cleanup uses the logical ID even when the source is disk-copy.
			e.expectIncrementalCleanup("task-id_delete_disk_from_incremental").
				Run(func(mock.Arguments) {
					require.Equal(t, protos.TransferStep_CleanSource, e.task.state.Step)
				}).Return("incremental", nil).Once()
			e.scheduler.On("WaitTask", e.ctx, e.exec, "incremental").
				Return(nil, nil).Once()
			e.expectSuccessCommit(t, nil)
			require.NoError(t, e.task.finish(e.ctx, e.exec))
			require.Equal(t, protos.TransferStep_Done, e.task.state.Step)
			require.False(t, e.task.state.RecoveryRequired)
		})
	}
}

func TestTransferRetriesLostCleanupScheduleReply(t *testing.T) {
	e := newTransferFinishTest(t)
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.Step = protos.TransferStep_CleanSource
	saved, err := e.task.Save()
	require.NoError(t, err)

	// A lost schedule reply must reuse the first incremental key after restart.
	const key = "task-id_delete_disk_from_incremental"
	e.expectIncrementalCleanup(key).Return("", fmt.Errorf("reply lost")).Once()
	err = e.task.finish(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))

	e.restart(t, saved)
	e.expectIncrementalCleanup(key).Return("incremental", nil).Once()
	e.exec.On("SaveState", e.ctx).Return(nil)
	e.scheduler.On("WaitTask", e.ctx, e.exec, "incremental").
		Return(nil, nil).Once()
	e.expectSuccessCommit(t, nil)
	require.NoError(t, e.task.finish(e.ctx, e.exec))
}

func TestTransferReplacesCleanupChild(t *testing.T) {
	const previousID = "previous-child"
	expired := errors.NewNonRetriableError(
		errors.NewNotFoundErrorWithTaskID(previousID),
	)
	for _, test := range []struct {
		name      string
		lookupErr error
	}{
		{name: "failed-incremental"},
		{name: "expired-incremental", lookupErr: expired},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferFinishTest(t)
			e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
			e.task.state.Step = protos.TransferStep_CleanSource
			e.task.state.CleanupTaskId = previousID

			// A replacement is safe after the child has ended or has expired.
			waitErr := test.lookupErr
			message := previousID
			if test.lookupErr == nil {
				message = "cleanup failed"
				waitErr = fmt.Errorf("child failed")
				failure := &operation.Operation{
					Done: true,
					Result: &operation.Operation_Error{
						Error: grpc_status.New(grpc_codes.Internal, message).Proto(),
					},
				}

				e.scheduler.On("GetOperation", e.ctx, previousID).
					Return(failure, nil).Once()
				e.scheduler.On("WaitTaskEnded", e.ctx, previousID).
					Return(nil).Once()
			} else {
				e.scheduler.On("GetOperation", e.ctx, previousID).
					Return(nil, test.lookupErr).Once()
			}

			e.scheduler.On("WaitTask", e.ctx, e.exec, previousID).
				Return(nil, waitErr).Once()
			var saved []byte
			e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
				require.Empty(t, e.task.state.CleanupTaskId)
				require.EqualValues(t, 1, e.task.state.CleanupAttempt)
				var err error
				saved, err = e.task.Save()
				require.NoError(t, err)
			}).Return(nil).Once()
			err := e.task.finish(e.ctx, e.exec)
			require.True(t, errors.CanRetry(err))
			require.True(t, e.task.state.RecoveryRequired)
			require.Contains(t, e.task.state.ErrorMessage, message)
			require.Equal(t, protos.TransferStep_CleanSource, e.task.state.Step)

			// The next worker schedules a fresh child using the saved attempt.
			e.restart(t, saved)
			e.exec.On("SaveState", e.ctx).Return(nil)
			key := "task-id_delete_disk_from_incremental_1"
			e.expectIncrementalCleanup(key).Return("new-incremental", nil).Once()
			e.scheduler.On("WaitTask", e.ctx, e.exec, "new-incremental").
				Return(nil, nil).Once()

			e.expectSuccessCommit(t, nil)
			require.NoError(t, e.task.finish(e.ctx, e.exec))
			require.Equal(t, protos.TransferStep_Done, e.task.state.Step)
			require.False(t, e.task.state.RecoveryRequired)
			require.Empty(t, e.task.state.ErrorMessage)
		})
	}
}

func TestTransferKeepsPendingCleanup(t *testing.T) {
	for _, test := range []struct {
		name      string
		waitErr   error
		lookupErr error
		child     *operation.Operation
		endErr    error
	}{
		{name: "wrong-generation", waitErr: errors.NewWrongGenerationError()},
		{name: "waiting", waitErr: errors.NewInterruptExecutionError()},
		{name: "lookup-failed", lookupErr: fmt.Errorf("lookup unavailable")},
		{
			name:      "another-task-missing",
			lookupErr: errors.NewNotFoundErrorWithTaskID("another-task"),
		},
		{name: "running", child: &operation.Operation{}},
		{name: "successful", child: &operation.Operation{Done: true}},
		{
			name: "cancelling",
			child: &operation.Operation{
				Done: true,
				Result: &operation.Operation_Error{
					Error: grpc_status.New(grpc_codes.Canceled, "cancelling").Proto(),
				},
			},
			endErr: errors.NewInterruptExecutionError(),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferFinishTest(t)
			e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
			e.task.state.Step = protos.TransferStep_CleanSource
			e.task.state.CleanupTaskId = "existing"

			// Interruptions and inconclusive reads preserve the child and its key.
			waitErr := test.waitErr
			if waitErr == nil {
				waitErr = fmt.Errorf("wait failed")
				e.scheduler.On("GetOperation", e.ctx, "existing").
					Return(test.child, test.lookupErr).Once()
				if test.endErr != nil {
					e.scheduler.On("WaitTaskEnded", e.ctx, "existing").
						Return(test.endErr).Once()
				}
			}

			e.scheduler.On("WaitTask", e.ctx, e.exec, "existing").
				Return(nil, waitErr).Once()
			err := e.task.finish(e.ctx, e.exec)
			require.True(t, errors.CanRetry(err))
			if test.waitErr != nil {
				require.ErrorIs(t, err, test.waitErr)
			}

			require.Equal(t, "existing", e.task.state.CleanupTaskId)
			require.Zero(t, e.task.state.CleanupAttempt)
			require.Equal(t, protos.TransferStep_CleanSource, e.task.state.Step)
		})
	}
}

func TestTransferPersistsNewCleanupAttemptBeforeScheduling(t *testing.T) {
	e := newTransferFinishTest(t)
	e.task.state.Step = protos.TransferStep_CleanSource
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.CleanupTaskId = "failed"
	child := &operation.Operation{
		Done: true,
		Result: &operation.Operation_Error{
			Error: grpc_status.New(grpc_codes.Internal, "failed").Proto(),
		},
	}

	e.scheduler.On("WaitTask", e.ctx, e.exec, "failed").
		Return(nil, fmt.Errorf("child failed")).Twice()
	e.scheduler.On("GetOperation", e.ctx, "failed").Return(child, nil).Twice()
	e.scheduler.On("WaitTaskEnded", e.ctx, "failed").Return(nil).Twice()

	// Retry accounting can save the in-memory state after a failed checkpoint.
	e.exec.On("SaveState", e.ctx).Return(fmt.Errorf("checkpoint failed")).Once()
	err := e.task.finish(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.Equal(t, "failed", e.task.state.CleanupTaskId)
	require.Zero(t, e.task.state.CleanupAttempt)
	saved, err := e.task.Save()
	require.NoError(t, err)

	// A new worker must record attempt 1 before scheduling its replacement.
	e.restart(t, saved)
	e.exec.On("SaveState", e.ctx).Return(nil).Once()
	err = e.task.finish(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.Empty(t, e.task.state.CleanupTaskId)
	require.EqualValues(t, 1, e.task.state.CleanupAttempt)
	e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)
}

func TestTransferRetriesMetadataFromCleanupCheckpoint(t *testing.T) {
	e := newTransferWorkerTest(t)
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.Step = protos.TransferStep_CleanSource

	// WaitTask must see the scheduled ID when it persists the dependency.
	e.expectIncrementalCleanup("task-id_delete_disk_from_incremental").
		Return("incremental", nil).Once()
	e.scheduler.On("WaitTask", e.ctx, e.exec, "incremental").
		Run(func(mock.Arguments) {
			require.Equal(t, "incremental", e.task.state.CleanupTaskId)
			require.Equal(t, protos.TransferStep_CleanSource, e.task.state.Step)
		}).Return(nil, nil).Once()

	// Capture the cleanup checkpoint before the metadata commit.
	var checkpoint []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		require.Equal(t, protos.TransferStep_CommitTransfer, e.task.state.Step)
		var err error
		checkpoint, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil).Once()
	e.expectSuccessCommit(t, errors.NewRetriableErrorf("metadata write failed"))
	err := e.task.finish(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.Equal(t, protos.TransferStep_CommitTransfer, e.task.state.Step)
	require.NotEmpty(t, checkpoint)

	// A new worker retries only the metadata commit from that checkpoint.
	e.restart(t, checkpoint)
	e.expectLock(readyTransferDisk(), nil)
	e.expectSuccessCommit(t, nil)
	require.NoError(t, e.task.Run(e.ctx, e.worker))
	e.factory.AssertNumberOfCalls(t, "GetClient", 0)
	require.Equal(t, protos.TransferStep_Done, e.task.state.Step)
}
