package common

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func newContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
}

func heldBy(taskID string) error {
	return &resources.HeldForExportError{
		ResourceID: "resource",
		TaskID:     taskID,
	}
}

// Returns the given results of the deletion step one by one.
func deletionSteps(t *testing.T, results ...error) (func() error, *int) {
	calls := 0
	return func() error {
		require.Less(t, calls, len(results))
		calls++
		return results[calls-1]
	}, &calls
}

////////////////////////////////////////////////////////////////////////////////

func TestFinishDeletionWithoutExport(t *testing.T) {
	ctx := newContext()
	for _, result := range []error{nil, errors.NewRetriableErrorf("ydb")} {
		scheduler := tasks_mocks.NewSchedulerMock()
		deleted, calls := deletionSteps(t, result)

		// The mock fails the test if the deletion cancels anything.
		err := FinishDeletionCancellingExport(ctx, scheduler, deleted)
		require.Equal(t, result, err)
		require.Equal(t, 1, *calls)
		mock.AssertExpectationsForObjects(t, scheduler)
	}
}

func TestFinishDeletionCancelsExport(t *testing.T) {
	ctx := newContext()
	scheduler := tasks_mocks.NewSchedulerMock()
	deleted, calls := deletionSteps(t, heldBy("export"), nil)

	scheduler.On("CancelTask", ctx, "export").Return(true, nil).Once()
	scheduler.On("WaitTaskEnded", ctx, "export").Return(nil).Once()

	require.NoError(t, FinishDeletionCancellingExport(ctx, scheduler, deleted))
	require.Equal(t, 2, *calls)
	mock.AssertExpectationsForObjects(t, scheduler)
}

// The export is still ending: the deletion runs again later.
func TestFinishDeletionWaitsForExportToEnd(t *testing.T) {
	ctx := newContext()
	scheduler := tasks_mocks.NewSchedulerMock()
	deleted, calls := deletionSteps(t, heldBy("export"))

	scheduler.On("CancelTask", ctx, "export").Return(true, nil).Once()
	scheduler.On("WaitTaskEnded", ctx, "export").Return(
		errors.NewInterruptExecutionError(),
	).Once()

	err := FinishDeletionCancellingExport(ctx, scheduler, deleted)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	require.Equal(t, 1, *calls)
	mock.AssertExpectationsForObjects(t, scheduler)
}

// The export task is gone but left its hold, as after ForceFinishTask: the
// deletion keeps waiting instead of failing.
func TestFinishDeletionKeepsWaitingForLeftHold(t *testing.T) {
	ctx := newContext()
	scheduler := tasks_mocks.NewSchedulerMock()
	deleted, calls := deletionSteps(t, heldBy("export"), heldBy("export"))

	scheduler.On("CancelTask", ctx, "export").Return(
		false,
		errors.NewNonRetriableError(errors.NewNotFoundErrorWithTaskID("export")),
	).Once()

	err := FinishDeletionCancellingExport(ctx, scheduler, deleted)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	require.Equal(t, 2, *calls)
	mock.AssertExpectationsForObjects(t, scheduler)
}

func TestFinishDeletionReturnsCancellationError(t *testing.T) {
	ctx := newContext()
	scheduler := tasks_mocks.NewSchedulerMock()
	deleted, calls := deletionSteps(t, heldBy("export"))
	cancelErr := errors.NewRetriableErrorf("ydb")

	scheduler.On("CancelTask", ctx, "export").Return(false, cancelErr).Once()

	err := FinishDeletionCancellingExport(ctx, scheduler, deleted)
	require.Equal(t, cancelErr, err)
	require.Equal(t, 1, *calls)
	mock.AssertExpectationsForObjects(t, scheduler)
}
