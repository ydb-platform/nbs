package tasks

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// Records the calls of the task, of its resource and of the task storage in
// one list, in the order they happen.
type exclusiveAccessCalls []string

func (c *exclusiveAccessCalls) add(call string) {
	*c = append(*c, call)
}

// Runs a preparation as the task storage does, with a nil transaction.
// SaveStateWithPreparation wraps the error of the preparation as the YDB client
// does. Like executionContext, it ignores a finish after a successful one.
type preparingExecutionContext struct {
	*executionContextMock
	calls    *exclusiveAccessCalls
	finished bool
}

func (c *preparingExecutionContext) SaveStateWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	c.calls.add("save")
	err := preparation(ctx, nil)
	if err != nil {
		return errors.NewRetriableError(err)
	}

	return nil
}

func (c *preparingExecutionContext) finish(
	ctx context.Context,
	call string,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	if c.finished {
		return nil
	}

	c.calls.add(call)
	err := preparation(ctx, nil)
	if err != nil {
		return err
	}

	c.finished = true
	return nil
}

func (c *preparingExecutionContext) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return c.finish(ctx, "finish", preparation)
}

func (c *preparingExecutionContext) FinishCancellationWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return c.finish(ctx, "finish cancellation", preparation)
}

func (c *preparingExecutionContext) FinishWithNonCancellableErrorAndPreparation(
	ctx context.Context,
	taskError error,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return c.finish(ctx, "finish with error", preparation)
}

type exclusiveAccessFake struct {
	exclusive        bool
	ignoreRetryLimit bool
	lockErr          error
	calls            *exclusiveAccessCalls
}

func (a *exclusiveAccessFake) IsExclusive() bool {
	return a.exclusive
}

func (a *exclusiveAccessFake) IgnoreRetryLimit() bool {
	return a.ignoreRetryLimit
}

func (a *exclusiveAccessFake) Lock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	a.calls.add("lock " + taskID)
	return a.lockErr
}

func (a *exclusiveAccessFake) Unlock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	a.calls.add("unlock " + taskID)
	return nil
}

type exclusiveAccessFixture struct {
	ctx     context.Context
	calls   *exclusiveAccessCalls
	execCtx *preparingExecutionContext
	task    *TaskMock
	access  *exclusiveAccessFake
	wrapped Task
}

func newExclusiveAccessFixture(exclusive bool) *exclusiveAccessFixture {
	calls := &exclusiveAccessCalls{}
	execCtx := &preparingExecutionContext{
		executionContextMock: &executionContextMock{},
		calls:                calls,
	}
	execCtx.On("GetTaskID").Return("task")
	task := NewTaskMock()
	access := &exclusiveAccessFake{exclusive: exclusive, calls: calls}

	return &exclusiveAccessFixture{
		ctx:     newContext(),
		calls:   calls,
		execCtx: execCtx,
		task:    task,
		access:  access,
		wrapped: NewExclusiveAccessTask(task, access),
	}
}

// The inner task runs or cancels and returns err.
func (f *exclusiveAccessFixture) expect(method string, err error) {
	f.task.On(method, f.ctx, mock.Anything).Run(func(mock.Arguments) {
		f.calls.add(method)
	}).Return(err).Once()
}

////////////////////////////////////////////////////////////////////////////////

func TestExclusiveAccessTaskWithoutAccess(t *testing.T) {
	f := newExclusiveAccessFixture(false)
	f.access.ignoreRetryLimit = true

	f.task.On("Run", f.ctx, f.execCtx).Return(nil).Once()
	f.task.On("Cancel", f.ctx, f.execCtx).Return(nil).Once()

	require.NoError(t, f.wrapped.Run(f.ctx, f.execCtx))
	require.NoError(t, f.wrapped.Cancel(f.ctx, f.execCtx))
	require.Empty(t, *f.calls)

	// The retry policy does not depend on the mode.
	policy, ok := f.wrapped.(TaskWithRetryPolicy)
	require.True(t, ok)
	require.True(t, policy.IgnoreRetryLimit())
	f.task.AssertExpectations(t)
}

func TestExclusiveAccessTaskReleasesAfterRun(t *testing.T) {
	f := newExclusiveAccessFixture(true)
	f.expect("Run", nil)

	require.NoError(t, f.wrapped.Run(f.ctx, f.execCtx))
	require.Equal(
		t,
		exclusiveAccessCalls{"save", "lock task", "Run", "finish", "unlock task"},
		*f.calls,
	)

	policy := f.wrapped.(TaskWithRetryPolicy)
	require.False(t, policy.IgnoreRetryLimit())
	f.task.AssertExpectations(t)
}

// The preparation of the inner task and the release commit together.
func TestExclusiveAccessTaskReleasesWithPreparationOfTask(t *testing.T) {
	f := newExclusiveAccessFixture(true)
	f.task.On("Run", f.ctx, mock.Anything).Run(func(args mock.Arguments) {
		execCtx := args.Get(1).(ExecutionContext)
		err := execCtx.FinishWithPreparation(
			f.ctx,
			func(context.Context, *persistence.Transaction) error {
				f.calls.add("preparation")
				return nil
			},
		)
		require.NoError(t, err)
	}).Return(nil).Once()

	require.NoError(t, f.wrapped.Run(f.ctx, f.execCtx))
	require.Equal(
		t,
		exclusiveAccessCalls{
			"save", "lock task", "finish", "preparation", "unlock task",
		},
		*f.calls,
	)
	f.task.AssertExpectations(t)
}

func TestExclusiveAccessTaskDoesNotRunWithoutResource(t *testing.T) {
	f := newExclusiveAccessFixture(true)
	f.access.lockErr = errors.NewInterruptExecutionError()

	// The mock fails the test if the inner task runs.
	err := f.wrapped.Run(f.ctx, f.execCtx)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	require.Equal(t, exclusiveAccessCalls{"save", "lock task"}, *f.calls)
	f.task.AssertExpectations(t)
}

// The task fails with the error of Lock itself, so that its message reaches
// the client.
func TestExclusiveAccessTaskReturnsNonRetriableErrorOfLock(t *testing.T) {
	f := newExclusiveAccessFixture(true)
	f.access.lockErr = errors.NewNonRetriableErrorf("refused")

	// The mock fails the test if the inner task runs.
	err := f.wrapped.Run(f.ctx, f.execCtx)
	require.Equal(t, f.access.lockErr, err)
	require.Equal(t, exclusiveAccessCalls{"save", "lock task"}, *f.calls)
	f.task.AssertExpectations(t)
}

// A retriable error keeps the resource for the next attempt; a non-cancellable
// one ends the task and releases it.
func TestExclusiveAccessTaskReleasesOnlyWhenRunEnds(t *testing.T) {
	f := newExclusiveAccessFixture(true)
	retriable := errors.NewRetriableErrorf("retriable")
	f.expect("Run", retriable)
	require.Equal(t, retriable, f.wrapped.Run(f.ctx, f.execCtx))
	require.Equal(t, exclusiveAccessCalls{"save", "lock task", "Run"}, *f.calls)

	*f.calls = nil
	nonCancellable := errors.NewNonCancellableErrorf("non cancellable")
	f.expect("Run", nonCancellable)
	require.Equal(t, nonCancellable, f.wrapped.Run(f.ctx, f.execCtx))
	require.Equal(
		t,
		exclusiveAccessCalls{
			"save", "lock task", "Run", "finish with error", "unlock task",
		},
		*f.calls,
	)
	f.task.AssertExpectations(t)
}

// The resource is released only once the cancellation of the inner task has
// ended.
func TestExclusiveAccessTaskReleasesAfterCancellation(t *testing.T) {
	f := newExclusiveAccessFixture(true)
	f.expect("Cancel", errors.NewInterruptExecutionError())
	err := f.wrapped.Cancel(f.ctx, f.execCtx)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	require.Equal(t, exclusiveAccessCalls{"Cancel"}, *f.calls)

	*f.calls = nil
	f.expect("Cancel", nil)
	require.NoError(t, f.wrapped.Cancel(f.ctx, f.execCtx))
	require.Equal(
		t,
		exclusiveAccessCalls{"Cancel", "finish cancellation", "unlock task"},
		*f.calls,
	)
	f.task.AssertExpectations(t)
}
