package tasks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// ExclusiveAccess describes the resource that a task holds for its lifecycle.
// Its methods read the current request and state of the task, including after
// Load replaces them, and must not call the execution context: Lock and Unlock
// run while it holds its mutex.
type ExclusiveAccess interface {
	// False keeps the original behavior of a task that runs without holding
	// the resource. The answer must come from the saved request or state of
	// the task, not from the current config of the worker.
	IsExclusive() bool

	// The retry policy of the task, see TaskWithRetryPolicy. The release does
	// not need it: the task releases the resource however it ends, after the
	// retry limit too.
	IgnoreRetryLimit() bool

	// Runs in the SaveStateWithPreparation transaction at the start of each
	// Run, so that the acquisition commits together with the check of the task
	// execution generation. Must be idempotent for the same task.
	Lock(ctx context.Context, tx *persistence.Transaction, taskID string) error

	// Runs in the transaction that finishes the task. Must be idempotent and
	// must never release the resource held by another task.
	Unlock(ctx context.Context, tx *persistence.Transaction, taskID string) error
}

////////////////////////////////////////////////////////////////////////////////

// The decorator holds the resource for the task lifecycle.
// Run and Cancel may be repeated, including after a successful release.
// The underlying task owns its state, cleanup, and error classification.
//
// ForceFinishTask bypasses this lifecycle and does not release the resource.
// Manual release requires verifying that the operation and its cleanup have
// stopped and reconciling any effects already applied.
type exclusiveAccessTask struct {
	Task
	access ExclusiveAccess
}

func (t *exclusiveAccessTask) IgnoreRetryLimit() bool {
	return t.access.IgnoreRetryLimit()
}

func (t *exclusiveAccessTask) Run(
	ctx context.Context,
	execCtx ExecutionContext,
) error {

	if !t.access.IsExclusive() {
		return t.Task.Run(ctx, execCtx)
	}

	// Capture identifiers before preparation takes the execution-context mutex.
	taskID := execCtx.GetTaskID()

	// Fence the acquisition with the current task execution generation.
	var lockErr error
	err := execCtx.SaveStateWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			lockErr = t.access.Lock(ctx, tx, taskID)
			return lockErr
		},
	)
	if err != nil {
		// The storage wraps the error of Lock in RetriableError, which takes
		// the message of the NonRetriableError inside and would hide the
		// message of a public error. A non-retriable error is final anyway.
		if lockErr != nil &&
			errors.Is(lockErr, errors.NewEmptyNonRetriableError()) {

			return lockErr
		}

		return err
	}

	exclusiveExecCtx := NewExclusiveAccessExecutionContext(execCtx, t.access)

	err = t.Task.Run(ctx, exclusiveExecCtx)
	if err == nil {
		// A repeated FinishWithPreparation is a no-op if the
		// underlying task already completed it successfully.
		return exclusiveExecCtx.FinishWithPreparation(ctx, nil)
	}

	if !errors.IsNonCancellable(err) {
		return err
	}

	// Record NonCancellableError and release the resource in one transaction.
	finishErr := execCtx.FinishWithNonCancellableErrorAndPreparation(
		ctx,
		err,
		unlockPreparation(execCtx, t.access),
	)
	if finishErr != nil {
		return finishErr
	}

	return err
}

func (t *exclusiveAccessTask) Cancel(
	ctx context.Context,
	execCtx ExecutionContext,
) error {

	if !t.access.IsExclusive() {
		return t.Task.Cancel(ctx, execCtx)
	}

	err := t.Task.Cancel(ctx, execCtx)

	// Follow the runner's policy for when cancellation has ended.
	if errors.CanRetryCancellation(err) {
		return err
	}

	finishErr := execCtx.FinishCancellationWithPreparation(
		ctx,
		unlockPreparation(execCtx, t.access),
	)
	if finishErr != nil {
		return finishErr
	}

	return err
}

////////////////////////////////////////////////////////////////////////////////

type exclusiveAccessExecutionContext struct {
	ExecutionContext
	access ExclusiveAccess
}

// Run the underlying task's preparation (e.g. DiskRelocated for migration)
// and release the resource in the same transaction that finishes the task.
func (c *exclusiveAccessExecutionContext) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	unlock := unlockPreparation(c.ExecutionContext, c.access)
	return c.ExecutionContext.FinishWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			if preparation != nil {
				if err := preparation(ctx, tx); err != nil {
					return err
				}
			}

			return unlock(ctx, tx)
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func unlockPreparation(
	execCtx ExecutionContext,
	access ExclusiveAccess,
) func(context.Context, *persistence.Transaction) error {

	// Capture identifiers before preparation takes the execution-context mutex.
	taskID := execCtx.GetTaskID()
	return func(ctx context.Context, tx *persistence.Transaction) error {
		return access.Unlock(ctx, tx, taskID)
	}
}

////////////////////////////////////////////////////////////////////////////////

func NewExclusiveAccessTask(task Task, access ExclusiveAccess) Task {
	return &exclusiveAccessTask{
		Task:   task,
		access: access,
	}
}

// Returns the execution context that the decorator passes to the task while
// it holds the resource: its FinishWithPreparation also releases it.
func NewExclusiveAccessExecutionContext(
	execCtx ExecutionContext,
	access ExclusiveAccess,
) ExecutionContext {

	return &exclusiveAccessExecutionContext{
		ExecutionContext: execCtx,
		access:           access,
	}
}
