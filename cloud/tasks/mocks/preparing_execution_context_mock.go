package mocks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// Runs a preparation as the task storage does, with a nil transaction: an
// error of the preparation rolls the transaction back and is returned wrapped
// as the YDB client wraps it. Other calls go to ExecutionContextMock.
type PreparingExecutionContextMock struct {
	*ExecutionContextMock
}

func (c *PreparingExecutionContextMock) SaveStateWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return runPreparation(ctx, preparation)
}

func (c *PreparingExecutionContextMock) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return runPreparation(ctx, preparation)
}

func (c *PreparingExecutionContextMock) FinishCancellationWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return runPreparation(ctx, preparation)
}

func runPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	err := preparation(ctx, nil)
	if err != nil {
		return errors.NewRetriableError(err)
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func NewPreparingExecutionContextMock() *PreparingExecutionContextMock {
	return &PreparingExecutionContextMock{
		ExecutionContextMock: NewExecutionContextMock(),
	}
}
