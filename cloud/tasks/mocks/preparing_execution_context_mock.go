package mocks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// Runs a preparation as the task storage does, with a nil transaction: an
// error of the preparation rolls the transaction back and is returned. Other
// calls go to ExecutionContextMock.
type PreparingExecutionContextMock struct {
	*ExecutionContextMock
}

func (c *PreparingExecutionContextMock) SaveStateWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return preparation(ctx, nil)
}

func (c *PreparingExecutionContextMock) FinishWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return preparation(ctx, nil)
}

func (c *PreparingExecutionContextMock) FinishCancellationWithPreparation(
	ctx context.Context,
	preparation func(context.Context, *persistence.Transaction) error,
) error {

	return preparation(ctx, nil)
}

////////////////////////////////////////////////////////////////////////////////

func NewPreparingExecutionContextMock() *PreparingExecutionContextMock {
	return &PreparingExecutionContextMock{
		ExecutionContextMock: NewExecutionContextMock(),
	}
}
