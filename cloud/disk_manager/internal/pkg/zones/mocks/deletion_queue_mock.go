package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
)

////////////////////////////////////////////////////////////////////////////////

type DeletionQueueMock struct {
	mock.Mock
}

func (q *DeletionQueueMock) Put(
	ctx context.Context,
	entry zones.DeletionEntry,
) error {

	args := q.Called(ctx, entry)
	return args.Error(0)
}

func (q *DeletionQueueMock) List(
	ctx context.Context,
	excludedZones []string,
	limit uint64,
) ([]zones.DeletionEntry, error) {

	args := q.Called(ctx, excludedZones, limit)
	res, _ := args.Get(0).([]zones.DeletionEntry)
	return res, args.Error(1)
}

func (q *DeletionQueueMock) Remove(
	ctx context.Context,
	entry zones.DeletionEntry,
) error {

	args := q.Called(ctx, entry)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func NewDeletionQueueMock() *DeletionQueueMock {
	return &DeletionQueueMock{}
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that DeletionQueueMock implements DeletionQueue.
func assertDeletionQueueMockIsDeletionQueue(
	arg *DeletionQueueMock,
) zones.DeletionQueue {

	return arg
}
