package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
)

////////////////////////////////////////////////////////////////////////////////

type DeleterMock struct {
	mock.Mock
}

func (d *DeleterMock) Delete(
	ctx context.Context,
	diskID string,
) error {

	args := d.Called(ctx, diskID)
	return args.Error(0)
}

func (d *DeleterMock) DeleteSync(
	ctx context.Context,
	diskID string,
) error {

	args := d.Called(ctx, diskID)
	return args.Error(0)
}

func (d *DeleterMock) DeleteWithFillGeneration(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
) error {

	args := d.Called(ctx, diskID, fillGeneration)
	return args.Error(0)
}

func (d *DeleterMock) DeleteWithoutCopyFallback(
	ctx context.Context,
	diskID string,
) error {

	return d.Called(ctx, diskID).Error(0)
}

func (d *DeleterMock) DeleteCheckpoint(
	ctx context.Context,
	diskID string,
	checkpointID string,
) error {

	args := d.Called(ctx, diskID, checkpointID)
	return args.Error(0)
}

func (d *DeleterMock) DeletePlacementGroup(
	ctx context.Context,
	groupID string,
) error {

	args := d.Called(ctx, groupID)
	return args.Error(0)
}

func (d *DeleterMock) RemoveDisksFromPlacementGroup(
	ctx context.Context,
	saveState func() error,
	groupID string,
	placementPartitionIndex uint32,
	disksToRemove []string,
) error {

	args := d.Called(ctx, saveState, groupID, placementPartitionIndex, disksToRemove)
	return args.Error(0)
}

func (d *DeleterMock) Unfreeze(
	ctx context.Context,
	saveState func() error,
	diskID string,
) error {

	args := d.Called(ctx, saveState, diskID)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func NewDeleterMock() *DeleterMock {
	return &DeleterMock{}
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that DeleterMock implements Deleter.
func assertDeleterMockIsDeleter(arg *DeleterMock) nbs.Deleter {
	return arg
}
