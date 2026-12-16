package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
)

////////////////////////////////////////////////////////////////////////////////

type DeleterMock struct {
	mock.Mock
}

func (d *DeleterMock) Close() error {
	args := d.Called()
	return args.Error(0)
}

func (d *DeleterMock) Delete(
	ctx context.Context,
	filesystemID string,
	force bool,
) error {

	args := d.Called(ctx, filesystemID, force)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func NewDeleterMock() *DeleterMock {
	return &DeleterMock{}
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that DeleterMock implements Deleter.
func assertDeleterMockIsDeleter(arg *DeleterMock) nfs.Deleter {
	return arg
}
