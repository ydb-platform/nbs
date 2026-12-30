package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem"
)

////////////////////////////////////////////////////////////////////////////////

type ServiceMock struct {
	mock.Mock
}

func (s *ServiceMock) CreateFilesystem(
	ctx context.Context,
	req *disk_manager.CreateFilesystemRequest,
) (string, error) {

	args := s.Called(ctx, req)
	return args.String(0), args.Error(1)
}

func (s *ServiceMock) DeleteFilesystem(
	ctx context.Context,
	req *disk_manager.DeleteFilesystemRequest,
) (string, error) {

	args := s.Called(ctx, req)
	return args.String(0), args.Error(1)
}

func (s *ServiceMock) ResizeFilesystem(
	ctx context.Context,
	req *disk_manager.ResizeFilesystemRequest,
) (string, error) {

	args := s.Called(ctx, req)
	return args.String(0), args.Error(1)
}

func (s *ServiceMock) DescribeFilesystemModel(
	ctx context.Context,
	req *disk_manager.DescribeFilesystemModelRequest,
) (*disk_manager.FilesystemModel, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*disk_manager.FilesystemModel)
	return res, args.Error(1)
}

func (s *ServiceMock) CreateQuota(
	ctx context.Context,
	req *disk_manager.CreateQuotaRequest,
) (string, error) {

	args := s.Called(ctx, req)
	return args.String(0), args.Error(1)
}

func (s *ServiceMock) UpdateQuota(
	ctx context.Context,
	req *disk_manager.UpdateQuotaRequest,
) (string, error) {

	args := s.Called(ctx, req)
	return args.String(0), args.Error(1)
}

func (s *ServiceMock) DeleteQuota(
	ctx context.Context,
	req *disk_manager.DeleteQuotaRequest,
) (string, error) {

	args := s.Called(ctx, req)
	return args.String(0), args.Error(1)
}

func (s *ServiceMock) GetQuota(
	ctx context.Context,
	req *disk_manager.GetQuotaRequest,
) (*disk_manager.Quota, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*disk_manager.Quota)
	return res, args.Error(1)
}

func (s *ServiceMock) ListQuotas(
	ctx context.Context,
	req *disk_manager.ListQuotasRequest,
) (*disk_manager.ListQuotasResponse, error) {

	args := s.Called(ctx, req)
	res, _ := args.Get(0).(*disk_manager.ListQuotasResponse)
	return res, args.Error(1)
}

////////////////////////////////////////////////////////////////////////////////

func NewServiceMock() *ServiceMock {
	return &ServiceMock{}
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that ServiceMock implements Service.
func assertServiceMockIsService(arg *ServiceMock) filesystem.Service {
	return arg
}
