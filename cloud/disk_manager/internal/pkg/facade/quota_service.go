package facade

import (
	"context"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

type quotaService struct {
	taskScheduler tasks.Scheduler
	service       filesystem.Service
}

func (s *quotaService) Create(
	ctx context.Context,
	req *disk_manager.CreateQuotaRequest,
) (*disk_manager.Operation, error) {

	taskID, err := s.service.CreateQuota(ctx, req)
	if err != nil {
		return nil, err
	}

	return getOperation(ctx, s.taskScheduler, taskID)
}

func (s *quotaService) Delete(
	ctx context.Context,
	req *disk_manager.DeleteQuotaRequest,
) (*disk_manager.Operation, error) {

	taskID, err := s.service.DeleteQuota(ctx, req)
	if err != nil {
		return nil, err
	}

	return getOperation(ctx, s.taskScheduler, taskID)
}

func (s *quotaService) Update(
	ctx context.Context,
	req *disk_manager.UpdateQuotaRequest,
) (*disk_manager.Operation, error) {

	return nil, status.Error(
		codes.Unimplemented,
		"QuotaService.Update is not implemented yet",
	)
}

func (s *quotaService) Attach(
	ctx context.Context,
	req *disk_manager.AttachQuotaRequest,
) (*disk_manager.Operation, error) {

	taskID, err := s.service.AttachQuota(ctx, req)
	if err != nil {
		return nil, err
	}

	return getOperation(ctx, s.taskScheduler, taskID)
}

func (s *quotaService) Get(
	ctx context.Context,
	req *disk_manager.GetQuotaRequest,
) (*disk_manager.Quota, error) {

	return nil, status.Error(
		codes.Unimplemented,
		"QuotaService.Get is not implemented yet",
	)
}

func (s *quotaService) List(
	ctx context.Context,
	req *disk_manager.ListQuotasRequest,
) (*disk_manager.ListQuotasResponse, error) {

	return nil, status.Error(
		codes.Unimplemented,
		"QuotaService.List is not implemented yet",
	)
}

////////////////////////////////////////////////////////////////////////////////

func RegisterQuotaService(
	server *grpc.Server,
	taskScheduler tasks.Scheduler,
	service filesystem.Service,
) {

	disk_manager.RegisterQuotaServiceServer(server, &quotaService{
		taskScheduler: taskScheduler,
		service:       service,
	})
}
