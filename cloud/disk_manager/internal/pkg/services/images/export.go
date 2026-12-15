package images

import (
	"context"
	"strings"

	"github.com/golang/protobuf/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	services_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

func (s *service) ExportImage(
	ctx context.Context,
	req *api.ExportImageRequest,
) (string, error) {

	if s.exportConfig == nil {
		return "", errors.NewSilentNonRetriableError(status.Error(
			codes.Unimplemented, "image export is not configured",
		))
	}

	if req.GetImageId() == "" {
		return "", common.NewInvalidArgumentError("image_id is required")
	}

	if req.GetFolderId() == "" {
		return "", common.NewInvalidArgumentError("folder_id is required")
	}

	if headers.GetTaskID(ctx) == "" {
		return "", common.NewInvalidArgumentError(
			"x-task-id must contain the Compute export task ID",
		)
	}

	endpoint, err := services_common.ParseExportDestination(
		req.GetDst(),
		req.GetDecryptionInfo(),
	)
	if err != nil {
		return "", err
	}

	// Use the same destination for all attempts. Compute prevents concurrent
	// exports to the same bucket and prefix.
	request := proto.Clone(req).(*api.ExportImageRequest)
	endpoint.Host = strings.ToLower(endpoint.Host)
	endpoint.Path = strings.TrimRight(endpoint.Path, "/")
	request.Dst.Endpoint = endpoint.String()
	request.Dst.Prefix = strings.Trim(request.Dst.Prefix, "/")
	return s.taskScheduler.ScheduleTask(
		ctx,
		"images.ExportImage",
		"",
		request,
	)
}
