package snapshots

import (
	"context"
	"strings"

	"github.com/golang/protobuf/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	services_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

func (s *service) ExportSnapshot(
	ctx context.Context,
	req *api.ExportSnapshotRequest,
) (string, error) {

	if s.exportConfig == nil {
		return "", errors.NewSilentNonRetriableError(status.Error(
			codes.Unimplemented, "snapshot export is not configured",
		))
	}

	if req.GetSnapshotId() == "" {
		return "", services_common.NewExportInvalidArgumentError(
			"snapshot_id is required",
		)
	}

	if req.GetFolderId() == "" {
		return "", services_common.NewExportInvalidArgumentError(
			"folder_id is required",
		)
	}

	if headers.GetTaskID(ctx) == "" {
		return "", services_common.NewExportInvalidArgumentError(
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
	request := proto.Clone(req).(*api.ExportSnapshotRequest)
	endpoint.Host = strings.ToLower(endpoint.Host)
	endpoint.Path = strings.TrimRight(endpoint.Path, "/")
	request.Dst.Endpoint = endpoint.String()
	request.Dst.Prefix = strings.Trim(request.Dst.Prefix, "/")
	return s.taskScheduler.ScheduleTask(
		ctx,
		"snapshots.ExportSnapshot",
		"",
		request,
	)
}
