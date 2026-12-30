package filesystem

import (
	"context"
	"fmt"
	"math"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

func getBlocksCountForSize(size uint64, blockSize uint32) (uint64, error) {
	if blockSize == 0 {
		return 0, common.NewInvalidArgumentError(
			"invalid block size %v",
			blockSize,
		)
	}

	if size%uint64(blockSize) != 0 {
		return 0, common.NewInvalidArgumentError(
			"invalid size %v for block size %v",
			size,
			blockSize,
		)
	}

	return size / uint64(blockSize), nil
}

func fsKindToString(kind types.FilesystemKind) string {
	switch kind {
	case types.FilesystemKind_FILESYSTEM_KIND_SSD:
		return "ssd"
	case types.FilesystemKind_FILESYSTEM_KIND_HDD:
		return "hdd"
	}
	return "unknown"
}

func prepareFilesystemKind(kind disk_manager.FilesystemKind) (types.FilesystemKind, error) {
	switch kind {
	case disk_manager.FilesystemKind_FILESYSTEM_KIND_UNSPECIFIED:
		fallthrough
	case disk_manager.FilesystemKind_FILESYSTEM_KIND_HDD:
		return types.FilesystemKind_FILESYSTEM_KIND_HDD, nil
	case disk_manager.FilesystemKind_FILESYSTEM_KIND_SSD:
		return types.FilesystemKind_FILESYSTEM_KIND_SSD, nil
	default:
		return 0, common.NewInvalidArgumentError(
			"unknown filesystem storage kind %v",
			kind,
		)
	}
}

func prepareFastshardKind(
	kind disk_manager.FilesystemFastshardKind,
) (types.FilesystemFastshardKind, error) {

	switch kind {
	case disk_manager.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONE:
		return types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONE, nil
	case disk_manager.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONREPL:
		return types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONREPL, nil
	case disk_manager.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_QUORUM_MIRROR:
		return types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_QUORUM_MIRROR, nil
	default:
		return 0, common.NewInvalidArgumentError(
			"unknown filesystem fastshard kind %v",
			kind,
		)
	}
}

////////////////////////////////////////////////////////////////////////////////

type service struct {
	scheduler       tasks.Scheduler
	config          *config.FilesystemConfig
	factory         nfs.Factory
	resourceStorage resources.Storage
	cellSelector    cells.CellSelector
}

func (s *service) validateFilesystemZone(zoneID string) error {
	if s.factory.HasZone(zoneID) {
		return nil
	}

	message := fmt.Sprintf(
		"filesystem operations are not supported in zone %q",
		zoneID,
	)
	details := &disk_manager.ErrorDetails{
		Code:     codes.InvalidArgument,
		Message:  message,
		Internal: false,
	}
	status, err := grpc_status.New(
		grpc_codes.InvalidArgument,
		message,
	).WithDetails(details)
	if err != nil {
		return err
	}

	return task_errors.NewDetailedError(
		status.Err(),
		&task_errors.ErrorDetails{
			Code:     codes.InvalidArgument,
			Message:  message,
			Internal: false,
		},
	)
}

func (s *service) getZoneIDForExistingFilesystem(
	ctx context.Context,
	filesystemID *disk_manager.FilesystemId,
) (string, error) {

	filesystemMeta, err := s.resourceStorage.GetFilesystemMeta(
		ctx,
		filesystemID.FilesystemId,
	)
	if err != nil {
		return "", err
	}

	if filesystemMeta == nil {
		return "", common.NewInvalidArgumentError(
			"no such filesystem: %v",
			filesystemID,
		)
	}

	if filesystemMeta.ZoneID != filesystemID.ZoneId &&
		(s.cellSelector == nil ||
			!s.cellSelector.ZoneContainsCell(
				filesystemID.ZoneId,
				filesystemMeta.ZoneID,
			)) {

		return "", common.NewInvalidArgumentError(
			"provided zone ID %v does not match with an actual zone ID %v",
			filesystemID.ZoneId,
			filesystemMeta.ZoneID,
		)
	}

	return filesystemMeta.ZoneID, nil
}

func (s *service) CreateFilesystem(
	ctx context.Context,
	req *disk_manager.CreateFilesystemRequest,
) (string, error) {

	if len(req.FilesystemId.ZoneId) == 0 ||
		len(req.FilesystemId.FilesystemId) == 0 {
		return "", common.NewInvalidArgumentError(
			"some of parameters are empty: %v",
			req.FilesystemId,
		)
	}

	if err := s.validateFilesystemZone(req.FilesystemId.ZoneId); err != nil {
		return "", err
	}

	if req.Size < 0 {
		return "", common.NewInvalidArgumentError(
			"invalid size: %v",
			req.Size,
		)
	}

	if req.BlockSize < 0 || req.BlockSize > math.MaxUint32 {
		return "", common.NewInvalidArgumentError(
			"invalid block size: %v",
			req.BlockSize,
		)
	}

	blockSize := uint32(req.BlockSize)
	if blockSize == 0 {
		blockSize = s.config.GetDefaultBlockSize()
	}

	blocksCount, err := getBlocksCountForSize(uint64(req.Size), blockSize)
	if err != nil {
		return "", err
	}

	kind, err := prepareFilesystemKind(req.Kind)
	if err != nil {
		return "", err
	}

	fastshardKind, err := prepareFastshardKind(
		req.FastshardKind,
	)
	if err != nil {
		return "", err
	}

	withFastShards := fastshardKind !=
		types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONE

	if withFastShards && req.IsExternal {
		return "", common.NewInvalidArgumentError(
			"fast shards are not supported for external filesystems, req=%v",
			req,
		)
	}

	params := &protos.CreateFilesystemRequest{
		Filesystem: &protos.FilesystemId{
			ZoneId:       req.FilesystemId.ZoneId,
			FilesystemId: req.FilesystemId.FilesystemId,
		},
		CloudId:       req.CloudId,
		FolderId:      req.FolderId,
		BlockSize:     blockSize,
		BlocksCount:   blocksCount,
		Kind:          kind,
		IsExternal:    req.IsExternal,
		FastshardKind: fastshardKind,
	}

	if src, ok := req.Src.(*disk_manager.CreateFilesystemRequest_SrcSnapshotId); ok {
		if len(src.SrcSnapshotId) == 0 {
			return "", common.NewInvalidArgumentError(
				"src snapshot id is empty, req=%v",
				req,
			)
		}

		if params.IsExternal {
			return "", common.NewInvalidArgumentError(
				"external filesystem creation from snapshot is not supported, req=%v",
				req,
			)
		}

		if withFastShards {
			return "", common.NewInvalidArgumentError(
				"creation of filesystem with fast shards from snapshot is not supported, req=%v",
				req,
			)
		}

		return s.scheduler.ScheduleTask(
			ctx,
			"filesystem.CreateFilesystemFromSnapshot",
			"",
			&protos.CreateFilesystemFromSnapshotRequest{
				SrcSnapshotId: src.SrcSnapshotId,
				Params:        params,
			},
		)
	}

	return s.scheduler.ScheduleTask(
		ctx,
		"filesystem.CreateFilesystem",
		"",
		params,
	)
}

func (s *service) DeleteFilesystem(
	ctx context.Context,
	req *disk_manager.DeleteFilesystemRequest,
) (string, error) {

	if len(req.FilesystemId.FilesystemId) == 0 {
		return "", common.NewInvalidArgumentError(
			"filesystem id is empty, req=%v",
			req,
		)
	}

	zoneID := req.FilesystemId.ZoneId
	if len(zoneID) != 0 {
		if err := s.validateFilesystemZone(zoneID); err != nil {
			return "", err
		}
	}

	return s.scheduler.ScheduleNonCancellableTask(
		ctx,
		"filesystem.DeleteFilesystem",
		"", // description
		"", // zoneID
		&protos.DeleteFilesystemRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       req.FilesystemId.ZoneId,
				FilesystemId: req.FilesystemId.FilesystemId,
			},
		},
	)
}

func (s *service) ResizeFilesystem(
	ctx context.Context,
	req *disk_manager.ResizeFilesystemRequest,
) (string, error) {

	if len(req.FilesystemId.ZoneId) == 0 ||
		len(req.FilesystemId.FilesystemId) == 0 ||
		req.Size == 0 {

		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	zoneID, err := s.getZoneIDForExistingFilesystem(ctx, req.FilesystemId)
	if err != nil {
		return "", err
	}

	return s.scheduler.ScheduleTask(
		ctx,
		"filesystem.ResizeFilesystem",
		"",
		&protos.ResizeFilesystemRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       zoneID,
				FilesystemId: req.FilesystemId.FilesystemId,
			},
			Size: uint64(req.Size),
		},
	)
}

func (s *service) DescribeFilesystemModel(
	ctx context.Context,
	req *disk_manager.DescribeFilesystemModelRequest,
) (*disk_manager.FilesystemModel, error) {

	var client nfs.Client
	var err error

	if len(req.ZoneId) == 0 {
		client, err = s.factory.NewClientFromDefaultZone(ctx)
	} else {
		client, err = s.factory.NewClient(ctx, req.ZoneId)
	}
	if err != nil {
		return nil, err
	}

	if req.Size < 0 {
		return nil, common.NewInvalidArgumentError(
			"invalid size: %v",
			req.Size,
		)
	}

	if req.BlockSize < 0 || req.BlockSize > math.MaxUint32 {
		return nil, common.NewInvalidArgumentError(
			"invalid block size: %v",
			req.BlockSize,
		)
	}

	blockSize := uint32(req.BlockSize)
	if blockSize == 0 {
		blockSize = s.config.GetDefaultBlockSize()
	}

	kind, err := prepareFilesystemKind(req.Kind)
	if err != nil {
		return nil, err
	}

	blocksCount, err := getBlocksCountForSize(uint64(req.Size), blockSize)
	if err != nil {
		return nil, err
	}

	model, err := client.DescribeModel(
		ctx,
		blocksCount,
		uint32(req.BlockSize),
		kind,
	)
	if err != nil {
		return nil, err
	}

	return &disk_manager.FilesystemModel{
		BlockSize:     int64(model.BlockSize),
		Size:          int64(uint64(model.BlockSize) * model.BlocksCount),
		ChannelsCount: int64(model.ChannelsCount),
		Kind:          req.Kind,
		PerformanceProfile: &disk_manager.FilesystemPerformanceProfile{
			MaxReadBandwidth:  int64(model.PerformanceProfile.MaxReadBandwidth),
			MaxReadIops:       int64(model.PerformanceProfile.MaxReadIops),
			MaxWriteBandwidth: int64(model.PerformanceProfile.MaxWriteBandwidth),
			MaxWriteIops:      int64(model.PerformanceProfile.MaxWriteIops),
		},
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

func (s *service) CreateQuota(
	ctx context.Context,
	req *disk_manager.CreateQuotaRequest,
) (string, error) {

	if req.FilesystemId == nil ||
		len(req.FilesystemId.ZoneId) == 0 ||
		len(req.FilesystemId.FilesystemId) == 0 ||
		len(req.QuotaId) == 0 {

		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	zoneID, err := s.getZoneIDForExistingFilesystem(ctx, req.FilesystemId)
	if err != nil {
		return "", err
	}

	return s.scheduler.ScheduleTask(
		ctx,
		"filesystem.CreateQuota",
		"",
		&protos.CreateQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       zoneID,
				FilesystemId: req.FilesystemId.FilesystemId,
			},
			QuotaId:  req.QuotaId,
			MaxBytes: req.MaxBytes,
			MaxNodes: req.MaxNodes,
		},
	)
}

func (s *service) UpdateQuota(
	ctx context.Context,
	req *disk_manager.UpdateQuotaRequest,
) (string, error) {

	if req.FilesystemId == nil ||
		len(req.FilesystemId.ZoneId) == 0 ||
		len(req.FilesystemId.FilesystemId) == 0 ||
		len(req.QuotaId) == 0 {

		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	zoneID, err := s.getZoneIDForExistingFilesystem(ctx, req.FilesystemId)
	if err != nil {
		return "", err
	}

	return s.scheduler.ScheduleTask(
		ctx,
		"filesystem.UpdateQuota",
		"",
		&protos.UpdateQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       zoneID,
				FilesystemId: req.FilesystemId.FilesystemId,
			},
			QuotaId:  req.QuotaId,
			MaxBytes: req.MaxBytes,
			MaxNodes: req.MaxNodes,
		},
	)
}

func (s *service) DeleteQuota(
	ctx context.Context,
	req *disk_manager.DeleteQuotaRequest,
) (string, error) {

	if req.FilesystemId == nil ||
		len(req.FilesystemId.ZoneId) == 0 ||
		len(req.FilesystemId.FilesystemId) == 0 ||
		len(req.QuotaId) == 0 {

		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	// The quota may outlive its filesystem, so the filesystem record is not
	// required here. It is used only to find the cell while it still exists.
	filesystemMeta, err := s.resourceStorage.GetFilesystemMeta(
		ctx,
		req.FilesystemId.FilesystemId,
	)
	if err != nil {
		return "", err
	}

	zoneID := req.FilesystemId.ZoneId
	if filesystemMeta != nil && len(filesystemMeta.ZoneID) != 0 {
		zoneID = filesystemMeta.ZoneID
	} else if err := s.validateFilesystemZone(zoneID); err != nil {
		return "", err
	}

	return s.scheduler.ScheduleNonCancellableTask(
		ctx,
		"filesystem.DeleteQuota",
		"", // description
		"", // zoneID
		&protos.DeleteQuotaRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       zoneID,
				FilesystemId: req.FilesystemId.FilesystemId,
			},
			QuotaId: req.QuotaId,
		},
	)
}

func toQuota(quota nfs.Quota) *disk_manager.Quota {
	return &disk_manager.Quota{
		QuotaId:   quota.Name,
		MaxBytes:  quota.MaxBytes,
		MaxNodes:  quota.MaxNodes,
		UsedBytes: quota.UsedBytes,
		UsedNodes: quota.UsedNodes,
	}
}

func (s *service) listQuotas(
	ctx context.Context,
	filesystemID *disk_manager.FilesystemId,
) ([]nfs.Quota, error) {

	if filesystemID == nil ||
		len(filesystemID.ZoneId) == 0 ||
		len(filesystemID.FilesystemId) == 0 {

		return nil, common.NewInvalidArgumentError(
			"invalid filesystem id: %v",
			filesystemID,
		)
	}

	zoneID, err := s.getZoneIDForExistingFilesystem(ctx, filesystemID)
	if err != nil {
		return nil, err
	}

	client, err := s.factory.NewClient(ctx, zoneID)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	return client.ListQuotas(ctx, filesystemID.FilesystemId)
}

func (s *service) GetQuota(
	ctx context.Context,
	req *disk_manager.GetQuotaRequest,
) (*disk_manager.Quota, error) {

	if len(req.QuotaId) == 0 {
		return nil, common.NewInvalidArgumentError(
			"quota id is empty, req=%v",
			req,
		)
	}

	quotas, err := s.listQuotas(ctx, req.FilesystemId)
	if err != nil {
		return nil, err
	}

	for _, quota := range quotas {
		if quota.Name == req.QuotaId {
			return toQuota(quota), nil
		}
	}

	return nil, common.NewInvalidArgumentError(
		"no such quota: %v",
		req,
	)
}

func (s *service) ListQuotas(
	ctx context.Context,
	req *disk_manager.ListQuotasRequest,
) (*disk_manager.ListQuotasResponse, error) {

	quotas, err := s.listQuotas(ctx, req.FilesystemId)
	if err != nil {
		return nil, err
	}

	response := &disk_manager.ListQuotasResponse{}
	for _, quota := range quotas {
		response.Quotas = append(response.Quotas, toQuota(quota))
	}

	return response, nil
}

////////////////////////////////////////////////////////////////////////////////

func NewService(
	taskScheduler tasks.Scheduler,
	config *config.FilesystemConfig,
	factory nfs.Factory,
	resourceStorage resources.Storage,
	cellSelector cells.CellSelector,
) Service {

	return &service{
		scheduler:       taskScheduler,
		config:          config,
		factory:         factory,
		resourceStorage: resourceStorage,
		cellSelector:    cellSelector,
	}
}
