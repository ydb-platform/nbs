package snapshots

import (
	"context"
	"math/rand"
	"time"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

func prepareSnapshotDurability(
	durability disk_manager.SnapshotDurability,
) (types.SnapshotDurability, error) {

	switch durability {
	case disk_manager.SnapshotDurability_SNAPSHOT_DURABILITY_DEFAULT:
		return types.SnapshotDurability_SNAPSHOT_DURABILITY_DEFAULT, nil
	case disk_manager.SnapshotDurability_SNAPSHOT_DURABILITY_STANDARD:
		return types.SnapshotDurability_SNAPSHOT_DURABILITY_STANDARD, nil
	case disk_manager.SnapshotDurability_SNAPSHOT_DURABILITY_HIGH:
		return types.SnapshotDurability_SNAPSHOT_DURABILITY_HIGH, nil
	default:
		return 0, common.NewInvalidArgumentError(
			"unknown snapshot durability %v",
			durability,
		)
	}
}

////////////////////////////////////////////////////////////////////////////////

type service struct {
	taskScheduler                  tasks.Scheduler
	config                         *config.SnapshotsConfig
	exportConfig                   *server_config.ExportConfig
	createSnapshotStaggeringWindow time.Duration
}

func (s *service) CreateSnapshot(
	ctx context.Context,
	req *disk_manager.CreateSnapshotRequest,
) (string, error) {

	receivedAt := time.Now()

	if req.Src == nil ||
		len(req.Src.ZoneId) == 0 ||
		len(req.Src.DiskId) == 0 ||
		len(req.SnapshotId) == 0 {

		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	durability, err := prepareSnapshotDurability(req.Durability)
	if err != nil {
		return "", err
	}

	rand.Seed(receivedAt.UnixNano())
	useS3 := common.Find(s.config.GetUseS3ForFolder(), req.FolderId) ||
		rand.Uint32()%100 < s.config.GetUseS3Percentage()

	proxyOverlayDiskZoneBlacklist := s.config.GetUseProxyOverlayDiskZoneBlacklist()
	useProxyOverlayDisk := s.config.GetUseProxyOverlayDisk() &&
		!common.Find(proxyOverlayDiskZoneBlacklist, req.Src.ZoneId)

	const taskType = "snapshots.CreateSnapshotFromDisk"
	request := &protos.CreateSnapshotFromDiskRequest{
		SrcDisk: &types.Disk{
			ZoneId: req.Src.ZoneId,
			DiskId: req.Src.DiskId,
		},
		DstSnapshotId:                    req.SnapshotId,
		FolderId:                         req.FolderId,
		UseS3:                            useS3,
		UseProxyOverlayDisk:              useProxyOverlayDisk,
		RetryBrokenDRBasedDiskCheckpoint: s.config.GetRetryBrokenDRBasedDiskCheckpoint(),
		Durability:                       durability,
	}

	if s.createSnapshotStaggeringWindow == 0 {
		return s.taskScheduler.ScheduleTask(ctx, taskType, "", request)
	}

	offset := snapshotStartOffset(
		headers.GetIdempotencyKey(ctx),
		req.SnapshotId,
		req.Src.ZoneId,
		req.Src.DiskId,
		s.createSnapshotStaggeringWindow,
	)
	timing := tasks.TaskScheduleTiming{
		ReceivedAt: receivedAt,
		NotBefore:  receivedAt.Add(offset),
	}
	return s.taskScheduler.ScheduleTaskAt(ctx, taskType, "", timing, request)
}

func (s *service) DeleteSnapshot(
	ctx context.Context,
	req *disk_manager.DeleteSnapshotRequest,
) (string, error) {

	if len(req.SnapshotId) == 0 {
		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	return s.taskScheduler.ScheduleNonCancellableTask(
		ctx,
		"snapshots.DeleteSnapshot",
		"", // description
		"", // zoneID
		&protos.DeleteSnapshotRequest{
			SnapshotId: req.SnapshotId,
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func NewService(
	taskScheduler tasks.Scheduler,
	config *config.SnapshotsConfig,
	exportConfigs ...*server_config.ExportConfig,
) (Service, error) {

	window, err := parseCreateSnapshotStaggeringWindow(
		config.GetCreateSnapshotStaggeringWindow(),
	)
	if err != nil {
		return nil, err
	}

	var exportConfig *server_config.ExportConfig
	if len(exportConfigs) != 0 {
		exportConfig = exportConfigs[0]
	}

	return &service{
		taskScheduler:                  taskScheduler,
		config:                         config,
		exportConfig:                   exportConfig,
		createSnapshotStaggeringWindow: window,
	}, nil
}
