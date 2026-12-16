package disks

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/golang/protobuf/proto"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	disks_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

func prepareDiskKind(kind disk_manager.DiskKind) (types.DiskKind, error) {
	switch kind {
	case disk_manager.DiskKind_DISK_KIND_UNSPECIFIED:
		return 0, common.NewInvalidArgumentError("disk kind is required")
	case disk_manager.DiskKind_DISK_KIND_SSD:
		return types.DiskKind_DISK_KIND_SSD, nil
	case disk_manager.DiskKind_DISK_KIND_HDD:
		return types.DiskKind_DISK_KIND_HDD, nil
	case disk_manager.DiskKind_DISK_KIND_SSD_NONREPLICATED:
		return types.DiskKind_DISK_KIND_SSD_NONREPLICATED, nil
	case disk_manager.DiskKind_DISK_KIND_SSD_MIRROR2:
		return types.DiskKind_DISK_KIND_SSD_MIRROR2, nil
	case disk_manager.DiskKind_DISK_KIND_SSD_MIRROR3:
		return types.DiskKind_DISK_KIND_SSD_MIRROR3, nil
	case disk_manager.DiskKind_DISK_KIND_SSD_LOCAL:
		return types.DiskKind_DISK_KIND_SSD_LOCAL, nil
	case disk_manager.DiskKind_DISK_KIND_HDD_NONREPLICATED:
		return types.DiskKind_DISK_KIND_HDD_NONREPLICATED, nil
	case disk_manager.DiskKind_DISK_KIND_HDD_LOCAL:
		return types.DiskKind_DISK_KIND_HDD_LOCAL, nil
	case disk_manager.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP:
		return types.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP, nil
	default:
		return 0, common.NewInvalidArgumentError(
			"unknown disk kind %v",
			kind,
		)
	}
}

func getDiskState(state types.DiskState) (disk_manager.DiskState, error) {

	switch state {
	case types.DiskState_DISK_STATE_ONLINE:
		return disk_manager.DiskState_DISK_STATE_ONLINE, nil
	case types.DiskState_DISK_STATE_WARNING:
		return disk_manager.DiskState_DISK_STATE_WARNING, nil
	case types.DiskState_DISK_STATE_TEMPORARILY_UNAVAILABLE:
		return disk_manager.DiskState_DISK_STATE_TEMPORARILY_UNAVAILABLE, nil
	case types.DiskState_DISK_STATE_ERROR:
		return disk_manager.DiskState_DISK_STATE_ERROR, nil
	default:
		return 0, common.NewInvalidArgumentError(
			"unknown disk state %v",
			state,
		)
	}
}

func prepareEncryptionMode(
	mode disk_manager.EncryptionMode,
) (types.EncryptionMode, error) {
	switch mode {
	case disk_manager.EncryptionMode_NO_ENCRYPTION:
		return types.EncryptionMode_NO_ENCRYPTION, nil
	case disk_manager.EncryptionMode_ENCRYPTION_AES_XTS:
		return types.EncryptionMode_ENCRYPTION_AES_XTS, nil
	case disk_manager.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY:
		return types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY, nil
	default:
		return 0, common.NewInvalidArgumentError(
			"unknown encryption mode %v",
			mode,
		)
	}
}

func PrepareEncryptionDesc(
	encryptionDesc *disk_manager.EncryptionDesc,
) (*types.EncryptionDesc, error) {

	if encryptionDesc == nil {
		return nil, nil
	}

	encryptionMode, err := prepareEncryptionMode(encryptionDesc.Mode)
	if err != nil {
		return nil, err
	}

	result := &types.EncryptionDesc{
		Mode: encryptionMode,
	}

	switch key := encryptionDesc.Key.(type) {
	case *disk_manager.EncryptionDesc_KeyHash:
		result.Key = &types.EncryptionDesc_KeyHash{
			KeyHash: key.KeyHash,
		}
	case *disk_manager.EncryptionDesc_KmsKey:
		result.Key = &types.EncryptionDesc_KmsKey{
			KmsKey: &types.KmsKey{
				KekId:        key.KmsKey.KekId,
				EncryptedDEK: key.KmsKey.EncryptedDek,
				TaskId:       key.KmsKey.TaskId,
			},
		}
	case nil:
		result.Key = nil
	default:
		return nil, common.NewInvalidArgumentError("unknown key %s", key)
	}

	return result, nil
}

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

////////////////////////////////////////////////////////////////////////////////

type service struct {
	taskScheduler   tasks.Scheduler
	taskStorage     tasks_storage.Storage
	config          *disks_config.DisksConfig
	nbsFactory      nbs.Factory
	poolService     pools.Service
	resourceStorage resources.Storage
	cellSelector    cells.CellSelector
}

func (s *service) getZoneIDForExistingDisk(
	ctx context.Context,
	diskID *disk_manager.DiskId,
) (string, error) {

	diskMeta, err := s.resourceStorage.GetDiskMeta(ctx, diskID.DiskId)
	if err != nil {
		return "", err
	}

	if diskMeta == nil {
		return "", common.NewInvalidArgumentError(
			"no such disk: %v",
			diskID,
		)
	}

	if diskMeta.ZoneID != diskID.ZoneId &&
		!s.cellSelector.ZoneContainsCell(diskID.ZoneId, diskMeta.ZoneID) {
		return "", common.NewInvalidArgumentError(
			"provided zone ID %v does not match with an actual zone ID %v",
			diskID.ZoneId,
			diskMeta.ZoneID,
		)
	}

	return diskMeta.ZoneID, nil
}

func (s *service) validateDiskRegistryBasedDiskCreation(
	req *disk_manager.CreateDiskRequest,
) error {

	if !s.config.GetDisableDiskRegistryBasedDisks() {
		return nil
	}

	allowList := s.config.GetDiskRegistryBasedDisksFolderIdAllowList()
	if slices.Contains(allowList, req.FolderId) {
		return nil
	}

	return common.NewInvalidArgumentError(
		"can't create a DiskRegistry based disk with id %q, because "+
			"it is not allowed for the %q folder",
		req.DiskId.DiskId,
		req.FolderId,
	)
}

func validateSsdDirectMirror3Of5GroupDiskCreation(
	req *disk_manager.CreateDiskRequest,
) error {

	if len(req.StoragePoolName) == 0 {
		return common.NewInvalidArgumentError(
			"storage_pool_name is required for ssd-direct-mirror3of5-group disks",
		)
	}

	if _, ok := req.Src.(*disk_manager.CreateDiskRequest_SrcEmpty); !ok {
		return common.NewInvalidArgumentError(
			"ssd-direct-mirror3of5-group disks can only be created empty",
		)
	}

	if len(req.PlacementGroupId) != 0 {
		return common.NewInvalidArgumentError(
			"ssd-direct-mirror3of5-group disks don't support placement groups",
		)
	}

	if req.EncryptionDesc != nil &&
		req.EncryptionDesc.Mode != disk_manager.EncryptionMode_NO_ENCRYPTION {
		return common.NewInvalidArgumentError(
			"ssd-direct-mirror3of5-group disks don't support encryption",
		)
	}

	return nil
}

func (s *service) prepareCreateDiskParams(
	ctx context.Context,
	req *disk_manager.CreateDiskRequest,
) (*protos.CreateDiskParams, error) {

	if len(req.DiskId.ZoneId) == 0 ||
		len(req.DiskId.DiskId) == 0 {

		return nil, common.NewInvalidArgumentError(
			"invalid disk id: %v",
			req.DiskId,
		)
	}

	diskIDPrefix := s.config.GetCreationAndDeletionAllowedOnlyForDisksWithIdPrefix()
	if len(diskIDPrefix) != 0 && !strings.HasPrefix(req.DiskId.DiskId, diskIDPrefix) {
		return nil, common.NewInvalidArgumentError(
			"can't create disk with id %q, because only disks with id prefix %q are allowed to be created",
			req.DiskId.DiskId,
			diskIDPrefix,
		)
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

	blocksCount, err := getBlocksCountForSize(uint64(req.Size), blockSize)
	if err != nil {
		return nil, err
	}

	kind, err := prepareDiskKind(req.Kind)
	if err != nil {
		return nil, err
	}

	encryptionDesc, err := PrepareEncryptionDesc(req.EncryptionDesc)
	if err != nil {
		return nil, err
	}

	if req.TabletVersion < 0 || req.TabletVersion > math.MaxUint32 {
		return nil, common.NewInvalidArgumentError(
			"invalid tablet version: %v",
			req.TabletVersion,
		)
	}

	tabletVersion := uint32(req.TabletVersion)

	switch {
	case nbs.IsDiskRegistryBasedDisk(kind):
		err = s.validateDiskRegistryBasedDiskCreation(req)
	case common.IsSsdDirectMirror3Of5GroupDiskKind(kind):
		err = validateSsdDirectMirror3Of5GroupDiskCreation(req)
	}
	if err != nil {
		return nil, err
	}

	return &protos.CreateDiskParams{
		BlocksCount: blocksCount,
		Disk: &types.Disk{
			ZoneId: req.DiskId.ZoneId,
			DiskId: req.DiskId.DiskId,
		},
		BlockSize:               blockSize,
		Kind:                    kind,
		CloudId:                 req.CloudId,
		FolderId:                req.FolderId,
		TabletVersion:           tabletVersion,
		PlacementGroupId:        req.PlacementGroupId,
		PlacementPartitionIndex: req.PlacementPartitionIndex,
		StoragePoolName:         req.StoragePoolName,
		AgentIds:                req.AgentIds,
		EncryptionDesc:          encryptionDesc,
		RequireExactCellIdMatch: req.RequireExactCellIdMatch,
	}, nil
}

func (s *service) areOverlayDisksSupportedForDiskKind(
	params *protos.CreateDiskParams,
) bool {

	kind := params.Kind
	if kind == types.DiskKind_DISK_KIND_SSD || kind == types.DiskKind_DISK_KIND_HDD {
		return true
	}

	if nbs.IsDiskRegistryBasedDisk(kind) {
		if s.config.GetEnableOverlayDiskRegistryBasedDisks() {
			return true
		}

		for _, folderID := range s.config.GetOverlayDiskRegistryBasedDisksFolderIdAllowList() {
			if params.FolderId == folderID {
				return true
			}
		}
	}

	return false
}

func (s *service) isOverlayDiskAllowed(
	ctx context.Context,
	req *disk_manager.CreateDiskRequest,
	srcImageID string,
	params *protos.CreateDiskParams,
) (bool, error) {

	compatibleWithBaseDisksFromPools :=
		s.areOverlayDisksSupportedForDiskKind(params) &&
			params.BlockSize == 4096 &&
			req.Size <= 4<<40 // 4 TB - maximum base disk size
	if !compatibleWithBaseDisksFromPools {
		return false, nil
	}

	if req.ForceNotLayered {
		return false, nil
	}

	if req.EncryptionDesc != nil &&
		req.EncryptionDesc.Mode != disk_manager.EncryptionMode_NO_ENCRYPTION {
		// Encrypted overlay disks are not yet supported.
		return false, nil
	}

	imageMeta, err := s.resourceStorage.GetImageMeta(ctx, srcImageID)
	if err != nil {
		return false, err
	}

	if imageMeta != nil &&
		imageMeta.Encryption != nil &&
		imageMeta.Encryption.Mode != types.EncryptionMode_NO_ENCRYPTION {
		// Overlay disks from encrypted images are not yet supported.
		return false, nil
	}

	configured, err := s.poolService.IsPoolConfigured(
		ctx,
		srcImageID,
		params.Disk.ZoneId,
	)
	if err != nil {
		return false, err
	}

	if !configured {
		return false, nil
	}

	if common.Find(s.config.GetOverlayDisksFolderIdWhitelist(), params.FolderId) {
		return true, nil
	}

	if common.Find(s.config.GetOverlayDisksFolderIdBlacklist(), params.FolderId) {
		return false, nil
	}

	return !s.config.GetDisableOverlayDisks(), nil
}

func (s *service) isCreationFromBaseDiskSupportedForDiskKind(
	params *protos.CreateDiskParams,
) bool {

	if !nbs.IsDiskRegistryBasedDisk(params.Kind) {
		return false
	}

	if s.config.GetEnableDiskRegistryBasedDisksCreationFromBaseDisks() {
		return true
	}

	return common.Find(
		s.config.GetDiskRegistryBasedDisksCreationFromBaseDisksFolderIdAllowList(),
		params.FolderId,
	)
}

// Proxy overlay disks (and base disks) are not encrypted, and the data is
// written to the disk as is. So the disk is either not encrypted or encrypted
// at rest by NBS on its side (ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY, such disks
// are mounted without encryption, see nbs.Client). Client-side encryption is
// not supported here.
func isEncryptionSupportedForCreationFromBaseDisk(
	encryptionDesc *types.EncryptionDesc,
) bool {

	if encryptionDesc == nil {
		return true
	}

	switch encryptionDesc.Mode {
	case types.EncryptionMode_NO_ENCRYPTION,
		types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY:
		return true
	default:
		return false
	}
}

// Checks whether the disk should be filled from a base disk from the pool (via
// disks.CreateDiskFromBaseDisk) instead of from the snapshot storage. Has lower
// priority than isOverlayDiskAllowed.
func (s *service) isCreationFromBaseDiskAllowed(
	ctx context.Context,
	req *disk_manager.CreateDiskRequest,
	srcImageID string,
	params *protos.CreateDiskParams,
) (bool, error) {

	if !s.isCreationFromBaseDiskSupportedForDiskKind(params) {
		return false, nil
	}

	if !isEncryptionSupportedForCreationFromBaseDisk(params.EncryptionDesc) {
		return false, nil
	}

	imageMeta, err := s.resourceStorage.GetImageMeta(ctx, srcImageID)
	if err != nil {
		return false, err
	}

	if imageMeta == nil {
		// Can't check the image, let the regular path report the error.
		return false, nil
	}

	if imageMeta.Encryption != nil &&
		imageMeta.Encryption.Mode != types.EncryptionMode_NO_ENCRYPTION {
		// Base disks are not created from encrypted images.
		return false, nil
	}

	if imageMeta.Size > uint64(req.Size) {
		// Only the first |req.Size| bytes of the base disk are transferred
		// (see disks.CreateDiskFromBaseDisk), so the image must fit into the
		// disk being created.
		return false, nil
	}

	// Note: pools are configured per cell, and the cell is selected by the
	// task (idempotently, the selection may depend on the current state of the
	// cells), so this is only a hint, as for overlay disks: the task falls
	// back to the snapshot storage if no pool is configured in the selected
	// cell.
	return s.poolService.IsPoolConfigured(
		ctx,
		srcImageID,
		params.Disk.ZoneId,
	)
}

func (s *service) getPlacementGroupZoneId(
	ctx context.Context,
	req *disk_manager.MigrateDiskRequest,
) (string, error) {

	pgMeta, err := s.resourceStorage.GetPlacementGroupMeta(
		ctx,
		req.DstPlacementGroupId,
	)
	if err != nil {
		return "", err
	}

	if pgMeta == nil {
		return "", common.NewInvalidArgumentError(
			"destination placement group %v not found",
			req.DstPlacementGroupId,
		)
	}

	zoneCells, err := s.cellSelector.ResolveCells(req.DstZoneId)
	if err != nil {
		return "", err
	}

	if !slices.Contains(zoneCells, pgMeta.ZoneID) {
		return "", common.NewInvalidArgumentError(
			"destination placement group %v is in zone %v, not in requested destination zone %v",
			req.DstPlacementGroupId,
			pgMeta.ZoneID,
			req.DstZoneId,
		)
	}

	return pgMeta.ZoneID, nil
}

func (s *service) CreateDisk(
	ctx context.Context,
	req *disk_manager.CreateDiskRequest,
) (string, error) {

	params, err := s.prepareCreateDiskParams(ctx, req)
	if err != nil {
		return "", err
	}

	switch src := req.Src.(type) {
	case *disk_manager.CreateDiskRequest_SrcEmpty:
		return s.taskScheduler.ScheduleTask(
			ctx,
			"disks.CreateEmptyDisk",
			"",
			params,
		)
	case *disk_manager.CreateDiskRequest_SrcImageId:
		allowed, err := s.isOverlayDiskAllowed(ctx, req, src.SrcImageId, params)
		if err != nil {
			return "", err
		}

		if allowed {
			return s.taskScheduler.ScheduleTask(
				ctx,
				"disks.CreateOverlayDisk",
				"",
				&protos.CreateOverlayDiskRequest{
					SrcImageId: src.SrcImageId,
					Params:     params,
				},
			)
		}

		allowed, err = s.isCreationFromBaseDiskAllowed(
			ctx,
			req,
			src.SrcImageId,
			params,
		)
		if err != nil {
			return "", err
		}

		if allowed {
			return s.taskScheduler.ScheduleTask(
				ctx,
				"disks.CreateDiskFromBaseDisk",
				"",
				&protos.CreateDiskFromBaseDiskRequest{
					SrcImageId: src.SrcImageId,
					Params:     params,
				},
			)
		}

		return s.taskScheduler.ScheduleTask(
			ctx,
			"disks.CreateDiskFromImage",
			"",
			&protos.CreateDiskFromImageRequest{
				SrcImageId: src.SrcImageId,
				Params:     params,
			},
		)
	case *disk_manager.CreateDiskRequest_SrcSnapshotId:
		return s.taskScheduler.ScheduleTask(
			ctx,
			"disks.CreateDiskFromSnapshot",
			"",
			&protos.CreateDiskFromSnapshotRequest{
				SrcSnapshotId: src.SrcSnapshotId,
				Params:        params,
			},
		)
	default:
		return "", common.NewInvalidArgumentError("unknown src %s", src)
	}
}

func (s *service) DeleteDisk(
	ctx context.Context,
	req *disk_manager.DeleteDiskRequest,
) (string, error) {

	if len(req.DiskId.DiskId) == 0 {
		return "", common.NewInvalidArgumentError(
			"disk id is empty, req=%v",
			req,
		)
	}

	diskIDPrefix := s.config.GetCreationAndDeletionAllowedOnlyForDisksWithIdPrefix()
	if len(diskIDPrefix) != 0 && !strings.HasPrefix(req.DiskId.DiskId, diskIDPrefix) {
		return "", common.NewInvalidArgumentError(
			"can't delete disk with id %q, because only disks with id prefix %q are allowed to be deleted",
			req.DiskId.DiskId,
			diskIDPrefix,
		)
	}

	return s.taskScheduler.ScheduleNonCancellableTask(
		ctx,
		"disks.DeleteDisk",
		"", // description
		"", // zoneID
		&protos.DeleteDiskRequest{
			Disk: &types.Disk{
				ZoneId: req.DiskId.ZoneId,
				DiskId: req.DiskId.DiskId,
			},
			Sync: req.Sync,
		},
	)
}

func (s *service) ResizeDisk(
	ctx context.Context,
	req *disk_manager.ResizeDiskRequest,
) (string, error) {

	if len(req.DiskId.ZoneId) == 0 || len(req.DiskId.DiskId) == 0 {
		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	if req.Size < 0 {
		return "", common.NewInvalidArgumentError(
			"invalid size: %v",
			req.Size,
		)
	}

	zoneID, err := s.getZoneIDForExistingDisk(ctx, req.DiskId)
	if err != nil {
		return "", err
	}

	preventConcurrentModifications :=
		s.config.GetPreventConcurrentDiskModifications()

	return s.taskScheduler.ScheduleTask(
		ctx,
		"disks.ResizeDisk",
		"",
		&protos.ResizeDiskRequest{
			PreventConcurrentDiskModifications: preventConcurrentModifications,
			Disk: &types.Disk{
				ZoneId: zoneID,
				DiskId: req.DiskId.DiskId,
			},
			Size: uint64(req.Size),
		},
	)
}

func (s *service) AlterDisk(
	ctx context.Context,
	req *disk_manager.AlterDiskRequest,
) (string, error) {

	if len(req.DiskId.ZoneId) == 0 || len(req.DiskId.DiskId) == 0 {
		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	zoneID, err := s.getZoneIDForExistingDisk(ctx, req.DiskId)
	if err != nil {
		return "", err
	}

	preventConcurrentModifications :=
		s.config.GetPreventConcurrentDiskModifications()

	return s.taskScheduler.ScheduleTask(
		ctx,
		"disks.AlterDisk",
		"",
		&protos.AlterDiskRequest{
			PreventConcurrentDiskModifications: preventConcurrentModifications,
			Disk: &types.Disk{
				ZoneId: zoneID,
				DiskId: req.DiskId.DiskId,
			},
			CloudId:  req.CloudId,
			FolderId: req.FolderId,
		},
	)
}

func (s *service) AssignDisk(
	ctx context.Context,
	req *disk_manager.AssignDiskRequest,
) (string, error) {

	if len(req.DiskId.ZoneId) == 0 || len(req.DiskId.DiskId) == 0 {
		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	return s.taskScheduler.ScheduleTask(
		ctx,
		"disks.AssignDisk",
		"",
		&protos.AssignDiskRequest{
			Disk: &types.Disk{
				ZoneId: req.DiskId.ZoneId,
				DiskId: req.DiskId.DiskId,
			},
			InstanceId: req.InstanceId,
			Host:       req.Host,
			Token:      req.Token,
		},
	)
}

func (s *service) UnassignDisk(
	ctx context.Context,
	req *disk_manager.UnassignDiskRequest,
) (string, error) {

	if len(req.DiskId.ZoneId) == 0 || len(req.DiskId.DiskId) == 0 {
		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}

	return s.taskScheduler.ScheduleTask(
		ctx,
		"disks.UnassignDisk",
		"",
		&protos.UnassignDiskRequest{
			Disk: &types.Disk{
				ZoneId: req.DiskId.ZoneId,
				DiskId: req.DiskId.DiskId,
			},
		},
	)
}

func (s *service) DescribeDiskModel(
	ctx context.Context,
	req *disk_manager.DescribeDiskModelRequest,
) (*disk_manager.DiskModel, error) {

	var client nbs.Client
	var err error

	if len(req.ZoneId) == 0 {
		client, err = s.nbsFactory.GetClientFromDefaultZone(ctx)
	} else {
		client, err = s.nbsFactory.GetClient(ctx, req.ZoneId)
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

	if req.TabletVersion < 0 || req.TabletVersion > math.MaxUint32 {
		return nil, common.NewInvalidArgumentError(
			"invalid tablet version: %v",
			req.TabletVersion,
		)
	}

	kind, err := prepareDiskKind(req.Kind)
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
		uint32(req.TabletVersion),
	)
	if err != nil {
		return nil, err
	}

	return &disk_manager.DiskModel{
		BlockSize:     int64(model.BlockSize),
		Size:          int64(uint64(model.BlockSize) * model.BlocksCount),
		ChannelsCount: int64(model.ChannelsCount),
		Kind:          req.Kind,
		PerformanceProfile: &disk_manager.DiskPerformanceProfile{
			MaxReadBandwidth:   int64(model.PerformanceProfile.MaxReadBandwidth),
			MaxPostponedWeight: int64(model.PerformanceProfile.MaxPostponedWeight),
			ThrottlingEnabled:  model.PerformanceProfile.ThrottlingEnabled,
			MaxReadIops:        int64(model.PerformanceProfile.MaxReadIops),
			BoostTime:          int64(model.PerformanceProfile.BoostTime),
			BoostRefillTime:    int64(model.PerformanceProfile.BoostRefillTime),
			BoostPercentage:    int64(model.PerformanceProfile.BoostPercentage),
			MaxWriteBandwidth:  int64(model.PerformanceProfile.MaxWriteBandwidth),
			MaxWriteIops:       int64(model.PerformanceProfile.MaxWriteIops),
			BurstPercentage:    int64(model.PerformanceProfile.BurstPercentage),
		},
		MergedChannelsCount: int64(model.MergedChannelsCount),
		MixedChannelsCount:  int64(model.MixedChannelsCount),
	}, nil
}

func (s *service) StatDisk(
	ctx context.Context,
	req *disk_manager.StatDiskRequest,
) (*disk_manager.DiskStats, error) {

	if len(req.DiskId.ZoneId) == 0 ||
		len(req.DiskId.DiskId) == 0 {

		return nil, common.NewInvalidArgumentError(
			"invalid disk id: %v",
			req.DiskId,
		)
	}

	zoneID, err := s.getZoneIDForExistingDisk(ctx, req.DiskId)
	if err != nil {
		return nil, err
	}

	client, err := s.nbsFactory.GetClient(ctx, zoneID)
	if err != nil {
		return nil, err
	}

	stats, err := client.Stat(ctx, req.DiskId.DiskId)
	if err != nil {
		return nil, err
	}

	return &disk_manager.DiskStats{StorageSize: int64(stats.StorageSize)}, nil
}

func (s *service) MigrateDisk(
	ctx context.Context,
	req *disk_manager.MigrateDiskRequest,
) (string, error) {

	if len(req.DiskId.ZoneId) == 0 || len(req.DiskId.DiskId) == 0 ||
		len(req.DstZoneId) == 0 {

		return "", common.NewInvalidArgumentError(
			"some of parameters are empty, req=%v",
			req,
		)
	}
	if req.DiskId.ZoneId == req.DstZoneId && !req.IsMigrationBetweenCells {
		return "", common.NewInvalidArgumentError(
			"cannot migrate disk to the same zone, req=%v",
			req,
		)
	}

	zoneID, err := s.getZoneIDForExistingDisk(ctx, req.DiskId)
	if err != nil {
		return "", err
	}

	dstZoneID := req.DstZoneId

	if len(req.DstPlacementGroupId) > 0 {
		dstZoneID, err = s.getPlacementGroupZoneId(ctx, req)
		if err != nil {
			return "", err
		}
	}

	// in migration between cells DstZoneId and PG zone id must be strictly equal
	if req.IsMigrationBetweenCells && dstZoneID != req.DstZoneId {
		return "", common.NewInvalidArgumentError(
			"in migration between cells, destination placement group %v is in zone %v that is not equal requested destination zone %v",
			req.DstPlacementGroupId,
			dstZoneID,
			req.DstZoneId,
		)
	}

	if zoneID == dstZoneID {
		return "", common.NewInvalidArgumentError(
			"cannot migrate disk to the same zone, req=%v",
			req,
		)
	}

	preventConcurrentModifications :=
		s.config.GetPreventConcurrentDiskModifications()

	return s.taskScheduler.ScheduleTask(
		ctx,
		"disks.MigrateDisk",
		"",
		&protos.MigrateDiskRequest{
			PreventConcurrentDiskModifications: preventConcurrentModifications,
			Disk: &types.Disk{
				ZoneId: zoneID,
				DiskId: req.DiskId.DiskId,
			},
			DstZoneId:                  dstZoneID,
			DstPlacementGroupId:        req.DstPlacementGroupId,
			DstPlacementPartitionIndex: req.DstPlacementPartitionIndex,
			IsMigrationBetweenCells:    req.IsMigrationBetweenCells,
		},
	)
}

func (s *service) scheduleVolumeTransfer(
	ctx context.Context,
	req *disk_manager.TransferVolumeViaLinkRequest,
) (string, error) {

	// Workers always lock for an admitted transfer, even after a config change.
	if !s.config.GetPreventConcurrentDiskModifications() {
		return "", common.NewInvalidArgumentError(
			"volume-link transfers are disabled: " +
				"PreventConcurrentDiskModifications must be enabled",
		)
	}

	diskID := req.GetSrcDiskId()
	meta, err := s.resourceStorage.GetDiskMeta(ctx, diskID)
	if err != nil {
		return "", err
	}

	if meta == nil || meta.DeleteTaskID != "" {
		return "", common.NewInvalidArgumentError(
			"source disk %q does not exist or is being deleted",
			diskID,
		)
	}

	if meta.CreateTaskID == "" || meta.ZoneID == "" {
		return "", common.NewInvalidArgumentError(
			"source disk %q has incomplete metadata: CreateTaskID=%q, CellID=%q",
			diskID,
			meta.CreateTaskID,
			meta.ZoneID,
		)
	}

	// Pin the source before queuing. The worker rechecks it under the lock.
	return s.taskScheduler.ScheduleNonCancellableTask(
		ctx,
		TransferVolumeViaLinkTaskType,
		"",
		"",
		&protos.TransferVolumeViaLinkRequest{
			LogicalDiskId:              diskID,
			DstCellId:                  req.GetDstCellId(),
			ZoneId:                     req.GetZoneId(),
			ExpectedSourceCreateTaskId: meta.CreateTaskID,
			ExpectedSourceCellId:       meta.ZoneID,
		},
	)
}

func (s *service) TransferVolumeViaLink(
	ctx context.Context,
	req *disk_manager.TransferVolumeViaLinkRequest,
) (string, error) {

	diskID := req.GetSrcDiskId()
	if diskID == "" {
		return "", common.NewInvalidArgumentError(
			"source disk ID is required",
		)
	}

	caller := headers.GetAccountID(ctx)
	taskID, scheduleErr := s.scheduleVolumeTransfer(ctx, req)
	var task tasks_storage.TaskState
	var err error
	if scheduleErr == nil {
		// A legacy storage key hit can return the ID of an unrelated task.
		task, err = s.taskStorage.GetTask(ctx, taskID)
	} else {
		key := headers.GetIdempotencyKey(ctx)
		if key == "" {
			return "", scheduleErr
		}

		// After a move the pinned source cell differs on a repeat request.
		task, err = s.taskStorage.GetTaskByIdempotencyKey(ctx, key, caller)
		if task_errors.Is(err, task_errors.NewEmptyNotFoundError()) {
			return "", scheduleErr
		}
	}

	if err != nil {
		return "", err
	}

	if task.TaskType == TransferVolumeViaLinkTaskType &&
		task.CreatedBy == caller {

		var saved protos.TransferVolumeViaLinkRequest
		if err := proto.Unmarshal(task.Request, &saved); err != nil {
			return "", err
		}

		if saved.LogicalDiskId == diskID &&
			saved.DstCellId == req.GetDstCellId() &&
			saved.ZoneId == req.GetZoneId() {

			return task.ID, nil
		}
	}

	return "", common.NewInvalidArgumentError(
		"idempotency key already used for a different request",
	)
}

func (s *service) SendMigrationSignal(
	ctx context.Context,
	req *disk_manager.SendMigrationSignalRequest,
) error {

	task, err := s.taskStorage.GetTask(ctx, req.OperationId)
	if err != nil {
		return err
	}

	state := &protos.MigrateDiskTaskState{}
	err = proto.Unmarshal(task.State, state)
	if err != nil {
		return err
	}

	switch req.Signal {
	case disk_manager.SendMigrationSignalRequest_FINISH_REPLICATION:
		if state.Status < protos.MigrationStatus_Replicating {
			return task_errors.NewNonRetriableErrorf(
				"Invalid migration status %v",
				state.Status,
			)
		}

		return s.taskScheduler.SendEvent(
			ctx,
			state.ReplicateTaskID,
			int64(dataplane_protos.ReplicateDiskTaskEvents_FINISH_REPLICATION),
		)
	case disk_manager.SendMigrationSignalRequest_FINISH_MIGRATION:
		return s.taskScheduler.SendEvent(
			ctx,
			task.ID,
			int64(protos.MigrateDiskTaskEvents_FINISH_MIGRATION),
		)
	}

	return common.NewInvalidArgumentError(
		"migration signal is invalid, req=%v",
		req,
	)
}

func (s *service) DescribeDisk(
	ctx context.Context,
	req *disk_manager.DescribeDiskRequest,
) (*disk_manager.DiskParams, error) {

	if len(req.DiskId.ZoneId) == 0 ||
		len(req.DiskId.DiskId) == 0 {

		return nil, common.NewInvalidArgumentError(
			"invalid disk id: %v",
			req.DiskId,
		)
	}

	zoneID, err := s.getZoneIDForExistingDisk(ctx, req.DiskId)
	if err != nil {
		return nil, err
	}

	client, err := s.nbsFactory.GetClient(ctx, zoneID)
	if err != nil {
		return nil, err
	}

	params, err := client.Describe(ctx, req.DiskId.DiskId)
	if err != nil {
		return nil, err
	}

	return &disk_manager.DiskParams{
		BlockSize: int64(params.BlockSize),
		Size:      int64(uint64(params.BlockSize) * params.BlocksCount),
		CloudId:   params.CloudID,
		FolderId:  params.FolderID,
	}, nil
}

func (s *service) ListDiskStates(
	ctx context.Context,
	req *disk_manager.ListDiskStatesRequest,
) (*disk_manager.ListDiskStatesResponse, error) {

	if len(req.ZoneId) == 0 {
		return nil, common.NewInvalidArgumentError(
			"zone_id parameter is empty, req=%v",
			req,
		)
	}

	client, err := s.nbsFactory.GetClient(ctx, req.ZoneId)
	if err != nil {
		return nil, err
	}

	states, err := client.ListDiskStates(ctx)
	if err != nil {
		return nil, err
	}

	response := &disk_manager.ListDiskStatesResponse{}

	for _, s := range states {
		value, err := getDiskState(s.State)
		if err != nil {
			return nil, err
		}

		response.Items = append(
			response.Items,
			&disk_manager.ListDiskStatesResponse_Item{
				DiskId:       s.DiskID,
				State:        value,
				StateMessage: s.StateMessage,
			})
	}

	return response, nil
}

////////////////////////////////////////////////////////////////////////////////

func NewService(
	taskScheduler tasks.Scheduler,
	taskStorage tasks_storage.Storage,
	config *disks_config.DisksConfig,
	nbsFactory nbs.Factory,
	poolService pools.Service,
	resourceStorage resources.Storage,
	cellSelector cells.CellSelector,
) Service {

	return &service{
		taskScheduler:   taskScheduler,
		taskStorage:     taskStorage,
		config:          config,
		nbsFactory:      nbsFactory,
		poolService:     poolService,
		resourceStorage: resourceStorage,
		cellSelector:    cellSelector,
	}
}
