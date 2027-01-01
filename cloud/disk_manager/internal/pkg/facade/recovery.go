package facade

import (
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

type recoveryRequirements struct {
	imagesAndSnapshots bool
	disksAndSlots      bool
}

// Every facade method must explicitly declare its recovery requirements.
// The map contains requirements shared by all requests of each method.
// Before checking the flags, disk creation from an image or snapshot also
// requires image/snapshot metadata; image creation from a disk also requires
// disk and slot metadata.
var recoveryRequirementsByRequest = map[string]recoveryRequirements{
	"DiskService.Alter": {
		disksAndSlots: true,
	},
	"DiskService.Assign": {
		disksAndSlots: true,
	},
	"DiskService.Create": {
		disksAndSlots: true,
	},
	"DiskService.Delete": {
		disksAndSlots: true,
	},
	"DiskService.Describe": {
		disksAndSlots: true,
	},
	"DiskService.DescribeModel": {},
	"DiskService.ListStates":    {},
	"DiskService.Migrate": {
		disksAndSlots: true,
	},
	"DiskService.Resize": {
		disksAndSlots: true,
	},
	"DiskService.SendMigrationSignal": {},
	"DiskService.Stat": {
		disksAndSlots: true,
	},
	"DiskService.Unassign": {
		disksAndSlots: true,
	},
	"FilesystemService.Create":         {},
	"FilesystemService.Delete":         {},
	"FilesystemService.DescribeModel":  {},
	"FilesystemService.Resize":         {},
	"FilesystemSnapshotService.Create": {},
	"FilesystemSnapshotService.Delete": {},
	"ImageService.Create": {
		imagesAndSnapshots: true,
	},
	"ImageService.Delete": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"ImageService.Export": {},
	"ImageService.Update": {
		imagesAndSnapshots: true,
	},
	"OperationService.Cancel": {},
	"OperationService.Get":    {},
	"PlacementGroupService.Alter": {
		disksAndSlots: true,
	},
	"PlacementGroupService.Create": {
		disksAndSlots: true,
	},
	"PlacementGroupService.Delete": {
		disksAndSlots: true,
	},
	"PlacementGroupService.Describe": {
		disksAndSlots: true,
	},
	"PlacementGroupService.List": {
		disksAndSlots: true,
	},
	"PrivateService.AcquireBaseDisk": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"PrivateService.ConfigurePool": {
		imagesAndSnapshots: true,
	},
	"PrivateService.DeletePool": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"PrivateService.FinishExternalFilesystemCreation": {},
	"PrivateService.FinishExternalFilesystemDeletion": {},
	"PrivateService.GetAliveNodes":                    {},
	"PrivateService.GetFilesystemSnapshot":            {},
	"PrivateService.ListDisks": {
		disksAndSlots: true,
	},
	"PrivateService.ListFilesystemSnapshots": {},
	"PrivateService.ListFilesystems":         {},
	"PrivateService.ListImages": {
		imagesAndSnapshots: true,
	},
	"PrivateService.ListPlacementGroups": {
		disksAndSlots: true,
	},
	"PrivateService.ListSnapshots": {
		imagesAndSnapshots: true,
	},
	"PrivateService.OptimizeBaseDisks": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"PrivateService.RebaseOverlayDisk": {
		disksAndSlots: true,
	},
	"PrivateService.ReleaseBaseDisk": {
		disksAndSlots: true,
	},
	"PrivateService.RetireBaseDisk": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"PrivateService.RetireBaseDisks": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"PrivateService.ScheduleBlankOperation": {},
	"QuotaService.Create":                   {},
	"QuotaService.Delete":                   {},
	"QuotaService.Update":                   {},
	"QuotaService.Attach":                   {},
	"QuotaService.Get":                      {},
	"QuotaService.List":                     {},
	"SnapshotService.Create": {
		imagesAndSnapshots: true,
		disksAndSlots:      true,
	},
	"SnapshotService.Export": {
		imagesAndSnapshots: true,
	},
	"SnapshotService.Delete": {
		imagesAndSnapshots: true,
	},
}

////////////////////////////////////////////////////////////////////////////////

// Reject requests before their handlers can access incomplete
// metadata or schedule tasks.
func (i *interceptor) checkRecovery(
	name string,
	req interface{},
) error {

	required, ok := recoveryRequirementsByRequest[name]
	if !ok {
		return grpc_status.Errorf(
			grpc_codes.Internal,
			"recovery requirements for %s are undefined",
			name,
		)
	}

	switch name {
	case "DiskService.Create":
		r := req.(*disk_manager.CreateDiskRequest)
		switch r.GetSrc().(type) {
		case *disk_manager.CreateDiskRequest_SrcImageId,
			*disk_manager.CreateDiskRequest_SrcSnapshotId:
			required.imagesAndSnapshots = true
		}

	case "ImageService.Create":
		r := req.(*disk_manager.CreateImageRequest)
		_, fromDisk := r.GetSrc().(*disk_manager.CreateImageRequest_SrcDiskId)
		required.disksAndSlots = required.disksAndSlots || fromDisk
	}

	var missing string
	switch {
	case required.imagesAndSnapshots &&
		!i.recoveryConfig.GetImagesAndSnapshotsMetadataRestored():
		missing = "ImagesAndSnapshotsMetadataRestored"

	case required.disksAndSlots &&
		!i.recoveryConfig.GetDisksAndSlotsMetadataRestored():
		missing = "DisksAndSlotsMetadataRestored"

	default:
		return nil
	}

	// Compute preserves native gRPC status errors. Its current DM error-details
	// converter does not handle the DM-specific PreconditionFailed code.
	return grpc_status.Errorf(
		grpc_codes.FailedPrecondition,
		"%s is unavailable during recovery: %s is false", name, missing,
	)
}
