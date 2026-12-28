package mocks

import (
	"context"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type StorageMock struct {
	mock.Mock
}

func (s *StorageMock) CreateDisk(
	ctx context.Context,
	disk resources.DiskMeta,
) (*resources.DiskMeta, error) {

	args := s.Called(ctx, disk)
	return args.Get(0).(*resources.DiskMeta), args.Error(1)
}

func (s *StorageMock) DiskCreated(
	ctx context.Context,
	disk resources.DiskMeta,
) error {

	args := s.Called(ctx, disk)
	return args.Error(0)
}

func (s *StorageMock) GetDiskMeta(
	ctx context.Context,
	diskID string,
) (*resources.DiskMeta, error) {

	args := s.Called(ctx, diskID)
	return args.Get(0).(*resources.DiskMeta), args.Error(1)
}

func (s *StorageMock) GetExistingDiskIDs(
	ctx context.Context,
	ids []string,
) ([]string, error) {

	args := s.Called(ctx, ids)

	var existingIDs []string
	if value := args.Get(0); value != nil {
		existingIDs = value.([]string)
	}

	return existingIDs, args.Error(1)
}

func (s *StorageMock) DeleteDisk(
	ctx context.Context,
	diskID string,
	taskID string,
	deletingAt time.Time,
) (*resources.DiskMeta, error) {

	args := s.Called(ctx, diskID, taskID, deletingAt)
	return args.Get(0).(*resources.DiskMeta), args.Error(1)
}

func (s *StorageMock) DiskDeleted(
	ctx context.Context,
	diskID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, diskID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedDisks(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

func (s *StorageMock) ListDisks(
	ctx context.Context,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	args := s.Called(ctx, folderID, creatingBefore)
	return args.Get(0).([]string), args.Error(1)
}

////////////////////////////////////////////////////////////////////////////////

func (s *StorageMock) CreateImage(
	ctx context.Context,
	image resources.ImageMeta,
) (resources.ImageMeta, error) {

	args := s.Called(ctx, image)
	return args.Get(0).(resources.ImageMeta), args.Error(1)
}

func (s *StorageMock) ImageCreated(
	ctx context.Context,
	imageID string,
	checkpointID string,
	createdAt time.Time,
	imageSize uint64,
	imageStorageSize uint64,
) error {

	args := s.Called(
		ctx,
		imageID,
		checkpointID,
		createdAt,
		imageSize,
		imageStorageSize,
	)
	return args.Error(0)
}

func (s *StorageMock) GetImageMeta(
	ctx context.Context,
	imageID string,
) (*resources.ImageMeta, error) {

	args := s.Called(ctx, imageID)
	return args.Get(0).(*resources.ImageMeta), args.Error(1)
}

func (s *StorageMock) DeleteImage(
	ctx context.Context,
	imageID string,
	taskID string,
	deletingAt time.Time,
) (*resources.ImageMeta, error) {

	args := s.Called(ctx, imageID, taskID, deletingAt)
	return args.Get(0).(*resources.ImageMeta), args.Error(1)
}

func (s *StorageMock) ImageDeleted(
	ctx context.Context,
	imageID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, imageID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedImages(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

func (s *StorageMock) ListImages(
	ctx context.Context,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	args := s.Called(ctx, folderID, creatingBefore)
	return args.Get(0).([]string), args.Error(1)
}

func (s *StorageMock) ListImagesToBackup(
	ctx context.Context,
	limit int,
) ([]resources.ImageBackupRequest, error) {

	args := s.Called(ctx, limit)
	return args.Get(0).([]resources.ImageBackupRequest), args.Error(1)
}

func (s *StorageMock) ImageBackupScheduled(
	ctx context.Context,
	imageID string,
	backupID string,
	taskID string,
) (time.Time, error) {

	args := s.Called(ctx, imageID, backupID, taskID)
	return args.Get(0).(time.Time), args.Error(1)
}

func (s *StorageMock) ListScheduledImageBackups(
	ctx context.Context,
	limit int,
) ([]resources.ScheduledImageBackup, error) {

	args := s.Called(ctx, limit)
	return args.Get(0).([]resources.ScheduledImageBackup), args.Error(1)
}

func (s *StorageMock) ImageBackupCompleted(
	ctx context.Context,
	imageID string,
) error {

	args := s.Called(ctx, imageID)
	return args.Error(0)
}

func (s *StorageMock) GetImageBackupQueueStats(
	ctx context.Context,
) (resources.ImageBackupQueueStats, error) {

	args := s.Called(ctx)
	return args.Get(0).(resources.ImageBackupQueueStats), args.Error(1)
}

func (s *StorageMock) RemoveImageFromBackupQueue(
	ctx context.Context,
	imageID string,
	backupID string,
) error {

	args := s.Called(ctx, imageID, backupID)
	return args.Error(0)
}

func (s *StorageMock) GetImageBackupDeleteQueue(
	ctx context.Context,
	limit int,
) ([]string, error) {

	args := s.Called(ctx, limit)
	return args.Get(0).([]string), args.Error(1)
}

func (s *StorageMock) ImageBackupDeletionsCompleted(
	ctx context.Context,
	imageIDs []string,
) error {

	args := s.Called(ctx, imageIDs)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func (s *StorageMock) CreateSnapshot(
	ctx context.Context,
	snapshot resources.SnapshotMeta,
) (resources.SnapshotMeta, error) {

	args := s.Called(ctx, snapshot)
	return args.Get(0).(resources.SnapshotMeta), args.Error(1)
}

func (s *StorageMock) SnapshotCreated(
	ctx context.Context,
	snapshotID string,
	checkpointID string,
	createdAt time.Time,
	snapshotSize uint64,
	snapshotStorageSize uint64,
) error {

	args := s.Called(
		ctx,
		snapshotID,
		checkpointID,
		createdAt,
		snapshotSize,
		snapshotStorageSize,
	)
	return args.Error(0)
}

func (s *StorageMock) GetSnapshotMeta(
	ctx context.Context,
	snapshotID string,
) (*resources.SnapshotMeta, error) {

	args := s.Called(ctx, snapshotID)
	return args.Get(0).(*resources.SnapshotMeta), args.Error(1)
}

func (s *StorageMock) DeleteSnapshot(
	ctx context.Context,
	snapshotID string,
	taskID string,
	deletingAt time.Time,
) (*resources.SnapshotMeta, error) {

	args := s.Called(ctx, snapshotID, taskID, deletingAt)
	return args.Get(0).(*resources.SnapshotMeta), args.Error(1)
}

func (s *StorageMock) SnapshotDeleted(
	ctx context.Context,
	snapshotID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, snapshotID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedSnapshots(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

func (s *StorageMock) LockSnapshot(
	ctx context.Context,
	snapshotID string,
	lockTaskID string,
) (bool, error) {

	args := s.Called(ctx, snapshotID, lockTaskID)
	return args.Bool(0), args.Error(1)
}

func (s *StorageMock) UnlockSnapshot(
	ctx context.Context,
	snapshotID string,
	lockTaskID string,
) error {

	args := s.Called(ctx, snapshotID, lockTaskID)
	return args.Error(0)
}

func (s *StorageMock) ListSnapshots(
	ctx context.Context,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	args := s.Called(ctx, folderID, creatingBefore)
	return args.Get(0).([]string), args.Error(1)
}

func (s *StorageMock) EnqueueImageBackup(
	ctx context.Context,
	imageID string,
	backupID string,
) error {

	args := s.Called(ctx, imageID, backupID)
	return args.Error(0)
}

func (s *StorageMock) EnqueueSnapshotBackup(
	ctx context.Context,
	snapshotID string,
	backupID string,
) error {

	args := s.Called(ctx, snapshotID, backupID)
	return args.Error(0)
}

func (s *StorageMock) ListSnapshotsToBackup(
	ctx context.Context,
	limit int,
) ([]resources.SnapshotBackupRequest, error) {

	args := s.Called(ctx, limit)
	return args.Get(0).([]resources.SnapshotBackupRequest), args.Error(1)
}

func (s *StorageMock) SnapshotBackupScheduled(
	ctx context.Context,
	snapshotID string,
	backupID string,
	taskID string,
) (time.Time, error) {

	args := s.Called(ctx, snapshotID, backupID, taskID)
	return args.Get(0).(time.Time), args.Error(1)
}

func (s *StorageMock) ListScheduledSnapshotBackups(
	ctx context.Context,
	limit int,
) ([]resources.ScheduledSnapshotBackup, error) {

	args := s.Called(ctx, limit)
	return args.Get(0).([]resources.ScheduledSnapshotBackup), args.Error(1)
}

func (s *StorageMock) GetSnapshotBackupQueueStats(
	ctx context.Context,
) (resources.SnapshotBackupQueueStats, error) {

	args := s.Called(ctx)
	return args.Get(0).(resources.SnapshotBackupQueueStats), args.Error(1)
}

func (s *StorageMock) RemoveSnapshotFromBackupQueue(
	ctx context.Context,
	snapshotID string,
	backupID string,
) error {

	args := s.Called(ctx, snapshotID, backupID)
	return args.Error(0)
}

func (s *StorageMock) SnapshotBackupCompleted(
	ctx context.Context,
	snapshotID string,
) error {

	args := s.Called(ctx, snapshotID)
	return args.Error(0)
}

func (s *StorageMock) GetSnapshotBackupDeleteQueue(
	ctx context.Context,
	limit int,
) ([]string, error) {

	args := s.Called(ctx, limit)
	return args.Get(0).([]string), args.Error(1)
}

func (s *StorageMock) SnapshotBackupDeletionsCompleted(
	ctx context.Context,
	snapshotIDs []string,
) error {

	args := s.Called(ctx, snapshotIDs)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func (s *StorageMock) CreateFilesystem(
	ctx context.Context,
	filesystem resources.FilesystemMeta,
) (*resources.FilesystemMeta, error) {

	args := s.Called(ctx, filesystem)
	return args.Get(0).(*resources.FilesystemMeta), args.Error(1)
}

func (s *StorageMock) SetExternalFilesystemStorageClusterName(
	ctx context.Context,
	filesystemID string,
	clusterName string,
) error {

	args := s.Called(ctx, filesystemID, clusterName)
	return args.Error(0)
}

func (s *StorageMock) FilesystemCreated(
	ctx context.Context,
	filesystem resources.FilesystemMeta,
) error {

	args := s.Called(ctx, filesystem)
	return args.Error(0)
}

func (s *StorageMock) GetFilesystemMeta(
	ctx context.Context,
	filesystemID string,
) (*resources.FilesystemMeta, error) {

	args := s.Called(ctx, filesystemID)
	return args.Get(0).(*resources.FilesystemMeta), args.Error(1)
}

func (s *StorageMock) DeleteFilesystem(
	ctx context.Context,
	filesystemID string,
	taskID string,
	deletingAt time.Time,
) (*resources.FilesystemMeta, error) {

	args := s.Called(ctx, filesystemID, taskID, deletingAt)
	return args.Get(0).(*resources.FilesystemMeta), args.Error(1)
}

func (s *StorageMock) FilesystemDeleted(
	ctx context.Context,
	filesystemID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, filesystemID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedFilesystems(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

func (s *StorageMock) ListFilesystems(
	ctx context.Context,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	args := s.Called(ctx, folderID, creatingBefore)
	return args.Get(0).([]string), args.Error(1)
}

////////////////////////////////////////////////////////////////////////////////

func (s *StorageMock) CreateFilesystemSnapshot(
	ctx context.Context,
	snapshot resources.FilesystemSnapshotMeta,
) (*resources.FilesystemSnapshotMeta, error) {

	args := s.Called(ctx, snapshot)
	return args.Get(0).(*resources.FilesystemSnapshotMeta), args.Error(1)
}

func (s *StorageMock) FilesystemSnapshotCreated(
	ctx context.Context,
	snapshotID string,
	createdAt time.Time,
	snapshotSize uint64,
	snapshotStorageSize uint64,
) error {

	args := s.Called(
		ctx,
		snapshotID,
		createdAt,
		snapshotSize,
		snapshotStorageSize,
	)
	return args.Error(0)
}

func (s *StorageMock) GetFilesystemSnapshotMeta(
	ctx context.Context,
	snapshotID string,
) (*resources.FilesystemSnapshotMeta, error) {

	args := s.Called(ctx, snapshotID)
	return args.Get(0).(*resources.FilesystemSnapshotMeta), args.Error(1)
}

func (s *StorageMock) DeleteFilesystemSnapshot(
	ctx context.Context,
	snapshotID string,
	taskID string,
	deletingAt time.Time,
) (*resources.FilesystemSnapshotMeta, error) {

	args := s.Called(ctx, snapshotID, taskID, deletingAt)
	return args.Get(0).(*resources.FilesystemSnapshotMeta), args.Error(1)
}

func (s *StorageMock) FilesystemSnapshotDeleted(
	ctx context.Context,
	snapshotID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, snapshotID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedFilesystemSnapshots(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

func (s *StorageMock) ListFilesystemSnapshots(
	ctx context.Context,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	args := s.Called(ctx, folderID, creatingBefore)
	return args.Get(0).([]string), args.Error(1)
}

////////////////////////////////////////////////////////////////////////////////

func (s *StorageMock) CreateFilesystemQuota(
	ctx context.Context,
	quota resources.FilesystemQuotaMeta,
) (*resources.FilesystemQuotaMeta, error) {

	args := s.Called(ctx, quota)
	return args.Get(0).(*resources.FilesystemQuotaMeta), args.Error(1)
}

func (s *StorageMock) FilesystemQuotaCreated(
	ctx context.Context,
	quota resources.FilesystemQuotaMeta,
) error {

	args := s.Called(ctx, quota)
	return args.Error(0)
}

func (s *StorageMock) DeleteFilesystemQuota(
	ctx context.Context,
	filesystemID string,
	quotaID string,
	taskID string,
	deletingAt time.Time,
) (*resources.FilesystemQuotaMeta, error) {

	args := s.Called(ctx, filesystemID, quotaID, taskID, deletingAt)
	return args.Get(0).(*resources.FilesystemQuotaMeta), args.Error(1)
}

func (s *StorageMock) FilesystemQuotaDeleted(
	ctx context.Context,
	filesystemID string,
	quotaID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, filesystemID, quotaID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedFilesystemQuotas(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func (s *StorageMock) CreatePlacementGroup(
	ctx context.Context,
	placementGroup resources.PlacementGroupMeta,
) (*resources.PlacementGroupMeta, error) {

	args := s.Called(ctx, placementGroup)
	return args.Get(0).(*resources.PlacementGroupMeta), args.Error(1)
}

func (s *StorageMock) PlacementGroupCreated(
	ctx context.Context,
	placementGroup resources.PlacementGroupMeta,
) error {

	args := s.Called(ctx, placementGroup)
	return args.Error(0)
}

func (s *StorageMock) GetPlacementGroupMeta(
	ctx context.Context,
	placementGroupID string,
) (*resources.PlacementGroupMeta, error) {

	args := s.Called(ctx, placementGroupID)
	return args.Get(0).(*resources.PlacementGroupMeta), args.Error(1)
}

func (s *StorageMock) CheckPlacementGroupReady(
	ctx context.Context,
	placementGroupID string,
) (*resources.PlacementGroupMeta, error) {

	args := s.Called(ctx, placementGroupID)
	return args.Get(0).(*resources.PlacementGroupMeta), args.Error(1)
}

func (s *StorageMock) DeletePlacementGroup(
	ctx context.Context,
	placementGroupID string,
	taskID string,
	deletingAt time.Time,
) (*resources.PlacementGroupMeta, error) {

	args := s.Called(ctx, placementGroupID, taskID, deletingAt)
	return args.Get(0).(*resources.PlacementGroupMeta), args.Error(1)
}

func (s *StorageMock) PlacementGroupDeleted(
	ctx context.Context,
	placementGroupID string,
	deletedAt time.Time,
) error {

	args := s.Called(ctx, placementGroupID, deletedAt)
	return args.Error(0)
}

func (s *StorageMock) ClearDeletedPlacementGroups(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	args := s.Called(ctx, deletedBefore, limit)
	return args.Error(0)
}

func (s *StorageMock) ListPlacementGroups(
	ctx context.Context,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	args := s.Called(ctx, folderID, creatingBefore)
	return args.Get(0).([]string), args.Error(1)
}

func (s *StorageMock) IncrementFillGeneration(
	ctx context.Context,
	diskID string,
	lockTaskID string,
) (uint64, error) {

	args := s.Called(ctx, diskID, lockTaskID)
	return args.Get(0).(uint64), args.Error(1)
}

func (s *StorageMock) DiskScanned(
	ctx context.Context,
	diskID string,
	scannedAt time.Time,
	foundBrokenBlobs bool,
) error {

	args := s.Called(ctx, diskID, scannedAt, foundBrokenBlobs)
	return args.Error(0)
}

func (s *StorageMock) DiskRelocated(
	ctx context.Context,
	tx *persistence.Transaction,
	diskID string,
	srcZoneID string,
	dstZoneID string,
	lockTaskID string,
) error {

	args := s.Called(ctx, tx, diskID, srcZoneID, dstZoneID, lockTaskID)
	return args.Error(0)
}

////////////////////////////////////////////////////////////////////////////////

func NewStorageMock() *StorageMock {
	return &StorageMock{}
}

////////////////////////////////////////////////////////////////////////////////

// Ensure that StorageMock implements resources.Storage.
func assertStorageMockIsStorage(arg *StorageMock) resources.Storage {
	return arg
}

func (s *StorageMock) LockDisk(
	ctx context.Context,
	tx *persistence.Transaction,
	params resources.LockDiskParams,
) (*resources.DiskMeta, error) {

	args := s.Called(ctx, tx, params)
	meta, _ := args.Get(0).(*resources.DiskMeta)
	return meta, args.Error(1)
}

func (s *StorageMock) UnlockDisk(
	ctx context.Context,
	tx *persistence.Transaction,
	diskID string,
	taskID string,
) error {

	return s.Called(ctx, tx, diskID, taskID).Error(0)
}

func (s *StorageMock) FinishDiskTransfer(
	ctx context.Context,
	tx *persistence.Transaction,
	params resources.FinishDiskTransferParams,
) error {

	return s.Called(ctx, tx, params).Error(0)
}
