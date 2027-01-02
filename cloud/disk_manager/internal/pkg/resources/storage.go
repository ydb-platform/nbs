package resources

import (
	"context"
	"time"

	"github.com/golang/protobuf/proto"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// LockDiskParams identifies the disk and the task requesting exclusive access.
type LockDiskParams struct {
	DiskID string
	TaskID string
}

type FinishDiskTransferParams struct {
	DiskID       string
	SourceCellID string
	TargetCellID string
	// Identifies the disk instance observed when the transfer started.
	CreateTaskID string
	// Identifies the transfer task that holds the disk lock.
	TaskID string
}

type DiskMeta struct {
	ID                      string `json:"id"`
	ZoneID                  string `json:"zone_id"`
	SrcImageID              string `json:"src_image_id"`
	SrcSnapshotID           string `json:"src_snapshot_id"`
	BlocksCount             uint64 `json:"blocks_count"`
	BlockSize               uint32 `json:"block_size"`
	Kind                    string `json:"kind"`
	CloudID                 string `json:"cloud_id"`
	FolderID                string `json:"folder_id"`
	PlacementGroupID        string `json:"placement_group_id"`
	PlacementPartitionIndex string `json:"placement_partition_index"`

	CreateRequest proto.Message `json:"create_request"`
	// Serialized create request read from YDB; its protobuf type depends on
	// whether the disk was created empty, from an image, or from a snapshot.
	CreateRequestData []byte    `json:"-"`
	CreateTaskID      string    `json:"create_task_id"`
	CreatingAt        time.Time `json:"creating_at"`
	CreatedAt         time.Time `json:"created_at"`
	CreatedBy         string    `json:"created_by"`
	DeleteTaskID      string    `json:"delete_task_id"`

	ScannedAt            time.Time `json:"scanned_at"`
	ScanFoundBrokenBlobs bool      `json:"scan_found_broken_blobs"`

	FillGeneration uint64 `json:"fill_generation"`

	// LockTaskID identifies the task holding exclusive disk access.
	LockTaskID string `json:"lock_task_id"`
}

type ImageMeta struct {
	ID                string                `json:"id"`
	FolderID          string                `json:"folder_id"`
	SrcDiskID         string                `json:"src_disk_id"`
	CheckpointID      string                `json:"checkpoint_id"`
	SrcImageID        string                `json:"src_image_id"`
	SrcSnapshotID     string                `json:"src_snapshot_id"`
	CreateRequest     proto.Message         `json:"create_request"`
	CreateTaskID      string                `json:"create_task_id"`
	CreatingAt        time.Time             `json:"creating_at"`
	CreatedBy         string                `json:"created_by"`
	DeleteTaskID      string                `json:"delete_task_id"`
	UseDataplaneTasks bool                  `json:"use_dataplane_tasks"` // legacy
	Size              uint64                `json:"size"`
	StorageSize       uint64                `json:"storage_size"`
	Encryption        *types.EncryptionDesc `json:"encryption"`
	Ready             bool                  `json:"ready"`
	// A backup of the image completed; a deleting image is never marked.
	BackupCompleted bool `json:"backup_completed"`
}

type SnapshotMeta struct {
	// Preserved with the snapshot even after the source disk is deleted.
	BlockSize         uint32                `json:"block_size"`
	ID                string                `json:"id"`
	FolderID          string                `json:"folder_id"`
	Disk              *types.Disk           `json:"disk"`
	CheckpointID      string                `json:"checkpoint_id"`
	CreateRequest     proto.Message         `json:"create_request"`
	CreateTaskID      string                `json:"create_task_id"`
	CreatingAt        time.Time             `json:"creating_at"`
	CreatedBy         string                `json:"created_by"`
	DeleteTaskID      string                `json:"delete_task_id"`
	UseDataplaneTasks bool                  `json:"use_dataplane_tasks"` // legacy
	Size              uint64                `json:"size"`
	StorageSize       uint64                `json:"storage_size"`
	Encryption        *types.EncryptionDesc `json:"encryption"`
	Ready             bool                  `json:"ready"`
	BackupCompleted   bool                  `json:"backup_completed"`
	// Set at creation: decides whether the snapshot is backed up when it
	// becomes ready.
	Durability types.SnapshotDurability `json:"durability"`
}

type FilesystemMeta struct {
	ID            string        `json:"id"`
	ZoneID        string        `json:"zone_id"`
	SrcSnapshotID string        `json:"src_snapshot_id"`
	BlocksCount   uint64        `json:"blocks_count"`
	BlockSize     uint32        `json:"block_size"`
	Kind          string        `json:"kind"`
	CloudID       string        `json:"cloud_id"`
	FolderID      string        `json:"folder_id"`
	CreateRequest proto.Message `json:"create_request"`
	CreateTaskID  string        `json:"create_task_id"`
	CreatingAt    time.Time     `json:"creating_at"`
	CreatedAt     time.Time     `json:"created_at"`
	CreatedBy     string        `json:"created_by"`
	DeleteTaskID  string        `json:"delete_task_id"`

	IsExternal                 bool   `json:"is_external"`
	ExternalStorageClusterName string `json:"external_storage_cluster_name"`
}

type FilesystemQuotaMeta struct {
	FilesystemID  string        `json:"filesystem_id"`
	QuotaID       string        `json:"quota_id"`
	MaxBytes      uint64        `json:"max_bytes"`
	MaxNodes      uint64        `json:"max_nodes"`
	CreateRequest proto.Message `json:"create_request"`
	CreateTaskID  string        `json:"create_task_id"`
	CreatingAt    time.Time     `json:"creating_at"`
	CreatedAt     time.Time     `json:"created_at"`
	CreatedBy     string        `json:"created_by"`
	DeleteTaskID  string        `json:"delete_task_id"`
}

type FilesystemSnapshotMeta struct {
	ID            string            `json:"id"`
	FolderID      string            `json:"folder_id"`
	Filesystem    *types.Filesystem `json:"filesystem"`
	CreateRequest proto.Message     `json:"create_request"`
	CreateTaskID  string            `json:"create_task_id"`
	CreatingAt    time.Time         `json:"creating_at"`
	DeleteTaskID  string            `json:"delete_task_id"`
	Size          uint64            `json:"size"`
	StorageSize   uint64            `json:"storage_size"`
	Ready         bool              `json:"ready"`
}

type PlacementGroupMeta struct {
	ID                      string                  `json:"id"`
	ZoneID                  string                  `json:"zone_id"`
	PlacementStrategy       types.PlacementStrategy `json:"placement_strategy"`
	PlacementPartitionCount uint32                  `json:"placement_partition_count"`
	CreateRequest           proto.Message           `json:"create_request"`
	CreateTaskID            string                  `json:"create_task_id"`
	CreatingAt              time.Time               `json:"creating_at"`
	CreatedAt               time.Time               `json:"created_at"`
	CreatedBy               string                  `json:"created_by"`
	DeleteTaskID            string                  `json:"delete_task_id"`
}

type SnapshotBackupRequest struct {
	SnapshotID string
	BackupID   string
}

type ImageBackupRequest struct {
	ImageID  string
	BackupID string
}

type ImageBackupQueueStats struct {
	// Attempts waiting for a free slot.
	Queued uint64
	// Attempts whose task is scheduled.
	Scheduled uint64
}

type ScheduledImageBackup struct {
	ImageID  string
	BackupID string
	TaskID   string
}

// A queued backup attempt whose snapshots.BackupSnapshot task is scheduled.
type ScheduledSnapshotBackup struct {
	SnapshotID string
	BackupID   string
	TaskID     string
}

type SnapshotBackupQueueStats struct {
	// Attempts waiting for a free slot.
	Queued uint64
	// Attempts whose task is scheduled.
	Scheduled uint64
}

type Storage interface {
	// Returns disk if action has been accepted by storage and nil otherwise.
	CreateDisk(ctx context.Context, disk DiskMeta) (*DiskMeta, error)

	DiskCreated(ctx context.Context, disk DiskMeta) error

	GetDiskMeta(ctx context.Context, diskID string) (*DiskMeta, error)

	// Returns IDs of requested disks whose status is not deleted.
	// IDs are expected to be unique.
	GetExistingDiskIDs(ctx context.Context, ids []string) ([]string, error)

	// Returns disk if action has been accepted by storage and nil otherwise.
	DeleteDisk(
		ctx context.Context,
		diskID string,
		taskID string,
		deletingAt time.Time,
	) (*DiskMeta, error)

	DiskDeleted(ctx context.Context, diskID string, deletedAt time.Time) error

	ClearDeletedDisks(ctx context.Context, deletedBefore time.Time, limit int) error

	// Lists all existing disk ids in specified |folderID|.
	// Lists all existing disk ids if |folderID| is not set.
	ListDisks(
		ctx context.Context,
		folderID string,
		creatingBefore time.Time,
	) ([]string, error)

	// Returns image if action has been accepted by storage and nil otherwise.
	CreateImage(ctx context.Context, image ImageMeta) (ImageMeta, error)

	ImageCreated(
		ctx context.Context,
		imageID string,
		checkpointID string,
		createdAt time.Time,
		imageSize uint64,
		imageStorageSize uint64,
	) error

	GetImageMeta(ctx context.Context, imageID string) (*ImageMeta, error)

	// Returns image if action has been accepted by storage and nil otherwise.
	DeleteImage(
		ctx context.Context,
		imageID string,
		taskID string,
		deletingAt time.Time,
	) (*ImageMeta, error)

	ImageDeleted(ctx context.Context, imageID string, deletedAt time.Time) error

	ClearDeletedImages(ctx context.Context, deletedBefore time.Time, limit int) error

	// Lists all existing image ids in specified |folderID|.
	// Lists all existing image ids if |folderID| is not set.
	ListImages(
		ctx context.Context,
		folderID string,
		creatingBefore time.Time,
	) ([]string, error)

	// Returns queued attempts that have no task yet, oldest first.
	ListImagesToBackup(
		ctx context.Context,
		limit int,
	) ([]ImageBackupRequest, error)

	// Queues a ready image of any folder for backup as attempt backupID. A
	// request for a backed up image does nothing, a request while an attempt
	// is queued or running joins it, a request after it failed or was
	// cancelled starts a new one.
	EnqueueImageBackup(
		ctx context.Context,
		imageID string,
		backupID string,
	) error

	// Records the task of a queued attempt. Returns when the attempt was
	// queued; zero if it left the queue or was queued before the time was
	// recorded.
	ImageBackupScheduled(
		ctx context.Context,
		imageID string,
		backupID string,
		taskID string,
	) (time.Time, error)

	ListScheduledImageBackups(
		ctx context.Context,
		limit int,
	) ([]ScheduledImageBackup, error)

	// Removes the queue row of this attempt only. Does not mark the image as
	// backed up.
	RemoveImageFromBackupQueue(
		ctx context.Context,
		imageID string,
		backupID string,
	) error

	// Marks a ready image as backed up. A deleting image is not marked.
	ImageBackupCompleted(ctx context.Context, imageID string) error

	GetImageBackupQueueStats(ctx context.Context) (ImageBackupQueueStats, error)

	GetImageBackupDeleteQueue(ctx context.Context, limit int) ([]string, error)

	ImageBackupDeletionsCompleted(ctx context.Context, imageIDs []string) error

	// Returns snapshot if action has been accepted by storage and nil otherwise.
	CreateSnapshot(ctx context.Context, snapshot SnapshotMeta) (SnapshotMeta, error)

	SnapshotCreated(
		ctx context.Context,
		snapshotID string,
		checkpointID string,
		createdAt time.Time,
		snapshotSize uint64,
		snapshotStorageSize uint64,
	) error

	GetSnapshotMeta(ctx context.Context, snapshotID string) (*SnapshotMeta, error)

	// Returns snapshot if action has been accepted by storage and nil otherwise.
	DeleteSnapshot(
		ctx context.Context,
		snapshotID string,
		taskID string,
		deletingAt time.Time,
	) (*SnapshotMeta, error)

	SnapshotDeleted(ctx context.Context, snapshotID string, deletedAt time.Time) error

	ClearDeletedSnapshots(ctx context.Context, deletedBefore time.Time, limit int) error

	// Lists all existing snapshot ids in specified |folderID|.
	// Lists all existing snapshot ids if |folderID| is not set.
	ListSnapshots(
		ctx context.Context,
		folderID string,
		creatingBefore time.Time,
	) ([]string, error)

	EnqueueSnapshotBackup(
		ctx context.Context,
		snapshotID string,
		backupID string,
	) error

	// Returns queued attempts that have no task yet, oldest first.
	ListSnapshotsToBackup(
		ctx context.Context,
		limit int,
	) ([]SnapshotBackupRequest, error)

	// Records the task of a queued attempt. Returns when the attempt was
	// queued; zero if it left the queue or was queued before the time was
	// recorded.
	SnapshotBackupScheduled(
		ctx context.Context,
		snapshotID string,
		backupID string,
		taskID string,
	) (time.Time, error)

	ListScheduledSnapshotBackups(
		ctx context.Context,
		limit int,
	) ([]ScheduledSnapshotBackup, error)

	GetSnapshotBackupQueueStats(
		ctx context.Context,
	) (SnapshotBackupQueueStats, error)

	// Removes the queue row of this attempt only. Does not mark the snapshot
	// as backed up.
	RemoveSnapshotFromBackupQueue(
		ctx context.Context,
		snapshotID string,
		backupID string,
	) error

	// Marks a ready snapshot as backed up. A deleting snapshot is not marked.
	SnapshotBackupCompleted(ctx context.Context, snapshotID string) error

	GetSnapshotBackupDeleteQueue(
		ctx context.Context,
		limit int,
	) ([]string, error)

	SnapshotBackupDeletionsCompleted(
		ctx context.Context,
		snapshotIDs []string,
	) error

	// Returns filesystem if action has been accepted by storage and nil otherwise.
	CreateFilesystem(ctx context.Context, filesystem FilesystemMeta) (*FilesystemMeta, error)

	SetExternalFilesystemStorageClusterName(
		ctx context.Context,
		filesystemID string,
		clusterName string,
	) error

	FilesystemCreated(ctx context.Context, filesystem FilesystemMeta) error

	GetFilesystemMeta(ctx context.Context, filesystemID string) (*FilesystemMeta, error)

	// Returns filesystem if action has been accepted by storage and nil otherwise.
	DeleteFilesystem(
		ctx context.Context,
		filesystemID string,
		taskID string,
		deletingAt time.Time,
	) (*FilesystemMeta, error)

	FilesystemDeleted(ctx context.Context, filesystemID string, deletedAt time.Time) error

	ClearDeletedFilesystems(ctx context.Context, deletedBefore time.Time, limit int) error

	// Lists all existing filesystem ids in specified |folderID|.
	// Lists all existing filesystem ids if |folderID| is not set.
	ListFilesystems(
		ctx context.Context,
		folderID string,
		creatingBefore time.Time,
	) ([]string, error)

	// Returns quota if action has been accepted by storage and nil otherwise.
	CreateFilesystemQuota(
		ctx context.Context,
		quota FilesystemQuotaMeta,
	) (*FilesystemQuotaMeta, error)

	FilesystemQuotaCreated(ctx context.Context, quota FilesystemQuotaMeta) error

	// A missing quota is marked as deleting too.
	DeleteFilesystemQuota(
		ctx context.Context,
		filesystemID string,
		quotaID string,
		taskID string,
		deletingAt time.Time,
	) (*FilesystemQuotaMeta, error)

	FilesystemQuotaDeleted(
		ctx context.Context,
		filesystemID string,
		quotaID string,
		deletedAt time.Time,
	) error

	ClearDeletedFilesystemQuotas(
		ctx context.Context,
		deletedBefore time.Time,
		limit int,
	) error

	// Returns FilesystemSnapshot if action has been accepted by storage and nil otherwise.
	CreateFilesystemSnapshot(
		ctx context.Context,
		snapshot FilesystemSnapshotMeta,
	) (*FilesystemSnapshotMeta, error)

	FilesystemSnapshotCreated(
		ctx context.Context,
		snapshotID string,
		createdAt time.Time,
		snapshotSize uint64,
		snapshotStorageSize uint64,
	) error

	GetFilesystemSnapshotMeta(ctx context.Context, snapshotID string) (*FilesystemSnapshotMeta, error)

	// Returns FilesystemSnapshot if action has been accepted by storage and nil otherwise.
	DeleteFilesystemSnapshot(
		ctx context.Context,
		snapshotID string,
		taskID string,
		deletingAt time.Time,
	) (*FilesystemSnapshotMeta, error)

	FilesystemSnapshotDeleted(
		ctx context.Context,
		snapshotID string,
		deletedAt time.Time,
	) error

	ClearDeletedFilesystemSnapshots(
		ctx context.Context,
		deletedBefore time.Time,
		limit int,
	) error

	// Lists all existing filesystem snapshot ids in specified |folderID|.
	// Lists all existing filesystem snapshot ids if |folderID| is not set.
	ListFilesystemSnapshots(
		ctx context.Context,
		folderID string,
		creatingBefore time.Time,
	) ([]string, error)

	// Returns placementGroup if action has been accepted by storage and nil otherwise.
	CreatePlacementGroup(ctx context.Context, placementGroup PlacementGroupMeta) (*PlacementGroupMeta, error)

	PlacementGroupCreated(ctx context.Context, placementGroup PlacementGroupMeta) error

	GetPlacementGroupMeta(ctx context.Context, placementGroupID string) (*PlacementGroupMeta, error)

	CheckPlacementGroupReady(ctx context.Context, placementGroupID string) (*PlacementGroupMeta, error)

	// Returns placementGroup if action has been accepted by storage and nil otherwise.
	DeletePlacementGroup(
		ctx context.Context,
		placementGroupID string,
		taskID string,
		deletingAt time.Time,
	) (*PlacementGroupMeta, error)

	PlacementGroupDeleted(ctx context.Context, placementGroupID string, deletedAt time.Time) error

	ClearDeletedPlacementGroups(ctx context.Context, deletedBefore time.Time, limit int) error

	// Lists all existing placement group ids in specified |folderID|.
	// Lists all existing placement group ids if |folderID| is not set.
	ListPlacementGroups(
		ctx context.Context,
		folderID string,
		creatingBefore time.Time,
	) ([]string, error)

	// A nonempty lockTaskID identifies the parent migration task that owns
	// the disk lock. Validate ownership against this ID, not a cleanup ID.
	// An empty ID skips validation for tasks whose saved request has
	// PreventConcurrentDiskModifications=false, including an absent field.
	IncrementFillGeneration(
		ctx context.Context,
		diskID string,
		lockTaskID string,
	) (uint64, error)

	DiskScanned(
		ctx context.Context,
		diskID string,
		scannedAt time.Time,
		foundBrokenBlobs bool,
	) error

	// A nonempty lockTaskID identifies the parent migration task that owns
	// the disk lock. Validate ownership against this ID, not a cleanup ID.
	// An empty ID skips validation for tasks whose saved request has
	// PreventConcurrentDiskModifications=false, including an absent field.
	DiskRelocated(
		ctx context.Context,
		tx *persistence.Transaction,
		diskID string,
		srcZoneID string,
		dstZoneID string,
		lockTaskID string,
	) error

	// LockDisk acquires exclusive access for the given task on a Ready disk.
	// Repeating a request with the same task ID is idempotent.
	// Another task cannot acquire the lock until its owner releases it.
	// Use the transaction from SaveStateWithPreparation so acquisition and task
	// generation validation commit atomically.
	LockDisk(
		ctx context.Context,
		tx *persistence.Transaction,
		params LockDiskParams,
	) (*DiskMeta, error)

	// UnlockDisk releases only this task's exclusive ownership.
	// It is idempotent and never releases another task's lock.
	// Use a task-state transaction to validate the execution generation.
	// Commit successful task completion and release in the same transaction.
	UnlockDisk(
		ctx context.Context,
		tx *persistence.Transaction,
		diskID string,
		taskID string,
	) error

	// Call FinishDiskTransfer from FinishWithPreparation to commit the new
	// cell and release the lock together with task completion. A same-cell
	// transfer keeps the current cell and only releases the lock.
	// A missing or foreign lock interrupts execution without changing the disk.
	FinishDiskTransfer(
		ctx context.Context,
		tx *persistence.Transaction,
		params FinishDiskTransferParams,
	) error
}
