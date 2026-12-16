package backup

import (
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

type SnapshotMeta struct {
	BlockSize         uint32    `json:"block_size,omitempty"`
	ID                string    `json:"id"`
	FolderID          string    `json:"folder_id"`
	ZoneID            string    `json:"zone_id"`
	DiskID            string    `json:"disk_id"`
	CheckpointID      string    `json:"checkpoint_id"`
	CreateTaskID      string    `json:"create_task_id"`
	CreatingAt        time.Time `json:"creating_at"`
	CreatedBy         string    `json:"created_by"`
	Size              uint64    `json:"size"`
	StorageSize       uint64    `json:"storage_size"`
	EncryptionMode    uint32    `json:"encryption_mode"`
	EncryptionKeyHash []byte    `json:"encryption_keyhash"`
}

func NewSnapshotMeta(meta resources.SnapshotMeta) (SnapshotMeta, error) {
	encryptionMode, keyHash, err := resources.GetEncryptionModeAndKeyHash(
		meta.Encryption,
	)
	if err != nil {
		return SnapshotMeta{}, err
	}

	var zoneID, diskID string
	if meta.Disk != nil {
		zoneID = meta.Disk.ZoneId
		diskID = meta.Disk.DiskId
	}

	return SnapshotMeta{
		BlockSize:         meta.BlockSize,
		ID:                meta.ID,
		FolderID:          meta.FolderID,
		ZoneID:            zoneID,
		DiskID:            diskID,
		CheckpointID:      meta.CheckpointID,
		CreateTaskID:      meta.CreateTaskID,
		CreatingAt:        meta.CreatingAt.UTC(),
		CreatedBy:         meta.CreatedBy,
		Size:              meta.Size,
		StorageSize:       meta.StorageSize,
		EncryptionMode:    uint32(encryptionMode),
		EncryptionKeyHash: keyHash,
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

type ImageMeta struct {
	ID                string    `json:"id"`
	FolderID          string    `json:"folder_id"`
	SrcDiskID         string    `json:"src_disk_id"`
	CheckpointID      string    `json:"checkpoint_id"`
	SrcImageID        string    `json:"src_image_id"`
	SrcSnapshotID     string    `json:"src_snapshot_id"`
	CreateTaskID      string    `json:"create_task_id"`
	CreatingAt        time.Time `json:"creating_at"`
	CreatedBy         string    `json:"created_by"`
	Size              uint64    `json:"size"`
	StorageSize       uint64    `json:"storage_size"`
	EncryptionMode    uint32    `json:"encryption_mode"`
	EncryptionKeyHash []byte    `json:"encryption_keyhash"`
}

func NewImageMeta(meta resources.ImageMeta) (ImageMeta, error) {
	encryptionMode, keyHash, err := resources.GetEncryptionModeAndKeyHash(
		meta.Encryption,
	)
	if err != nil {
		return ImageMeta{}, err
	}

	return ImageMeta{
		ID:                meta.ID,
		FolderID:          meta.FolderID,
		SrcDiskID:         meta.SrcDiskID,
		CheckpointID:      meta.CheckpointID,
		SrcImageID:        meta.SrcImageID,
		SrcSnapshotID:     meta.SrcSnapshotID,
		CreateTaskID:      meta.CreateTaskID,
		CreatingAt:        meta.CreatingAt.UTC(),
		CreatedBy:         meta.CreatedBy,
		Size:              meta.Size,
		StorageSize:       meta.StorageSize,
		EncryptionMode:    uint32(encryptionMode),
		EncryptionKeyHash: keyHash,
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

// Backup metadata contains only completed resources. Fields absent from the
// backup, such as the original create request, cannot be reconstructed.
func (m ImageMeta) ToImageMeta() resources.ImageMeta {
	return resources.ImageMeta{
		ID:                m.ID,
		FolderID:          m.FolderID,
		SrcDiskID:         m.SrcDiskID,
		CheckpointID:      m.CheckpointID,
		SrcImageID:        m.SrcImageID,
		SrcSnapshotID:     m.SrcSnapshotID,
		CreateTaskID:      m.CreateTaskID,
		CreatingAt:        m.CreatingAt,
		CreatedBy:         m.CreatedBy,
		UseDataplaneTasks: true,
		Size:              m.Size,
		StorageSize:       m.StorageSize,
		Encryption: restoredEncryption(
			m.EncryptionMode, m.EncryptionKeyHash,
		),
		Ready:           true,
		BackupCompleted: true,
	}
}

func (m SnapshotMeta) ToSnapshotMeta() resources.SnapshotMeta {
	return resources.SnapshotMeta{
		BlockSize:         m.BlockSize,
		ID:                m.ID,
		FolderID:          m.FolderID,
		Disk:              &types.Disk{ZoneId: m.ZoneID, DiskId: m.DiskID},
		CheckpointID:      m.CheckpointID,
		CreateTaskID:      m.CreateTaskID,
		CreatingAt:        m.CreatingAt,
		CreatedBy:         m.CreatedBy,
		UseDataplaneTasks: true,
		Size:              m.Size,
		StorageSize:       m.StorageSize,
		Encryption: restoredEncryption(
			m.EncryptionMode, m.EncryptionKeyHash,
		),
		Ready:           true,
		BackupCompleted: true,
	}
}

func restoredEncryption(mode uint32, keyHash []byte) *types.EncryptionDesc {
	return &types.EncryptionDesc{
		Mode: types.EncryptionMode(mode),
		Key:  &types.EncryptionDesc_KeyHash{KeyHash: keyHash},
	}
}
