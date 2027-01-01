package disks

import (
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

func TestCreateDiskPassesBackupSourceMetadata(t *testing.T) {
	for _, sourceKind := range []dataplane_protos.BackupSourceKind{
		dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE,
	} {
		t.Run(sourceKind.String(), func(t *testing.T) {
			f := newCreateDiskDisabledZonesTest(t)
			f.params.FolderId = "destination-folder"
			f.params.EncryptionDesc = &types.EncryptionDesc{
				Mode: types.EncryptionMode_ENCRYPTION_AES_XTS,
			}

			encryption := &types.EncryptionDesc{
				Mode: types.EncryptionMode_ENCRYPTION_AES_XTS,
				Key:  &types.EncryptionDesc_KeyHash{KeyHash: []byte("source-key")},
			}

			taskType := "disks.CreateDiskFromImage"
			sourceID := "image"
			sourceDiskID := ""
			if sourceKind ==
				dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT {
				taskType = "disks.CreateDiskFromSnapshot"
				sourceID = "snapshot"
				sourceDiskID = "original-disk"
				f.storage.On(
					"GetSnapshotMeta",
					f.ctx,
					sourceID,
				).Return(
					&resources.SnapshotMeta{
						ID:         sourceID,
						FolderID:   "source-folder",
						Disk:       &types.Disk{DiskId: sourceDiskID},
						Encryption: encryption,
					},
					nil,
				).Once()
			} else {
				f.storage.On("GetImageMeta", f.ctx, sourceID).Return(&resources.ImageMeta{
					ID: sourceID, FolderID: "source-folder", Encryption: encryption,
				}, nil,
				).Once()
			}

			task := f.newTask(taskType, nil, nil)
			f.cellSelector.On(
				"SelectCellForDisk",
				f.ctx,
				"zone-a",
				"destination-folder",
				f.params.Kind,
				false,
			).Return(f.nbsClient, nil).Once()
			f.nbsClient.On("ZoneID").Return("destination-cell")
			f.execCtx.On("SaveState", f.ctx).Return(nil)
			diskMeta := &resources.DiskMeta{ID: "disk", ZoneID: "destination-cell"}
			f.storage.On("CreateDisk", f.ctx, mock.Anything).Return(diskMeta, nil).Once()
			f.nbsClient.On("Create", f.ctx, mock.Anything).Return(nil).Once()
			f.scheduler.On(
				"ScheduleZonalTask",
				mock.Anything,
				"dataplane.TransferFromSnapshotToDisk",
				"",
				"destination-cell",
				mock.MatchedBy(
					func(request *dataplane_protos.TransferFromSnapshotToDiskRequest) bool {
						return request.SrcKind == sourceKind &&
							request.SrcSnapshotId == sourceID &&
							request.SrcDiskId == sourceDiskID &&
							request.ExpectedFolderId == "source-folder" &&
							request.DstDisk.DiskId == "disk" &&
							request.DstDisk.ZoneId == "destination-cell" &&
							proto.Equal(encryption, request.DstEncryption)
					},
				),
			).Return("transfer", nil).Once()
			f.scheduler.On(
				"WaitTask",
				f.ctx,
				f.execCtx,
				"transfer",
			).Return(
				nil,
				nil,
			).Once()
			f.storage.On("DiskCreated", f.ctx, mock.Anything).Return(nil).Once()
			require.NoError(t, task.Run(f.ctx, f.execCtx))
		},
		)
	}
}
