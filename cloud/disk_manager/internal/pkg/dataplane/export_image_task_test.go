package dataplane

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

type imageExportBackupReader struct {
	objects map[string]persistence.S3Object
	keys    []string
}

func (r *imageExportBackupReader) GetObject(
	ctx context.Context,
	key string,
) (persistence.S3Object, error) {

	r.keys = append(r.keys, key)
	return r.objects[key], nil
}

func TestImageExportReadsImageBackupWithoutDiskID(t *testing.T) {
	meta, err := json.Marshal(backup.ImageMeta{
		ID: "image", FolderID: "folder", Size: backup.ChunkSize,
	})
	require.NoError(t, err)
	chunkMap, err := proto.Marshal(&protos.BackupChunkMap{
		ChunkIds: []string{""},
	})
	require.NoError(t, err)
	reader := &imageExportBackupReader{
		objects: map[string]persistence.S3Object{
			"images/image/meta.json": {Data: meta},
			"chunk_maps/image": {Data: chunkMap, Metadata: map[string]*string{
				backup.MetaKeyMetadataKey: proto.String("images/image/meta.json"),
			}},
		},
	}
	task := &exportSnapshotTask{
		config: &server_config.ExportConfig{
			SourceStorage: server_config.ExportConfig_BACKUP.Enum(),
		},
		request: &protos.ExportSnapshotRequest{
			SnapshotId: "image", ImageId: "image", FolderId: "folder",
		},
		state:        &protos.ExportSnapshotTaskState{},
		backupReader: reader,
		registry:     metrics.NewEmptyRegistry(),
	}
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("SaveState", mock.Anything).Return(nil).Once()
	source, selected, err := task.selectSource(
		context.Background(), execCtx,
		newSnapshotExportSourceRetries(task.state, 30*time.Minute),
	)
	require.NoError(t, err)
	require.Equal(t, "image", selected.ID)
	loaded, err := source.CheckSnapshotReady(context.Background(), "image")
	require.NoError(t, err)
	require.Equal(t, "image", loaded.ID)
	require.Equal(t, uint64(backup.ChunkSize), loaded.Size)
	require.Equal(t, []string{
		"chunk_maps/image", "images/image/meta.json",
	}, reader.keys)
	require.Equal(t, "backup", task.state.Source)
	require.Len(t, task.state.BackupMetaSHA256, 32)
	execCtx.AssertExpectations(t)
}

func TestSnapshotExportReadsBackupWithoutDiskID(t *testing.T) {
	meta, err := json.Marshal(backup.SnapshotMeta{
		ID: "snapshot", DiskID: "disk", FolderID: "folder",
		Size: backup.ChunkSize, BlockSize: 4096,
	})
	require.NoError(t, err)
	chunkMap, err := proto.Marshal(&protos.BackupChunkMap{ChunkIds: []string{""}})
	require.NoError(t, err)
	reader := &imageExportBackupReader{objects: map[string]persistence.S3Object{
		"snapshots/disk/snapshot/meta.json": {Data: meta},
		"chunk_maps/snapshot": {Data: chunkMap, Metadata: map[string]*string{
			backup.MetaKeyMetadataKey: proto.String(
				"snapshots/disk/snapshot/meta.json",
			),
		}},
	}}
	task := &exportSnapshotTask{
		config: &server_config.ExportConfig{
			SourceStorage: server_config.ExportConfig_BACKUP.Enum(),
		},
		request: &protos.ExportSnapshotRequest{
			SnapshotId: "snapshot", FolderId: "folder",
		},
		state:        &protos.ExportSnapshotTaskState{},
		backupReader: reader, registry: metrics.NewEmptyRegistry(),
	}
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("SaveState", mock.Anything).Return(nil).Once()
	source, selected, err := task.selectSource(
		context.Background(), execCtx,
		newSnapshotExportSourceRetries(task.state, 30*time.Minute),
	)
	require.NoError(t, err)
	require.Equal(t, "snapshot", selected.ID)
	loaded, err := source.CheckSnapshotReady(context.Background(), "snapshot")
	require.NoError(t, err)
	require.Equal(t, "disk", loaded.Disk.GetDiskId())
	require.Equal(t, uint32(4096), loaded.BlockSize)
	require.Equal(t, []string{
		"chunk_maps/snapshot", "snapshots/disk/snapshot/meta.json",
	}, reader.keys)
	require.Len(t, task.state.BackupMetaSHA256, 32)
	require.Len(t, task.state.BackupChunkMapSHA256, 32)
	execCtx.AssertExpectations(t)
}
