package dataplane

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/compressor"
	storage_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
)

func TestRestoreBackupChunksToNormalS3Integration(t *testing.T) {
	for _, kind := range []string{"empty", "plain", "encrypted", "corrupt", "invalid"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(test.NewContext(), 2*time.Minute)
			defer cancel()
			db, err := newYDB(ctx)
			require.NoError(t, err)
			defer db.Close(context.Background())
			follower := newTestFollower(t, ctx)
			config := &snapshot_config.SnapshotConfig{
				StorageFolder:         proto.String("copy_integration/" + t.Name()),
				S3Bucket:              proto.String("copy-normal"),
				ChunkBlobsS3KeyPrefix: proto.String(t.Name()),
			}

			require.NoError(t, follower.s3.CreateBucket(ctx, config.GetS3Bucket()))
			// No snapshot tables or fallback flag are needed for payload copying.
			store := storage.NewBackupChunksCopyStorage(config, db, follower.s3, "")
			directory := t.TempDir()
			credentialsFile := filepath.Join(directory, "credentials.json")
			require.NoError(t, os.WriteFile(
				credentialsFile, []byte(`{"id":"test","secret":"test"}`), 0600,
			))
			source := &backup_config.ReadOnlySnapshotStorageBackupConfig{
				S3Config: &persistence_config.S3Config{
					Endpoint: proto.String("http://localhost:" +
						os.Getenv("DISK_MANAGER_RECIPE_S3_PORT")),
					Region:              proto.String("test"),
					CredentialsFilePath: proto.String(credentialsFile),
					ListObjectsMaxKeys:  proto.Uint32(1),
				},
				S3Bucket:    proto.String(backupTestBucket),
				S3KeyPrefix: proto.String(t.Name()),
			}

			backupStore := follower.backupS3
			dek := follower.encryptedDEK
			if kind == "plain" || kind == "empty" {
				backupStore, err = backup.NewS3(
					follower.s3, backupTestBucket, t.Name(), "", nil, 0,
					metrics.NewEmptyRegistry(),
				)
				require.NoError(t, err)
				dek = nil
			} else {
				kekFile := filepath.Join(directory, "kek")
				require.NoError(t, os.WriteFile(kekFile, make([]byte, 32), 0600))
				source.KekId = proto.String("kek1")
				source.KekFile = proto.String(kekFile)
			}

			expected := make([]byte, chunkSize)
			expected[0], expected[len(expected)-1] = 7, 42
			if kind != "empty" && kind != "invalid" {
				for _, id := range []string{"one", "two", "three"} {
					chunk := common.Chunk{Data: expected}
					checksum := chunk.Checksum()
					if kind == "corrupt" {
						checksum++
					}

					data := expected
					compression := ""
					if kind == "encrypted" {
						compression = "lz4"
						data, err = compressor.Compress(
							compression, data,
							storage_metrics.New(metrics.NewEmptyRegistry(), "test"), nil,
						)
						require.NoError(t, err)
					}

					require.NoError(t, backupStore.PutObject(
						ctx, backup.ChunkKey(id), dek,
						chunks.NewS3Object(chunks.ChunkBlob{
							Data: data, Checksum: checksum, Compression: compression,
						}),
					))
				}
			}

			taskConfig := &tasks_config.TasksConfig{
				StorageFolder:             proto.String("copy_tasks/" + t.Name()),
				RegularSystemTasksEnabled: proto.Bool(false),
				PollForTaskUpdatesPeriod:  proto.String("20ms"),
				PollForTasksPeriodMin:     proto.String("20ms"),
				PollForTasksPeriodMax:     proto.String("50ms"),
				RunnersCount:              proto.Uint64(6),
				StalkingRunnersCount:      proto.Uint64(0),
				ZoneIds:                   []string{"zone"},
			}

			registry := tasks.NewRegistry()
			mr := metrics.NewEmptyRegistry()
			require.NoError(t, tasks_storage.CreateYDBTables(ctx, taskConfig, db, false))
			taskStorage, err := tasks_storage.NewStorage(taskConfig, mr, db)
			require.NoError(t, err)
			scheduler, err := tasks.NewScheduler(ctx, registry, taskStorage, taskConfig, mr)
			require.NoError(t, err)
			factory := NewRecoveryBackupFactory(mr, nil)
			require.NoError(t, RegisterBackupChunksCopy(
				registry, store, factory, scheduler, 1, 2, 2, mr,
			))
			require.NoError(t, tasks.StartRunners(
				ctx, taskStorage, registry, mr, taskConfig, t.Name(),
			))
			if kind == "invalid" {
				source.S3Bucket = proto.String("")
			}

			for attempt := 0; attempt < 2; attempt++ {
				id, err := scheduler.ScheduleTask(
					headers.SetIncomingIdempotencyKey(ctx,
						fmt.Sprintf("%s/%d", t.Name(), attempt)),
					"dataplane.RestoreBackupChunksToNormalS3", "",
					&protos.RestoreBackupChunksToNormalS3Request{BackupSource: source},
				)
				require.NoError(t, err)
				_, err = scheduler.WaitTaskSync(ctx, id, time.Minute)
				if kind == "corrupt" || kind == "invalid" {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}

				require.NoError(t, scheduler.WaitTaskEnded(ctx, id))
				// Both successful cleanup and cancellation remove the inventory.
				_, err = store.GetCopyInventory(ctx, id)
				require.Error(t, err)
			}

			if kind == "empty" || kind == "corrupt" || kind == "invalid" {
				return
			}

			for _, id := range []string{"one", "two", "three"} {
				object, err := follower.s3.GetObject(
					ctx, config.GetS3Bucket(), test.NewS3Key(config, id),
				)
				require.NoError(t, err)
				chunk := common.Chunk{ID: id, Data: make([]byte, chunkSize)}
				require.NoError(t, chunks.DecodeS3Chunk(
					ctx, object, &chunk, storage_metrics.New(mr, "test"),
				))
				require.Equal(t, expected, chunk.Data)
				_, err = backupStore.GetObject(ctx, backup.ChunkKey(id))
				require.NoError(t, err)
			}
		})
	}
}

type copyRestartExecution struct {
	tasks.ExecutionContext
	task  *restoreBackupChunksToNormalS3Task
	saved []byte
}

func (e *copyRestartExecution) GetTaskID() string { return "copy-restart" }

func (e *copyRestartExecution) SaveState(context.Context) error {
	var err error
	e.saved, err = e.task.Save()
	return err
}

type copyRestartSource struct {
	recoveryBackup
	listCalls int
}

func (s *copyRestartSource) ListChunks(
	context.Context,
	string,
) ([]string, string, error) {

	s.listCalls++
	return []string{"first", "second"}, "", nil
}

type copyRestartScheduler struct {
	tasks.Scheduler
	store     *storage.BackupChunksCopyStorage
	children  map[string]bool
	interrupt bool
}

func (s *copyRestartScheduler) ScheduleTask(
	ctx context.Context,
	_ string,
	_ string,
	request proto.Message,
) (string, error) {

	idempotencyKey := headers.GetIdempotencyKey(ctx)
	if !s.children[idempotencyKey] {
		batch := request.(*protos.CopyBackupChunksToNormalS3Request)
		if err := s.store.CompleteCopyBatch(
			ctx, batch.CopyTaskId, batch.BatchId,
		); err != nil {
			return "", err
		}

		s.children[idempotencyKey] = true
	}

	return idempotencyKey, nil
}

func (s *copyRestartScheduler) WaitAnyTasksEnded(
	_ context.Context,
	taskIDs []string,
) ([]string, error) {

	if s.interrupt {
		s.interrupt = false
		return nil, errors.NewInterruptExecutionError()
	}

	return taskIDs, nil
}

func (s *copyRestartScheduler) WaitTaskEnded(context.Context, string) error {
	return nil
}

func (s *copyRestartScheduler) GetOperation(
	context.Context,
	string,
) (*operation.Operation, error) {

	return &operation.Operation{Done: true}, nil
}

func TestRestoreBackupChunksRestartAfterBatchCompletion(t *testing.T) {
	ctx := test.NewContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(context.Background())
	store := storage.NewBackupChunksCopyStorage(
		&snapshot_config.SnapshotConfig{StorageFolder: proto.String(t.Name())},
		db, nil, "",
	)
	source := &copyRestartSource{}
	scheduler := &copyRestartScheduler{
		store: store, children: make(map[string]bool), interrupt: true,
	}

	task := &restoreBackupChunksToNormalS3Task{
		store: store, scheduler: scheduler, batchSize: 1, inflightLimit: 2,
		backupFactory: func(
			*backup_config.ReadOnlySnapshotStorageBackupConfig,
		) (recoveryBackup, error) {

			return source, nil
		},
	}

	request, err := proto.Marshal(&protos.RestoreBackupChunksToNormalS3Request{
		BackupSource: &backup_config.ReadOnlySnapshotStorageBackupConfig{
			S3Config: &persistence_config.S3Config{
				Endpoint: proto.String("http://backup"), Region: proto.String("test"),
			},
			S3Bucket: proto.String("backup"),
		},
	})
	require.NoError(t, err)
	require.NoError(t, task.Load(request, nil))
	exec := &copyRestartExecution{task: task}
	require.Error(t, task.Run(ctx, exec))
	require.Len(t, task.state.InflightBatchIds, 2)
	// A completed batch row is gone while its parent intent is still present.
	// Retrying that worker must succeed without opening the backup source.
	worker := &copyBackupChunksToNormalS3Task{
		store:   store,
		ioDepth: 1,
		request: &protos.CopyBackupChunksToNormalS3Request{
			CopyTaskId: exec.GetTaskID(), BatchId: 0,
		},
		backupFactory: func(
			*backup_config.ReadOnlySnapshotStorageBackupConfig,
		) (recoveryBackup, error) {

			t.Fatal("completed worker must not open the backup source")
			return nil, nil
		},
	}
	require.NoError(t, worker.Run(ctx, nil))

	// Both batches finished, but the parent was interrupted before observing it.
	require.NoError(t, task.Load(request, exec.saved))
	require.NoError(t, task.Run(ctx, exec))
	require.Len(t, scheduler.children, 2)
	require.Equal(t, 1, source.listCalls)
	require.True(t, task.state.CopyCompleted)
	require.Empty(t, task.state.InflightBatchIds)
	// A replay after cleanup must not recreate the inventory or repeat listing.
	require.NoError(t, task.Load(request, exec.saved))
	require.NoError(t, task.Run(ctx, exec))
	_, err = store.GetCopyInventory(ctx, exec.GetTaskID())
	require.Error(t, err)
	require.Equal(t, 1, source.listCalls)
}
