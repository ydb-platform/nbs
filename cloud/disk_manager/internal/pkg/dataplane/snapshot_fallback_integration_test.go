package dataplane

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	storage_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
)

// Run parent and child through the real task engine. Only the recipe's local
// YDB, S3 and NBS services are used.
func newSnapshotFallbackScheduler(
	t *testing.T,
	ctx context.Context,
	env *restoreTestEnv,
	db *persistence.YDBClient,
) (tasks.Scheduler, tasks_storage.Storage) {

	tasksConfig := &tasks_config.TasksConfig{
		StorageFolder: proto.String(
			"snapshot_fallback_tasks/" + t.Name(),
		),
		RegularSystemTasksEnabled: proto.Bool(false),
		PollForTaskUpdatesPeriod:  proto.String("20ms"),
		PollForTasksPeriodMin:     proto.String("20ms"),
		PollForTasksPeriodMax:     proto.String("50ms"),
		RunnersCount:              proto.Uint64(2),
		StalkingRunnersCount:      proto.Uint64(0),
		ZoneIds:                   []string{restoreTestZoneID},
	}

	registry := tasks.NewRegistry()
	metricsRegistry := metrics.NewEmptyRegistry()
	require.NoError(t, tasks_storage.CreateYDBTables(ctx, tasksConfig, db, false))
	taskStorage, err := tasks_storage.NewStorage(tasksConfig, metricsRegistry, db)
	require.NoError(t, err)
	scheduler, err := tasks.NewScheduler(
		ctx,
		registry,
		taskStorage,
		tasksConfig,
		metricsRegistry,
	)
	require.NoError(t, err)

	// Enable the manual restore optimization to verify that automatic fallback
	// still writes zero chunks over a dirty destination disk.
	dataplaneConfig := &config.DataplaneConfig{
		TransferFromBackupToDiskIgnoreZeroChunks: proto.Bool(true),
	}

	performanceConfig := &performance_config.PerformanceConfig{}
	require.NoError(
		t,
		registry.RegisterForExecution(
			"dataplane.TransferFromSnapshotToDisk",
			func() tasks.Task {
				return &transferFromSnapshotToDiskTask{
					config: dataplaneConfig, performanceConfig: performanceConfig,
					storage: env.storage, nbsFactory: env.nbsFactory,
					scheduler: scheduler,
				}
			},
		),
	)
	require.NoError(
		t,
		registry.RegisterForExecution(
			"dataplane.TransferFromBackupToDisk",
			func() tasks.Task {
				return &transferFromBackupToDiskTask{
					config: dataplaneConfig, performanceConfig: performanceConfig,
					nbsFactory: env.nbsFactory, backupReader: env.follower.backupS3,
					metrics: storage_metrics.New(metricsRegistry, "backup"),
				}
			},
		),
	)
	require.NoError(
		t,
		registry.RegisterForExecution(
			"dataplane.CreateSnapshotFromSnapshot",
			func() tasks.Task {
				return &createSnapshotFromSnapshotTask{
					config:            dataplaneConfig,
					performanceConfig: performanceConfig,
					storage:           env.storage,
				}
			},
		),
	)
	require.NoError(
		t,
		tasks.StartRunners(
			ctx,
			taskStorage,
			registry,
			metricsRegistry,
			tasksConfig,
			t.Name(),
		),
	)
	return scheduler, taskStorage
}

func TestSnapshotTransferFallbackIntegration(t *testing.T) {
	for _, scenario := range []string{
		"ready",
		"backup snapshot",
		"backup image",
		"encrypted backup",
		"sync completed",
		"missing config",
		"missing backup",
	} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(test.NewContext(), 2*time.Minute)
			defer cancel()
			env, closeEnv := newRestoreTestEnv(t, ctx)
			defer closeEnv()
			db, err := newYDB(ctx)
			require.NoError(t, err)
			defer db.Close(context.Background())

			var srcEncryption, srcKey *types.EncryptionDesc
			if scenario == "encrypted backup" {
				srcEncryption = &types.EncryptionDesc{
					Mode: types.EncryptionMode_ENCRYPTION_AES_XTS,
				}

				srcKey = newRestoreTestDiskKey()
			}

			srcDisk := env.createDisk(
				t,
				ctx,
				newRestoreTestID(
					t,
					"src",
				),
				restoreTestChunkCount,
				srcEncryption,
			)
			content, err := env.nbsClient.FillEncryptedDisk(
				ctx,
				srcDisk.DiskId,
				restoreTestDiskSize,
				srcKey,
			)
			require.NoError(t, err)
			snapshotID := newRestoreTestID(t, "snapshot")
			env.backupDisk(t, ctx, srcDisk, snapshotID)
			meta := env.readSnapshotMeta(t, ctx, srcDisk, snapshotID)

			sourceKind := protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT
			if scenario == "backup image" {
				sourceKind = protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE
				chunkMapKey := backup.ChunkMapKey(snapshotID)
				chunkMap, err := env.follower.backupS3.GetObject(ctx, chunkMapKey)
				require.NoError(t, err)
				imageMetaKey := backup.ImageMetaKey(snapshotID)
				chunkMap.Metadata[backup.MetaKeyMetadataKey] = &imageMetaKey
				require.NoError(t, env.follower.backupS3.PutObject(
					ctx, chunkMapKey, env.follower.encryptedDEK, chunkMap,
				))
				data, err := json.Marshal(backup.ImageMeta{
					ID: snapshotID, FolderID: meta.FolderID,
					SrcDiskID: srcDisk.DiskId,
					Size:      meta.Size, StorageSize: meta.StorageSize,
					EncryptionMode:    meta.EncryptionMode,
					EncryptionKeyHash: meta.EncryptionKeyHash,
				},
				)
				require.NoError(t, err)
				require.NoError(
					t,
					env.follower.backupS3.PutObject(
						ctx,
						backup.ImageMetaKey(
							snapshotID,
						),
						env.follower.encryptedDEK,
						persistence.S3Object{
							Data: data,
						},
					),
				)
			}

			tablesPath := db.AbsolutePath("dataplane_tasks_tests/" + t.Name())
			if scenario != "ready" {
				// Remove ordinary chunks, chunk map and metadata. Backup S3
				// keeps its independent objects and is the only data source.
				_, err = env.storage.DeletingSnapshot(ctx, snapshotID, "delete")
				require.NoError(t, err)
				require.NoError(t, env.storage.DeleteSnapshotData(ctx, snapshotID))
				keys, err := env.storage.GetSnapshotsToDelete(
					ctx,
					time.Now().Add(
						time.Hour,
					),
					10,
				)
				require.NoError(t, err)
				require.Len(t, keys, 1)
				require.NoError(t, env.storage.ClearDeletingSnapshots(ctx, keys))
				_, err = env.storage.CheckSnapshotReady(ctx, snapshotID)
				require.Error(t, err)

				if scenario != "missing config" {
					useBackupS3Fallback := scenario != "sync completed"
					result, err := db.ExecuteRW(ctx, fmt.Sprintf(`
                        --!syntax_v1
                        pragma TablePathPrefix = "%s";
                        upsert into config (id, use_backup_s3_fallback)
                        values (0ul, %t);
                    `, tablesPath, useBackupS3Fallback,
					),
					)
					require.NoError(t, err)
					require.NoError(t, result.Close())
				}

				if scenario == "missing backup" {
					require.NoError(t, env.follower.s3.DeleteObject(ctx, backupTestBucket,
						env.follower.backupS3.Key(
							backup.SnapshotMetaKey(
								srcDisk.DiskId,
								snapshotID,
							),
						),
					),
					)
				}
			}

			var dstEncryption *types.EncryptionDesc
			if srcKey != nil {
				dstEncryption = &types.EncryptionDesc{
					Mode: types.EncryptionMode(meta.EncryptionMode),
					Key:  &types.EncryptionDesc_KeyHash{KeyHash: meta.EncryptionKeyHash},
				}
			}

			dstDisk := env.createDisk(
				t,
				ctx,
				newRestoreTestID(
					t,
					"dst",
				),
				restoreTestChunkCount,
				dstEncryption,
			)
			// Ordinary callers create a fresh disk. The backup branch also checks
			// that restoring zero chunks overwrites an existing dirty destination.
			if dstEncryption == nil && scenario != "ready" {
				env.fillDiskWithGarbage(t, ctx, dstDisk, restoreTestChunkCount)
			}

			before, err := env.nbsClient.CalculateCrc32WithEncryption(
				dstDisk.DiskId,
				restoreTestDiskSize,
				dstEncryption,
			)
			require.NoError(t, err)
			scheduler, taskStorage := newSnapshotFallbackScheduler(t, ctx, env, db)
			// Stop all workers before closing their database and snapshot storage.
			defer cancel()
			taskID, err := scheduler.ScheduleZonalTask(
				headers.SetIncomingIdempotencyKey(ctx, t.Name()+"_restore"),
				"dataplane.TransferFromSnapshotToDisk", "", dstDisk.ZoneId,
				&protos.TransferFromSnapshotToDiskRequest{
					SrcSnapshotId: snapshotID, SrcKind: sourceKind, SrcDiskId: srcDisk.DiskId,
					ExpectedFolderId: meta.FolderID,
					DstDisk:          dstDisk,
					DstEncryption:    dstEncryption,
				},
			)
			require.NoError(t, err)
			_, err = scheduler.WaitTaskSync(ctx, taskID, time.Minute)
			shouldFail := scenario == "sync completed" ||
				scenario == "missing config" ||
				scenario == "missing backup"
			if shouldFail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			require.NoError(t, scheduler.WaitTaskEnded(ctx, taskID))

			taskState, err := taskStorage.GetTask(ctx, taskID)
			require.NoError(t, err)
			var state protos.TransferFromSnapshotToDiskTaskState
			require.NoError(t, proto.Unmarshal(taskState.State, &state))
			if scenario == "ready" {
				require.Equal(
					t,
					protos.TransferFromSnapshotToDiskTaskState_SNAPSHOT_STORAGE,
					state.SelectedSource,
				)
				require.Empty(t, state.TransferFromBackupTaskId)
			} else if scenario == "sync completed" || scenario == "missing config" {
				require.Empty(t, state.TransferFromBackupTaskId)
			} else {
				require.Equal(
					t,
					protos.TransferFromSnapshotToDiskTaskState_BACKUP_S3,
					state.SelectedSource,
				)
				require.NotEmpty(t, state.TransferFromBackupTaskId)
				child, err := taskStorage.GetTask(ctx, state.TransferFromBackupTaskId)
				require.NoError(t, err)
				require.Equal(t, "dataplane.TransferFromBackupToDisk", child.TaskType)
			}

			if shouldFail {
				require.NoError(
					t,
					env.nbsClient.ValidateCrc32WithEncryption(
						ctx,
						dstDisk.DiskId,
						before,
						dstEncryption,
					),
				)
			}

			if !shouldFail {
				require.NoError(
					t,
					env.nbsClient.ValidateCrc32WithEncryption(
						ctx,
						dstDisk.DiskId,
						content,
						srcKey,
					),
				)
				message, err := scheduler.GetTaskMetadata(ctx, taskID)
				require.NoError(t, err)
				metadata := message.(*protos.TransferFromSnapshotToDiskMetadata)
				require.EqualValues(t, 1, metadata.Progress)
				require.Equal(
					t,
					state.TransferFromBackupTaskId,
					metadata.TransferFromBackupTaskId,
				)
			}

			// Shallow copy works for an ordinary snapshot and fails for a
			// backup-only snapshot, even when disk restoration succeeded.
			if scenario == "ready" || scenario == "backup snapshot" {
				copyID := newRestoreTestID(t, "copy")
				copyTask, err := scheduler.ScheduleTask(
					headers.SetIncomingIdempotencyKey(
						ctx,
						t.Name()+"_copy",
					),
					"dataplane.CreateSnapshotFromSnapshot",
					"",
					&protos.CreateSnapshotFromSnapshotRequest{
						SrcSnapshotId: snapshotID,
						DstSnapshotId: copyID,
					},
				)
				require.NoError(t, err)
				_, err = scheduler.WaitTaskSync(ctx, copyTask, time.Minute)
				if scenario == "ready" {
					require.NoError(t, err)
					_, err = env.storage.CheckSnapshotReady(ctx, copyID)
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "cannot be shallow copied")
				}

				require.NoError(t, scheduler.WaitTaskEnded(ctx, copyTask))
			}
		},
		)
	}
}
