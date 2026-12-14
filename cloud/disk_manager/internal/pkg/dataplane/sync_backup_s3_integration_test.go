package dataplane

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
)

func TestSyncBackupS3Integration(t *testing.T) {
	for _, failure := range []string{
		"none", "skip-copy", "continue", "chunk", "metadata", "write-failure",
	} {
		t.Run(failure, func(t *testing.T) {
			skipChunkCopy := failure == "skip-copy"
			ctx, cancel := context.WithTimeout(test.NewContext(), 2*time.Minute)
			defer cancel()
			db, err := newYDB(ctx)
			require.NoError(t, err)
			defer db.Close(context.Background())
			s3, err := test.NewS3Client()
			require.NoError(t, err)
			config := &snapshot_config.SnapshotConfig{
				StorageFolder: proto.String(
					"sync_integration/" + t.Name(),
				),
				ChunkBlobsTableName:          proto.String("sync_chunks"),
				ChunkBlobsStoreExternalBlobs: proto.Bool(false),
				ChunkBlobsTableShardCount:    proto.Uint64(2),
				ChunkMapTableShardCount:      proto.Uint64(2),
				S3Bucket:                     proto.String("sync-normal"),
				ChunkBlobsS3KeyPrefix:        proto.String(t.Name()),
				DeleteWorkerCount:            proto.Uint32(2),
			}

			require.NoError(t, schema.Create(ctx, config, db, s3, false, false))
			st, err := storage.NewStorage(
				config,
				metrics.NewEmptyRegistry(),
				db,
				s3,
				false,
			)
			require.NoError(t, err)
			store := storage.NewBackupSyncStorage(
				config,
				metrics.NewEmptyRegistry(),
				db,
				s3,
				"",
			)
			follower := newTestFollower(t, ctx)
			expected := make([]byte, chunkSize)
			expected[0] = 7
			expected[len(expected)-1] = 42
			for _, id := range []string{"shared", "deleted-only", "orphan"} {
				data := append([]byte(nil), expected...)
				chunk := common.Chunk{ID: id, Data: data}
				checksum := chunk.Checksum()
				if failure == "chunk" && id == "shared" {
					checksum++
				}

				compression := ""
				if id == "shared" {
					compression = "lz4"
					data, err = compressor.Compress(
						compression,
						data,
						storage_metrics.New(metrics.NewEmptyRegistry(), "test"),
						nil,
					)
					require.NoError(t, err)
				}

				require.NoError(
					t,
					follower.backupS3.PutObject(
						ctx,
						backup.ChunkKey(id),
						follower.encryptedDEK,
						chunks.NewS3Object(
							chunks.ChunkBlob{
								Data:        data,
								Checksum:    checksum,
								Compression: compression,
							},
						),
					),
				)
			}

			for _, id := range []string{"deleted", "live"} {
				meta, err := json.Marshal(
					backup.SnapshotMeta{
						ID:         id,
						DiskID:     "disk",
						Size:       3 * uint64(chunkSize),
						CreatingAt: time.Unix(10, 0),
					},
				)
				require.NoError(t, err)
				if failure == "metadata" && id == "live" {
					meta = []byte("invalid metadata")
				}

				ids := []string{"shared", "", "shared"}
				if id == "deleted" {
					ids = []string{"shared", "deleted-only", ""}
				}

				chunkMap, err := proto.Marshal(
					&protos.BackupChunkMap{ChunkIds: ids},
				)
				require.NoError(t, err)
				require.NoError(
					t,
					follower.backupS3.PutObject(
						ctx,
						backup.SnapshotMetaKey("disk", id),
						follower.encryptedDEK,
						persistence.S3Object{Data: meta},
					),
				)
				require.NoError(
					t,
					follower.backupS3.PutObject(
						ctx,
						backup.ChunkMapKey(id),
						follower.encryptedDEK,
						persistence.S3Object{Data: chunkMap},
					),
				)
			}

			// A second source has its own encryption key, a duplicate snapshot,
			// and a snapshot whose chunk exists only in this source.
			directory := t.TempDir()
			credentialsFile := filepath.Join(directory, "credentials.json")
			require.NoError(
				t,
				os.WriteFile(
					credentialsFile,
					[]byte(`{"id":"test","secret":"test"}`),
					0600,
				),
			)
			var sources []*backup_config.ReadOnlySnapshotStorageBackupConfig
			buckets := []string{backupTestBucket, "chunks-backup-second"}
			endpoint := "http://localhost:" +
				os.Getenv("DISK_MANAGER_RECIPE_S3_PORT")
			for index, bucket := range buckets {
				kek := make([]byte, 32)
				if index == 1 {
					kek[0] = 2
				}

				kekFile := filepath.Join(directory, fmt.Sprintf("kek-%d", index))
				require.NoError(t, os.WriteFile(kekFile, kek, 0600))
				source := &backup_config.ReadOnlySnapshotStorageBackupConfig{
					S3Config: &persistence_config.S3Config{
						Endpoint:            proto.String(endpoint),
						Region:              proto.String("test"),
						CredentialsFilePath: proto.String(credentialsFile),
						ListObjectsMaxKeys:  proto.Uint32(1),
					},
					S3Bucket:    proto.String(bucket),
					S3KeyPrefix: proto.String(t.Name()),
					KekId:       proto.String(fmt.Sprintf("kek%d", index+1)),
					KekFile:     proto.String(kekFile),
				}

				sources = append(sources, source)
			}

			require.NoError(t, s3.CreateBucket(ctx, "chunks-backup-second"))
			factory := NewRecoveryBackupFactory(metrics.NewEmptyRegistry(), nil)
			secondReader, err := factory(sources[1])
			require.NoError(t, err)
			second := secondReader.(*backup.S3)
			secondDEK, err := second.NewEncryptedDEK()
			require.NoError(t, err)
			for _, key := range []string{
				backup.ChunkKey("shared"),
				backup.SnapshotMetaKey("disk", "live"),
				backup.ChunkMapKey("live"),
			} {
				object, err := follower.backupS3.GetObject(ctx, key)
				require.NoError(t, err)
				require.NoError(t, second.PutObject(ctx, key, secondDEK, object))
			}

			require.NoError(t, second.PutObject(ctx, backup.ChunkKey("second-only"),
				secondDEK, chunks.NewS3Object(chunks.ChunkBlob{
					Data: expected, Checksum: (&common.Chunk{Data: expected}).Checksum(),
				})))
			secondMeta, err := json.Marshal(backup.SnapshotMeta{
				ID: "second-live", DiskID: "disk", Size: 3 * uint64(chunkSize),
				CreatingAt: time.Unix(10, 0),
			})
			require.NoError(t, err)
			secondMap, err := proto.Marshal(&protos.BackupChunkMap{
				ChunkIds: []string{"shared", "second-only", ""},
			})
			require.NoError(t, err)
			require.NoError(t, second.PutObject(ctx,
				backup.SnapshotMetaKey("disk", "second-live"), secondDEK,
				persistence.S3Object{Data: secondMeta}))
			require.NoError(t, second.PutObject(ctx, backup.ChunkMapKey("second-live"),
				secondDEK, persistence.S3Object{Data: secondMap}))

			result, err := db.ExecuteRW(
				ctx,
				fmt.Sprintf(`
					--!syntax_v1
					pragma TablePathPrefix = "%s";

					upsert into config (id, use_backup_s3_fallback)
					values (0ul, true);
				`,
					db.AbsolutePath(config.GetStorageFolder()),
				),
			)
			require.NoError(t, err)
			require.NoError(t, result.Close())
			_, err = st.DeletingSnapshotOrPostpone(ctx, "deleted", "delete")
			require.NoError(t, err)
			_, err = st.CreateSnapshot(
				ctx,
				storage.SnapshotMeta{ID: "new-snapshot"},
			)
			require.NoError(t, err)
			require.NoError(
				t,
				st.SnapshotCreated(ctx, "new-snapshot", 0, 0, 0, nil),
			)

			tc := &tasks_config.TasksConfig{
				StorageFolder: proto.String(
					"sync_tasks/" + t.Name(),
				), RegularSystemTasksEnabled: proto.Bool(false),
				PollForTaskUpdatesPeriod: proto.String("20ms"),
				PollForTasksPeriodMin:    proto.String("20ms"),
				PollForTasksPeriodMax:    proto.String("50ms"),
				RunnersCount:             proto.Uint64(8),
				StalkingRunnersCount:     proto.Uint64(0),
				ZoneIds:                  []string{"zone"},
			}

			if failure == "write-failure" {
				// Exhaust retries immediately to exercise failed-task continuation.
				tc.MaxRetriableErrorCountByTaskType = map[string]uint64{
					"dataplane.CopyBackupChunksToNormalS3": 0,
				}
			}

			registry := tasks.NewRegistry()
			mr := metrics.NewEmptyRegistry()
			require.NoError(
				t,
				tasks_storage.CreateYDBTables(ctx, tc, db, false),
			)
			taskStorage, err := tasks_storage.NewStorage(tc, mr, db)
			require.NoError(t, err)
			scheduler, err := tasks.NewScheduler(
				ctx,
				registry,
				taskStorage,
				tc,
				mr,
			)
			require.NoError(t, err)
			require.NoError(
				t,
				RegisterSnapshotRecovery(
					registry,
					store,
					factory,
					1,
					scheduler,
					2,
				),
			)
			copyS3 := s3
			var rejectWrites atomic.Bool
			var rejectedWrites atomic.Uint32
			if failure == "write-failure" {
				target, err := url.Parse(endpoint)
				require.NoError(t, err)
				proxy := httputil.NewSingleHostReverseProxy(target)
				rejectWrites.Store(true)
				server := httptest.NewServer(http.HandlerFunc(func(
					w http.ResponseWriter,
					r *http.Request,
				) {

					if r.Method == http.MethodPut &&
						strings.HasSuffix(r.URL.Path, "/second-only") &&
						rejectWrites.Load() {

						rejectedWrites.Add(1)
						w.Header().Set("Content-Type", "application/xml")
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(
							"<Error><Code>AccessDenied</Code></Error>",
						))
						return
					}

					proxy.ServeHTTP(w, r)
				}))
				defer server.Close()
				copyConfig := proto.Clone(
					sources[0].S3Config,
				).(*persistence_config.S3Config)
				copyConfig.Endpoint = proto.String(server.URL)
				copyS3, err = persistence.NewS3ClientFromConfig(
					copyConfig,
					mr,
					nil,
					nil,
				)
				require.NoError(t, err)
			}

			copyStorage := storage.NewBackupChunksCopyStorage(
				config,
				db,
				copyS3,
				"",
			)
			if skipChunkCopy {
				// Prepopulate payloads without creating database references.
				// Copy tasks are deliberately not registered in this mode.
				for index, ids := range [][]string{
					{"shared", "deleted-only", "orphan"},
					{"second-only"},
				} {
					reader, err := factory(sources[index])
					require.NoError(t, err)
					for _, chunkID := range ids {
						object, err := reader.GetObject(
							ctx, backup.ChunkKey(chunkID),
						)
						require.NoError(t, err)
						require.NoError(t, copyStorage.PutChunkObject(
							ctx, chunkID, object,
						))
					}
				}
			} else {
				require.NoError(t, RegisterBackupChunksCopy(
					registry,
					copyStorage,
					factory, scheduler, 1, 2, 2, mr,
				))
			}

			require.NoError(t, RegisterBackupSync(
				registry, store, factory, scheduler, 1,
			))

			require.NoError(
				t,
				tasks.StartRunners(
					ctx,
					taskStorage,
					registry,
					mr,
					tc,
					t.Name(),
				),
			)
			continueRecovery := failure == "continue"
			if continueRecovery {
				prepareRecoveryBeforeSnapshotImport(
					t,
					ctx,
					store,
					factory,
					scheduler,
					sources,
				)
				// Publication has not started at the interruption point.
				meta, err := st.CheckSnapshotReadyOrBackedUp(ctx, "live")
				require.NoError(t, err)
				require.Nil(t, meta)
			}

			id, err := scheduler.ScheduleTask(
				headers.SetIncomingIdempotencyKey(ctx, t.Name()),
				"dataplane.SyncBackupS3",
				"",
				&protos.SyncBackupS3Request{
					BackupSources: sources, SkipChunkCopy: skipChunkCopy,
					ContinueRecovery: continueRecovery,
				},
			)
			require.NoError(t, err)
			expectedRecoveryID := id
			if continueRecovery {
				expectedRecoveryID = "interrupted-recovery"
			}

			_, err = scheduler.WaitTaskSync(ctx, id, time.Minute)
			if failure == "write-failure" {
				require.Error(t, err)
				require.NoError(t, scheduler.WaitTaskEnded(ctx, id))
				var phase uint32
				_, phase, err = store.AcquireRecovery(ctx, id, false)
				require.NoError(t, err)
				require.Equal(t, storage.SyncCopyChunks, phase)
				require.Positive(t, rejectedWrites.Load())
				meta, snapshotErr := st.CheckSnapshotReadyOrBackedUp(
					ctx,
					"second-live",
				)
				require.NoError(t, snapshotErr)
				require.Nil(t, meta)
				_, err = s3.GetObject(
					ctx,
					config.GetS3Bucket(),
					test.NewS3Key(config, "shared"),
				)
				require.NoError(t, err)
				_, err = s3.GetObject(
					ctx,
					config.GetS3Bucket(),
					test.NewS3Key(config, "second-only"),
				)
				require.Error(t, err)

				rejectWrites.Store(false)
				id, err = scheduler.ScheduleTask(
					headers.SetIncomingIdempotencyKey(ctx, t.Name()+"/continue"),
					"dataplane.SyncBackupS3",
					"",
					&protos.SyncBackupS3Request{
						BackupSources: sources, ContinueRecovery: true,
					},
				)
				require.NoError(t, err)
				_, err = scheduler.WaitTaskSync(ctx, id, time.Minute)
				require.ErrorContains(t, err, "SyncImportChunks")
				require.NoError(t, scheduler.WaitTaskEnded(ctx, id))
				_, phase, err = store.AcquireRecovery(
					ctx,
					expectedRecoveryID,
					false,
				)
				require.NoError(t, err)
				require.Equal(t, storage.SyncCopyChunks, phase)
				meta, snapshotErr = st.CheckSnapshotReadyOrBackedUp(
					ctx,
					"second-live",
				)
				require.NoError(t, snapshotErr)
				require.Nil(t, meta)
				return
			}

			if failure == "chunk" || failure == "metadata" {
				require.Error(t, err)
				require.NoError(t, scheduler.WaitTaskEnded(ctx, id))
				_, phase, err := store.AcquireRecovery(ctx, id, false)
				require.NoError(t, err)
				expectedPhase := storage.SyncRestoreMetadata
				if failure == "chunk" {
					expectedPhase = storage.SyncCopyChunks
				}

				require.Equal(t, expectedPhase, phase)
				temporary, err := store.TemporaryStorage(id)
				require.NoError(t, err)
				// A failed source does not prevent later sources from restoring.
				_, err = temporary.CheckSnapshotReady(ctx, "second-live")
				if failure == "chunk" {
					require.Error(t, err)
					_, err = s3.GetObject(
						ctx,
						config.GetS3Bucket(),
						test.NewS3Key(config, "second-only"),
					)
				}

				require.NoError(t, err)
				meta, err := st.CheckSnapshotReadyOrBackedUp(ctx, "live")
				require.NoError(t, err)
				require.Nil(t, meta)
				return
			}

			require.NoError(t, err)
			require.NoError(t, scheduler.WaitTaskEnded(ctx, id))
			_, phase, err := store.AcquireRecovery(ctx, id, false)
			require.NoError(t, err)
			require.Equal(t, storage.SyncDone, phase)
			if continueRecovery {
				recoveryID, _, err := store.AcquireRecovery(ctx, id, false)
				require.NoError(t, err)
				require.Equal(t, expectedRecoveryID, recoveryID)
				require.NotEqual(t, id, recoveryID)
			}

			_, err = st.CheckSnapshotReady(ctx, "live")
			require.NoError(t, err)
			_, err = st.CheckSnapshotReady(ctx, "second-live")
			require.NoError(t, err)
			secondChunk := common.Chunk{
				ID: "second-only", Data: make([]byte, chunkSize),
				StoredInS3: true,
			}

			require.NoError(t, st.ReadChunk(ctx, &secondChunk))
			require.Equal(t, expected, secondChunk.Data)
			_, err = st.CheckSnapshotReady(ctx, "new-snapshot")
			require.NoError(t, err)
			_, err = st.CheckSnapshotReady(ctx, "deleted")
			require.Error(t, err)
			_, err = st.CheckSnapshotReadyOrBackedUp(ctx, "absent")
			require.Error(t, err)
			chunk := common.Chunk{
				ID:         "shared",
				Data:       make([]byte, chunkSize),
				StoredInS3: true,
			}

			require.NoError(t, st.ReadChunk(ctx, &chunk))
			require.Equal(t, expected, chunk.Data)
			// Aggregate counts include every distinct snapshot reference.
			for _, table := range []string{
				config.GetChunkBlobsTableName(),
			} {
				result, err := db.ExecuteRO(
					ctx,
					fmt.Sprintf(`
						--!syntax_v1
						pragma TablePathPrefix = "%s";

						select refcnt
						from %s
						where chunk_id = "shared" and referer = "";
					`,
						db.AbsolutePath(config.GetStorageFolder()),
						table,
					),
				)
				require.NoError(t, err)
				require.True(t, result.NextResultSet(ctx))
				require.True(t, result.NextRow())
				var refs uint32
				require.NoError(
					t,
					result.ScanNamed(
						persistence.OptionalWithDefault("refcnt", &refs),
					),
				)
				require.EqualValues(t, 3, refs)
				require.NoError(t, result.Close())
			}

			keys, err := st.GetSnapshotsToDelete(
				ctx,
				time.Now().Add(time.Hour),
				10,
			)
			require.NoError(t, err)
			require.Len(t, keys, 1)
			require.NoError(t, st.DeleteSnapshotData(ctx, "deleted"))
			require.NoError(t, st.ClearDeletingSnapshots(ctx, keys))
			require.NoError(t, st.ReadChunk(ctx, &chunk))
			require.Equal(t, expected, chunk.Data)
			_, err = s3.GetObject(
				ctx,
				config.GetS3Bucket(),
				test.NewS3Key(config, "deleted-only"),
			)
			require.Error(t, err)
			// Backup objects, including obsolete ones, remain intact.
			for _, id := range []string{"shared", "deleted-only", "orphan"} {
				_, err = follower.backupS3.GetObject(ctx, backup.ChunkKey(id))
				require.NoError(t, err)
			}

			_, err = follower.backupS3.GetObject(
				ctx,
				backup.ChunkMapKey("deleted"),
			)
			require.NoError(t, err)
			// An already completed parent cannot replay publication.
			task := &syncBackupS3Task{
				store:         store,
				backupFactory: factory,
				scheduler:     scheduler,
				batchSize:     1,
			}

			request, err := proto.Marshal(
				&protos.SyncBackupS3Request{
					BackupSources: sources, SkipChunkCopy: skipChunkCopy,
					ContinueRecovery: continueRecovery,
				},
			)
			require.NoError(t, err)
			require.NoError(t, task.Load(request, nil))
			require.NoError(t, task.Run(ctx, &syncTestExecution{id: id}))
		})
	}
}

type syncTestExecution struct {
	tasks.ExecutionContext
	id string
}

func (e *syncTestExecution) GetTaskID() string {
	return e.id
}

func (e *syncTestExecution) SaveState(context.Context) error {
	return nil
}

// Stop at the durable phase boundary before the first snapshot is published.
// A new scheduled coordinator must finish from these tables with fresh state.
func prepareRecoveryBeforeSnapshotImport(
	t *testing.T,
	ctx context.Context,
	store *storage.BackupSyncStorage,
	factory recoveryBackupFactory,
	scheduler tasks.Scheduler,
	sources []*backup_config.ReadOnlySnapshotStorageBackupConfig,
) {

	const recoveryID = "interrupted-recovery"
	store = store.WithOwnerTaskID(recoveryID)
	id, phase, err := store.AcquireRecovery(ctx, recoveryID, false)
	require.NoError(t, err)
	require.Equal(t, recoveryID, id)
	require.Equal(t, storage.SyncCreateTables, phase)
	task := &syncBackupS3Task{
		store: store, recoveryID: recoveryID,
		backupFactory: factory, scheduler: scheduler, batchSize: 1,
		request: &protos.SyncBackupS3Request{BackupSources: sources},
		state:   &protos.SyncBackupS3TaskState{},
	}
	exec := &syncTestExecution{id: recoveryID}
	require.NoError(t, store.CreateTemporaryTables(ctx, recoveryID))
	require.NoError(t, store.CompleteRecoveryPhase(
		ctx,
		recoveryID,
		storage.SyncCreateTables,
	))
	require.NoError(t, task.runBackupRestorationTasks(ctx, exec, false))
	require.NoError(t, store.CompleteRecoveryPhase(
		ctx,
		recoveryID,
		storage.SyncCopyChunks,
	))
	require.NoError(t, task.runBackupRestorationTasks(ctx, exec, true))
	require.Empty(t, task.state.FailedSourceTaskIds)
	require.NoError(t, store.CompleteRecoveryPhase(
		ctx,
		recoveryID,
		storage.SyncRestoreMetadata,
	))
	require.NoError(t, task.finalizeReferences(ctx, recoveryID))
	require.NoError(t, store.CompleteRecoveryPhase(
		ctx,
		recoveryID,
		storage.SyncFinalizeReferences,
	))
	for _, phase := range []uint32{
		storage.SyncImportChunks, storage.SyncImportMaps,
	} {
		done := false
		for !done {
			done, err = task.importBatch(ctx, exec, phase)
			require.NoError(t, err)
		}

		require.NoError(t, store.CompleteRecoveryPhase(ctx, recoveryID, phase))
	}

	// Cancellation retains the original ID, tables and phase.
	require.NoError(t, task.Cancel(ctx, exec))
	id, phase, err = store.AcquireRecovery(ctx, recoveryID, false)
	require.NoError(t, err)
	require.Equal(t, recoveryID, id)
	require.Equal(t, storage.SyncImportSnapshots, phase)
	_, _, err = store.AcquireRecovery(ctx, "without-continue", false)
	require.Error(t, err)
}
