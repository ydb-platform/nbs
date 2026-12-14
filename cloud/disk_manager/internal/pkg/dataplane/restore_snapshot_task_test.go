package dataplane

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	common_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_metrics_mocks "github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

type recoveryTestStore struct {
	recoveryBackup
	objects map[string][]byte
}

func (s *recoveryTestStore) GetObject(
	_ context.Context,
	key string,
) (persistence.S3Object, error) {

	data, ok := s.objects[key]

	if !ok {
		return persistence.S3Object{}, errors.NewNonRetriableErrorf("missing %s", key)
	}

	return persistence.S3Object{Data: data}, nil
}

type recoveryTestStorage struct {
	storage.RestoreStorage
	chunks                 map[uint32]string
	meta                   storage.SnapshotMeta
	ready                  bool
	shouldProceedRestoring bool
	finished               bool
	cancelled              bool
	failWrite              bool
	writes                 int
}

func (s *recoveryTestStorage) RestoreSnapshot(
	ctx context.Context,
	id, owner string,
	readMetadata func(context.Context) (storage.SnapshotMeta, time.Time, error),
) (bool, error) {

	if s.ready {
		return false, nil
	}

	meta, _, err := readMetadata(ctx)
	if err != nil {
		return false, err
	}

	s.meta = meta

	return s.shouldProceedRestoring, nil
}

func (s *recoveryTestStorage) WriteRestoreChunkMap(
	_ context.Context,
	_, _ string,
	chunks []string,
	_ int,
) error {

	s.writes++

	if s.failWrite && s.writes == 1 {
		return fmt.Errorf("write failed")
	}

	for i, c := range chunks {
		s.chunks[uint32(i)] = c
	}

	return nil
}

func (s *recoveryTestStorage) SnapshotRestored(context.Context, string, string) error {
	s.finished = true

	return nil
}

func (s *recoveryTestStorage) CancelRestore(
	context.Context,
	string,
	string,
	int,
) error {

	s.cancelled = true
	s.chunks = map[uint32]string{}

	return nil
}

type recoveryTestExecution struct {
	tasks.ExecutionContext
	saves int
}

func (e *recoveryTestExecution) GetTaskID() string {
	return "restore-owner"
}

func (e *recoveryTestExecution) SaveState(context.Context) error {
	e.saves++

	return nil
}

func newRestoreDataTest(
	t *testing.T,
	kind protos.BackupSourceKind,
) (*restoreSnapshotDataTask, *recoveryTestStorage, *recoveryTestExecution) {

	meta := backup.SnapshotMeta{
		ID:         "snapshot",
		DiskID:     "disk",
		CreatingAt: time.Unix(10, 0),
		Size:       3 * uint64(chunkSize),
	}
	request := &protos.RestoreSnapshotDataRequest{
		RecoveryId:   "recovery",
		BackupSource: restoreTestBackupConfig(),
		SnapshotId:   meta.ID,
		DiskId:       "disk",
		Kind:         kind,
	}
	key, err := restoreMetaKey(request)
	require.NoError(t, err)

	data, err := json.Marshal(meta)
	require.NoError(t, err)

	if kind == protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE {
		data, err = json.Marshal(
			backup.ImageMeta{
				ID:         meta.ID,
				SrcDiskID:  "disk",
				CreatingAt: meta.CreatingAt,
				Size:       meta.Size,
			},
		)
		require.NoError(t, err)
	}

	chunkMap, err := proto.Marshal(&protos.BackupChunkMap{ChunkIds: []string{"shared", "", "shared"}})
	require.NoError(t, err)

	store := &recoveryTestStore{
		objects: map[string][]byte{
			key:                         data,
			backup.ChunkMapKey(meta.ID): chunkMap,
		},
	}
	st := &recoveryTestStorage{
		shouldProceedRestoring: true,
		chunks:                 map[uint32]string{},
	}

	return &restoreSnapshotDataTask{
		backupReader: store,
		backupFactory: func(
			*backup_config.ReadOnlySnapshotStorageBackupConfig,
		) (recoveryBackup, error) {

			return store, nil
		},
		storageFactory: func(string) (storage.RestoreStorage, error) {
			return st, nil
		},
		batchSize: 2,
		request:   request,
		state:     &protos.RestoreSnapshotDataTaskState{},
	}, st, &recoveryTestExecution{}
}

func TestRestoreSnapshotDataReplay(t *testing.T) {
	for _, kind := range []protos.BackupSourceKind{protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT, protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE} {
		t.Run(kind.String(), func(t *testing.T) {
			task, st, exec := newRestoreDataTest(t, kind)
			st.failWrite = true
			require.Error(t, task.Run(newContext(), exec))
			require.False(t, st.finished)

			st.failWrite = false
			require.NoError(t, task.Run(newContext(), exec))
			require.True(t, st.finished)
			require.Equal(t, map[uint32]string{
				0: "shared",
				1: "",
				2: "shared",
			}, st.chunks)
			require.Equal(t, "disk", st.meta.Disk.DiskId)
			require.Empty(t, st.meta.BaseSnapshotID)
			require.Zero(t, exec.saves)
			require.Equal(t, 2, st.writes)
		})
	}
}

func TestRestoreSnapshotDataReadySkipsBackup(t *testing.T) {
	task, st, exec := newRestoreDataTest(t, protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT)
	st.ready = true
	task.backupReader = nil
	require.NoError(t, task.Run(newContext(), exec))
	require.Empty(t, st.meta.ID)
	require.Zero(t, st.writes)
	require.Zero(t, exec.saves)
}

func TestRestoreSnapshotDataMissingBackupHasNoWrites(t *testing.T) {
	task, st, exec := newRestoreDataTest(t, protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT)
	task.backupFactory = func(
		*backup_config.ReadOnlySnapshotStorageBackupConfig,
	) (recoveryBackup, error) {

		return nil, errors.NewNonRetriableErrorf("source unavailable")
	}

	err := task.Run(newContext(), exec)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.Empty(t, st.meta.ID)
	require.Zero(t, st.writes)
}

func TestRestoreSnapshotDataInvalidBackupHasNoWrites(t *testing.T) {
	task, st, exec := newRestoreDataTest(t, protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT)
	delete(
		task.backupReader.(*recoveryTestStore).objects,
		backup.ChunkMapKey("snapshot"),
	)
	require.Error(t, task.Run(newContext(), exec))
	require.Zero(t, st.writes)
	require.NoError(t, task.Cancel(newContext(), exec))
	require.False(t, st.cancelled)
}

func TestRestoreBackupChunkObjects(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprint(encrypted), func(t *testing.T) {
			var mu sync.Mutex
			var body []byte
			var headers http.Header
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()

				if r.Method == http.MethodPut {
					var err error
					body, err = io.ReadAll(r.Body)
					if err != nil {
						w.WriteHeader(500)

						return
					}

					headers = r.Header.Clone()

					return
				}

				for key, values := range headers {
					if len(key) >= 11 && key[:11] == "X-Amz-Meta-" {
						for _, value := range values {
							w.Header().Add(key, value)
						}
					}
				}

				_, _ = w.Write(body)
			}))
			defer server.Close()

			client, err := persistence.NewS3Client(
				server.URL,
				"region",
				persistence.NewS3Credentials("id", "secret"),
				time.Second,
				tasks_metrics_mocks.NewIgnoreUnknownCallsRegistryMock(),
				0,   // maxRetriableErrorCount
				nil, // availabilityMonitoring
				nil, // tokenProvider
				0,   // maxIdleConnsPerHost
			)
			require.NoError(t, err)

			var kek []byte
			keyID := ""

			if encrypted {
				kek = make([]byte, 32)
				keyID = "key"
			}

			store, err := backup.NewS3(
				client,
				"bucket",
				"backup-prefix",
				keyID,
				kek,
				0, // uploadBytesPerSecond
				common_metrics.NewEmptyRegistry(),
			)
			require.NoError(t, err)

			dek, err := store.EnsureEncryptedDEK(nil)
			require.NoError(t, err)

			source := common.Chunk{
				ID:   "chunk",
				Data: []byte("snapshot payload"),
			}
			object := chunks.NewS3Object(chunks.ChunkBlob{
				Data:     source.Data,
				Checksum: source.Checksum(),
			})
			require.NoError(
				t,
				store.PutObject(newContext(), backup.ChunkKey(source.ID), dek, object),
			)

			object, err = store.GetObject(newContext(), backup.ChunkKey(source.ID))
			require.NoError(t, err)
			require.Equal(t, source.Data, object.Data)

		})
	}
}

func TestRestoreSnapshotDataRejectsInvalidMetadata(t *testing.T) {
	for _, data := range []string{`invalid`, `{"ID":"other"}`, `{"ID":"snapshot","DiskID":"other"}`} {
		task, st, exec := newRestoreDataTest(t, protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT)
		store := task.backupReader.(*recoveryTestStore)
		key, err := restoreMetaKey(task.request)
		require.NoError(t, err)

		store.objects[key] = []byte(data)
		require.Error(t, task.Run(newContext(), exec))
		require.Empty(t, st.meta.ID)
		require.Zero(t, st.writes)
	}
}

func TestRestoreSnapshotDataStateIsEmpty(t *testing.T) {
	task, _, _ := newRestoreDataTest(t, protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT)
	request, err := proto.Marshal(task.request)
	require.NoError(t, err)
	require.NoError(t, task.Load(request, nil))

	state, err := task.Save()
	require.NoError(t, err)
	require.Empty(t, state)
}

// Test setup uses the same public key constructors as the backup writer.
func restoreMetaKey(r *protos.RestoreSnapshotDataRequest) (string, error) {
	if r.Kind == protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE {
		return backup.ImageMetaKey(r.SnapshotId), nil
	}

	return backup.SnapshotMetaKey(r.DiskId, r.SnapshotId), nil
}

func TestRestoreSnapshotDataRequiresRecoveryID(t *testing.T) {
	task, st, exec := newRestoreDataTest(
		t, protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
	)
	task.request.RecoveryId = ""
	require.Error(t, task.Run(newContext(), exec))
	require.Zero(t, st.writes)
	require.NoError(t, task.Load(nil, nil))
	require.Error(t, task.Run(newContext(), exec))
	require.NoError(t, task.Cancel(newContext(), exec))
	require.False(t, st.cancelled)
}

func restoreTestBackupConfig() *backup_config.ReadOnlySnapshotStorageBackupConfig {
	return &backup_config.ReadOnlySnapshotStorageBackupConfig{
		S3Config: &persistence_config.S3Config{
			Endpoint: proto.String("http://backup"),
			Region:   proto.String("test"),
		},
		S3Bucket: proto.String("backup"),
	}
}
