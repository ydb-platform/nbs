package snapshots

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type restoreSnapshotMetadataReader struct {
	sources []resources.SnapshotBackupID
	objects map[string][]byte
	listErr error
	mutex   sync.Mutex
	reads   []string
}

func (r *restoreSnapshotMetadataReader) ListSnapshotMetadata(
	ctx context.Context,
) ([]resources.SnapshotBackupID, error) {

	return r.sources, r.listErr
}

func (r *restoreSnapshotMetadataReader) GetObject(
	ctx context.Context,
	key string,
) (persistence.S3Object, error) {

	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.reads = append(r.reads, key)
	data, ok := r.objects[key]
	if !ok {
		return persistence.S3Object{}, errors.NewRetriableErrorf("S3 failed")
	}

	return persistence.S3Object{Data: data}, nil
}

func restoreSnapshotMetadataContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.InfoLevel),
	)
}

func TestRestoreSnapshotMetadataTaskDiffAndIdempotency(t *testing.T) {
	ctx := restoreSnapshotMetadataContext()
	reader := &restoreSnapshotMetadataReader{
		sources: []resources.SnapshotBackupID{
			{SnapshotID: "existing", DiskID: "disk"},
			{SnapshotID: "one", DiskID: "disk"},
			{SnapshotID: "two", DiskID: "disk"},
			{SnapshotID: "bad", DiskID: "disk"},
			{SnapshotID: "one", DiskID: "disk"},
		},
		objects: make(map[string][]byte),
	}

	expected := make([]backup.SnapshotMeta, 0, 2)
	for _, id := range []string{"one", "two"} {
		meta := backup.SnapshotMeta{ID: id, FolderID: "folder", DiskID: "disk"}
		data, err := json.Marshal(meta)
		require.NoError(t, err)
		reader.objects[backup.SnapshotMetaKey("disk", id)] = data
		expected = append(expected, meta)
	}

	storage := resources_mocks.NewStorageMock()
	storage.On("ListSnapshotIDs", mock.Anything).
		Return([]string{"existing"}, nil).Once()
	storage.On(
		"RestoreSnapshotsMetadata",
		mock.Anything,
		mock.MatchedBy(
			func(batch []resources.SnapshotMeta) bool {
				return len(batch) == 2
			},
		),
	).Run(
		func(args mock.Arguments) {
			batch := args.Get(1).([]resources.SnapshotMeta)
			actual := make([]backup.SnapshotMeta, 0, len(batch))
			for _, meta := range batch {
				require.True(t, meta.Ready)
				require.True(t, meta.BackupCompleted)
				restored, err := backup.NewSnapshotMeta(meta)
				require.NoError(t, err)
				actual = append(actual, restored)
			}

			require.ElementsMatch(t, expected, actual)
		},
	).Return(nil).Once()
	task := &restoreSnapshotMetadataTask{
		storage:     storage,
		backupS3s:   []backup.SnapshotMetadataReader{reader},
		workerCount: 3,
		batchSize:   2,
	}

	require.NoError(t, task.Load(nil, nil))
	runErr := task.Run(ctx, nil)
	require.Error(t, runErr)
	require.True(t, errors.CanRetry(runErr))
	state, err := task.Save()
	require.NoError(t, err)
	// Restart after the commit: neither existing nor restored IDs are read.
	storage.On("ListSnapshotIDs", mock.Anything).
		Return([]string{"existing", "one", "two"}, nil).Once()
	resumed := &restoreSnapshotMetadataTask{
		storage:     storage,
		backupS3s:   []backup.SnapshotMetadataReader{reader},
		workerCount: 3,
		batchSize:   2,
	}

	require.NoError(t, resumed.Load(nil, state))
	reader.objects[backup.SnapshotMetaKey("disk", "bad")] = []byte(
		`{"id":"bad","disk_id":"disk"}`,
	)
	storage.On(
		"RestoreSnapshotsMetadata",
		mock.Anything,
		mock.MatchedBy(
			func(batch []resources.SnapshotMeta) bool {
				return len(batch) == 1 && batch[0].ID == "bad"
			},
		),
	).Return(nil).Once()
	require.NoError(t, resumed.Run(ctx, nil))
	storage.On("ListSnapshotIDs", mock.Anything).
		Return([]string{"existing", "one", "two", "bad"}, nil).Once()
	require.NoError(t, resumed.Run(ctx, nil))
	require.ElementsMatch(
		t,
		[]string{
			backup.SnapshotMetaKey("disk", "one"),
			backup.SnapshotMetaKey("disk", "two"),
			backup.SnapshotMetaKey("disk", "bad"),
			backup.SnapshotMetaKey("disk", "bad"),
		},
		reader.reads,
	)
	require.NoError(t, resumed.Cancel(ctx, nil))
	metadata, err := resumed.GetMetadata(ctx)
	require.NoError(t, err)
	require.NotNil(t, metadata)
	require.NotNil(t, resumed.GetResponse())
	storage.AssertExpectations(t)
}

func TestRestoreSnapshotMetadataTaskErrors(t *testing.T) {
	for _, stage := range []string{"list-s3", "list-ydb", "write-ydb"} {
		t.Run(
			stage,
			func(t *testing.T) {
				expected := errors.NewRetriableErrorf("injected error")
				data := []byte(`{"id":"one","disk_id":"disk"}`)
				reader := &restoreSnapshotMetadataReader{
					sources: []resources.SnapshotBackupID{
						{SnapshotID: "one", DiskID: "disk"},
					},
					objects: map[string][]byte{
						backup.SnapshotMetaKey("disk", "one"): data,
					},
				}

				storage := resources_mocks.NewStorageMock()
				switch stage {
				case "list-s3":
					storage.On("ListSnapshotIDs", mock.Anything).
						Return([]string(nil), nil).Once()
					reader.listErr = expected
				case "list-ydb":
					storage.On("ListSnapshotIDs", mock.Anything).
						Return([]string(nil), expected).Once()
				case "write-ydb":
					storage.On("ListSnapshotIDs", mock.Anything).
						Return([]string(nil), nil).Once()
					storage.On(
						"RestoreSnapshotsMetadata",
						mock.Anything,
						mock.Anything,
					).Return(expected).Once()
				}

				task := &restoreSnapshotMetadataTask{
					storage: storage,
					backupS3s: []backup.SnapshotMetadataReader{
						reader,
					},
					workerCount: 2,
					batchSize:   100,
				}

				require.NoError(t, task.Load(nil, nil))
				require.Same(
					t,
					expected,
					task.Run(restoreSnapshotMetadataContext(), nil),
				)
				storage.AssertExpectations(t)
			},
		)
	}
}

func TestRestoreSnapshotMetadataTaskRetriesCorruptBackup(t *testing.T) {
	reader := &restoreSnapshotMetadataReader{
		sources: []resources.SnapshotBackupID{
			{SnapshotID: "bad", DiskID: "disk"},
		},
		objects: map[string][]byte{
			backup.SnapshotMetaKey("disk", "bad"): []byte("{"),
		},
	}

	storage := resources_mocks.NewStorageMock()
	storage.On("ListSnapshotIDs", mock.Anything).
		Return([]string(nil), nil).Once()
	task := &restoreSnapshotMetadataTask{
		storage:     storage,
		backupS3s:   []backup.SnapshotMetadataReader{reader},
		workerCount: 2,
		batchSize:   100,
	}

	require.NoError(t, task.Load(nil, nil))
	err := task.Run(restoreSnapshotMetadataContext(), nil)
	require.Error(t, err)
	require.True(t, errors.CanRetry(err))
	storage.AssertExpectations(t)
	storage.AssertNotCalled(
		t,
		"RestoreSnapshotsMetadata",
		mock.Anything,
		mock.Anything,
	)
	require.Error(t, task.Load([]byte{0xff}, nil))
}

func TestRestoreSnapshotMetadataMultipleBackupsAndRetry(t *testing.T) {
	ctx := restoreSnapshotMetadataContext()
	first := &restoreSnapshotMetadataReader{
		sources: []resources.SnapshotBackupID{
			{
				SnapshotID: "existing",
				DiskID:     "disk",
			},
			{
				SnapshotID: "duplicate",
				DiskID:     "disk",
			},
			{
				SnapshotID: "duplicate",
				DiskID:     "disk",
			},
		},
	}

	second := &restoreSnapshotMetadataReader{
		// The fallback copy of duplicate is readable
		// even though it is not listed.
		sources: []resources.SnapshotBackupID{
			{
				SnapshotID: "second",
				DiskID:     "disk",
			},
			{
				SnapshotID: "existing",
				DiskID:     "disk",
			},
		},
		objects: make(map[string][]byte),
	}

	for _, id := range []string{"duplicate", "second"} {
		data, err := json.Marshal(
			backup.SnapshotMeta{
				ID:       id,
				FolderID: "read-only",
				DiskID:   "disk",
			},
		)
		require.NoError(t, err)
		second.objects[backup.SnapshotMetaKey("disk", id)] = data
	}

	storage := resources_mocks.NewStorageMock()
	storage.On("ListSnapshotIDs", mock.Anything).
		Return([]string{"existing"}, nil).Once()
	storage.On(
		"RestoreSnapshotsMetadata",
		mock.Anything,
		mock.MatchedBy(
			func(batch []resources.SnapshotMeta) bool {
				if len(batch) != 2 {
					return false
				}

				ids := map[string]bool{}
				for _, meta := range batch {
					if meta.FolderID != "read-only" {
						return false
					}

					ids[meta.ID] = true
				}

				return ids["duplicate"] && ids["second"]
			},
		),
	).Return(nil).Once()
	task := &restoreSnapshotMetadataTask{
		storage:     storage,
		backupS3s:   []backup.SnapshotMetadataReader{first, second},
		workerCount: 2,
		batchSize:   100,
	}

	require.NoError(t, task.Load(nil, nil))
	require.NoError(t, task.Run(ctx, nil))
	storage.On("ListSnapshotIDs", mock.Anything).
		Return([]string{"existing", "duplicate", "second"}, nil).Once()
	require.NoError(t, task.Run(ctx, nil))
	require.ElementsMatch(
		t,
		[]string{
			backup.SnapshotMetaKey("disk", "duplicate"),
			backup.SnapshotMetaKey(
				"disk",
				"second",
			),
		},
		first.reads,
	)
	require.Len(t, second.reads, 2)
	storage.AssertExpectations(t)
}
