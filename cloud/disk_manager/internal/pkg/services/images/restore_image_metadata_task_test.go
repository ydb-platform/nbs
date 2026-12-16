package images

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

type restoreImageMetadataReader struct {
	sources []string
	objects map[string][]byte
	listErr error
	mutex   sync.Mutex
	reads   []string
}

func (r *restoreImageMetadataReader) ListImageMetadata(
	ctx context.Context,
) ([]string, error) {

	return r.sources, r.listErr
}

func (r *restoreImageMetadataReader) GetObject(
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

func restoreImageMetadataContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.InfoLevel),
	)
}

func TestRestoreImageMetadataTaskDiffAndIdempotency(t *testing.T) {
	ctx := restoreImageMetadataContext()
	reader := &restoreImageMetadataReader{
		sources: []string{"existing", "one", "two", "bad", "one"},
		objects: make(map[string][]byte),
	}

	expected := make([]backup.ImageMeta, 0, 2)
	for _, id := range []string{"one", "two"} {
		meta := backup.ImageMeta{ID: id, FolderID: "folder"}
		data, err := json.Marshal(meta)
		require.NoError(t, err)
		reader.objects[backup.ImageMetaKey(id)] = data
		expected = append(expected, meta)
	}

	storage := resources_mocks.NewStorageMock()
	storage.On("ListImageIDs", mock.Anything).
		Return([]string{"existing"}, nil).Once()
	storage.On(
		"RestoreImagesMetadata",
		mock.Anything,
		mock.MatchedBy(
			func(batch []resources.ImageMeta) bool {
				return len(batch) == 2
			},
		),
	).Run(
		func(args mock.Arguments) {
			batch := args.Get(1).([]resources.ImageMeta)
			actual := make([]backup.ImageMeta, 0, len(batch))
			for _, meta := range batch {
				require.True(t, meta.Ready)
				require.True(t, meta.BackupCompleted)
				restored, err := backup.NewImageMeta(meta)
				require.NoError(t, err)
				actual = append(actual, restored)
			}

			require.ElementsMatch(t, expected, actual)
		},
	).Return(nil).Once()
	task := &restoreImageMetadataTask{
		storage:     storage,
		backupS3s:   []backup.ImageMetadataReader{reader},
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
	storage.On("ListImageIDs", mock.Anything).
		Return([]string{"existing", "one", "two"}, nil).Once()
	resumed := &restoreImageMetadataTask{
		storage:     storage,
		backupS3s:   []backup.ImageMetadataReader{reader},
		workerCount: 3,
		batchSize:   2,
	}

	require.NoError(t, resumed.Load(nil, state))
	reader.objects[backup.ImageMetaKey("bad")] = []byte(
		`{"id":"bad","disk_id":"disk"}`,
	)
	storage.On(
		"RestoreImagesMetadata",
		mock.Anything,
		mock.MatchedBy(
			func(batch []resources.ImageMeta) bool {
				return len(batch) == 1 && batch[0].ID == "bad"
			},
		),
	).Return(nil).Once()
	require.NoError(t, resumed.Run(ctx, nil))
	storage.On("ListImageIDs", mock.Anything).
		Return([]string{"existing", "one", "two", "bad"}, nil).Once()
	require.NoError(t, resumed.Run(ctx, nil))
	require.ElementsMatch(
		t,
		[]string{
			backup.ImageMetaKey("one"),
			backup.ImageMetaKey("two"),
			backup.ImageMetaKey("bad"),
			backup.ImageMetaKey("bad"),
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

func TestRestoreImageMetadataTaskErrors(t *testing.T) {
	for _, stage := range []string{"list-s3", "list-ydb", "write-ydb"} {
		t.Run(
			stage,
			func(t *testing.T) {
				expected := errors.NewRetriableErrorf("injected error")
				data := []byte(`{"id":"one","disk_id":"disk"}`)
				reader := &restoreImageMetadataReader{
					sources: []string{"one"},
					objects: map[string][]byte{
						backup.ImageMetaKey("one"): data,
					},
				}

				storage := resources_mocks.NewStorageMock()
				switch stage {
				case "list-s3":
					storage.On("ListImageIDs", mock.Anything).
						Return([]string(nil), nil).Once()
					reader.listErr = expected
				case "list-ydb":
					storage.On("ListImageIDs", mock.Anything).
						Return([]string(nil), expected).Once()
				case "write-ydb":
					storage.On("ListImageIDs", mock.Anything).
						Return([]string(nil), nil).Once()
					storage.On(
						"RestoreImagesMetadata",
						mock.Anything,
						mock.Anything,
					).Return(expected).Once()
				}

				task := &restoreImageMetadataTask{
					storage:     storage,
					backupS3s:   []backup.ImageMetadataReader{reader},
					workerCount: 2,
					batchSize:   100,
				}

				require.NoError(t, task.Load(nil, nil))
				require.Same(
					t,
					expected,
					task.Run(restoreImageMetadataContext(), nil),
				)
				storage.AssertExpectations(t)
			},
		)
	}
}

func TestRestoreImageMetadataTaskRetriesCorruptBackup(t *testing.T) {
	reader := &restoreImageMetadataReader{
		sources: []string{"bad"},
		objects: map[string][]byte{backup.ImageMetaKey("bad"): []byte("{")},
	}

	storage := resources_mocks.NewStorageMock()
	storage.On("ListImageIDs", mock.Anything).
		Return([]string(nil), nil).Once()
	task := &restoreImageMetadataTask{
		storage:     storage,
		backupS3s:   []backup.ImageMetadataReader{reader},
		workerCount: 2,
		batchSize:   100,
	}

	require.NoError(t, task.Load(nil, nil))
	err := task.Run(restoreImageMetadataContext(), nil)
	require.Error(t, err)
	require.True(t, errors.CanRetry(err))
	storage.AssertExpectations(t)
	storage.AssertNotCalled(
		t,
		"RestoreImagesMetadata",
		mock.Anything,
		mock.Anything,
	)
	require.Error(t, task.Load([]byte{0xff}, nil))
}

func TestRestoreImageMetadataMultipleBackupsAndRetry(t *testing.T) {
	ctx := restoreImageMetadataContext()
	first := &restoreImageMetadataReader{
		sources: []string{
			"existing",
			"duplicate",
			"duplicate",
		},
	}

	second := &restoreImageMetadataReader{
		// The fallback copy of duplicate is readable
		// even though it is not listed.
		sources: []string{"second", "existing"},
		objects: make(map[string][]byte),
	}

	for _, id := range []string{"duplicate", "second"} {
		data, err := json.Marshal(
			backup.ImageMeta{
				ID:       id,
				FolderID: "read-only",
			},
		)
		require.NoError(t, err)
		second.objects[backup.ImageMetaKey(id)] = data
	}

	storage := resources_mocks.NewStorageMock()
	storage.On("ListImageIDs", mock.Anything).
		Return([]string{"existing"}, nil).Once()
	storage.On(
		"RestoreImagesMetadata",
		mock.Anything,
		mock.MatchedBy(
			func(batch []resources.ImageMeta) bool {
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
	task := &restoreImageMetadataTask{
		storage:     storage,
		backupS3s:   []backup.ImageMetadataReader{first, second},
		workerCount: 2,
		batchSize:   100,
	}

	require.NoError(t, task.Load(nil, nil))
	require.NoError(t, task.Run(ctx, nil))
	storage.On("ListImageIDs", mock.Anything).
		Return([]string{"existing", "duplicate", "second"}, nil).Once()
	require.NoError(t, task.Run(ctx, nil))
	require.ElementsMatch(
		t,
		[]string{
			backup.ImageMetaKey("duplicate"),
			backup.ImageMetaKey("second"),
		},
		first.reads,
	)
	require.Len(t, second.reads, 2)
	storage.AssertExpectations(t)
}
