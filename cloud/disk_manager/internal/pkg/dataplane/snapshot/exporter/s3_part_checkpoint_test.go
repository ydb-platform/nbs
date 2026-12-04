package exporter

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
)

type durablePartCheckpoint struct {
	mu          sync.Mutex
	parts       map[uint32]S3ManifestPart
	state       []byte
	interrupt   bool
	batchSizes  []int
	rejectParts bool
	partSaved   chan struct{}
	// Fails to save the completed state, as a worker that stops after it
	// publishes the manifest.
	failCompleted bool
}

func (c *durablePartCheckpoint) ReadParts(
	_ context.Context,
	after uint32,
	limit uint64,
) ([]S3ManifestPart, error) {

	c.mu.Lock()
	defer c.mu.Unlock()
	var parts []S3ManifestPart
	for number, part := range c.parts {
		if number > after {
			parts = append(parts, part)
		}
	}
	sort.Slice(parts, func(i, j int) bool {
		return parts[i].Number < parts[j].Number
	})
	if uint64(len(parts)) > limit {
		parts = parts[:int(limit)]
	}
	return parts, nil
}

func (c *durablePartCheckpoint) Save(
	_ context.Context,
	state *S3ExportState,
	parts []S3ManifestPart,
) error {

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(parts) != 0 && c.rejectParts {
		return task_errors.NewRetriableErrorf("checkpoint unavailable")
	}
	if state.Completed && c.failCompleted {
		return task_errors.NewRetriableErrorf("worker stopped")
	}
	for _, part := range parts {
		c.parts[part.Number] = part
	}
	compact := *state
	compact.Manifest.Parts = nil
	var err error
	c.state, err = json.Marshal(compact)
	if err != nil {
		return err
	}
	if len(parts) != 0 {
		c.batchSizes = append(c.batchSizes, len(parts))
		if c.partSaved != nil {
			close(c.partSaved)
			c.partSaved = nil
		}
		if c.interrupt {
			return task_errors.NewInterruptExecutionError()
		}
	}
	return nil
}

func TestS3ExternalCheckpointFailureDoesNotPublishManifest(t *testing.T) {
	source := &s3TestSource{meta: storage.SnapshotMeta{
		ID: "snapshot", Ready: true, Size: 4 * chunkSize, ChunkCount: 4,
	}}
	destination := newS3TestDestination()
	checkpoint := &durablePartCheckpoint{
		parts: make(map[uint32]S3ManifestPart), rejectParts: true,
	}
	options := s3TestOptions()
	options.CheckpointPartCount = 16
	_, err := ExportToS3WithCheckpoint(
		newContext(), source, "snapshot", destination, options,
		&S3ExportState{}, checkpoint,
	)
	require.Error(t, err)
	require.Empty(t, checkpoint.parts)
	require.NotContains(t, destination.objects, "parent/manifest.json")
	var resumed S3ExportState
	require.NoError(t, json.Unmarshal(checkpoint.state, &resumed))
	checkpoint.rejectParts = false
	manifest, err := ExportToS3WithCheckpoint(
		newContext(), source, "snapshot", destination, options, &resumed,
		checkpoint,
	)
	require.NoError(t, err)
	require.NoError(t, validateS3Manifest(manifest))
	// Unconfirmed PUTs must be repeated, even if the target accepted them.
	for _, part := range manifest.Parts {
		var count int
		for _, upload := range destination.uploads {
			if upload.key == "parent/"+part.Key {
				count++
			}
		}
		require.Equal(t, 2, count)
	}
}

func TestS3ExternalCheckpointResumesWithoutPartsInState(t *testing.T) {
	source := &s3TestSource{meta: storage.SnapshotMeta{
		ID: "snapshot", Ready: true, Size: 4 * chunkSize, ChunkCount: 4,
	}}
	destination := newS3TestDestination()
	checkpoint := &durablePartCheckpoint{
		parts: make(map[uint32]S3ManifestPart), interrupt: true,
	}
	options := s3TestOptions()
	options.Compression = "none"
	_, err := ExportToS3WithCheckpoint(
		newContext(), source, "snapshot", destination, options,
		&S3ExportState{}, checkpoint,
	)
	require.Error(t, err)
	require.Len(t, checkpoint.parts, 1)
	require.NotContains(t, destination.objects, "parent/manifest.json")
	var resumed S3ExportState
	require.NoError(t, json.Unmarshal(checkpoint.state, &resumed))
	require.Empty(t, resumed.Manifest.Parts)
	var reused S3ManifestPart
	for _, part := range checkpoint.parts {
		reused = part
	}
	checkpoint.interrupt = false
	manifest, err := ExportToS3WithCheckpoint(
		newContext(), source, "snapshot", destination, options, &resumed,
		checkpoint,
	)
	require.NoError(t, err)
	require.True(t, resumed.Completed)
	require.NoError(t, validateS3Manifest(manifest))
	var putCount int
	for _, upload := range destination.uploads {
		if upload.key == "parent/"+reused.Key {
			putCount++
		}
	}
	require.Equal(t, 1, putCount)
	require.Contains(t, destination.objects, "parent/manifest.json")
	require.Len(t, checkpoint.parts, int(manifest.PartCount))
	require.NoError(t, json.Unmarshal(checkpoint.state, &resumed))
	require.Empty(t, resumed.Manifest.Parts)
}

func TestS3ExternalCheckpointFlushesPartialBatchBeforeManifest(t *testing.T) {
	source := &s3TestSource{meta: storage.SnapshotMeta{
		ID: "snapshot", Ready: true, Size: 4 * chunkSize, ChunkCount: 4,
	}}
	destination := newS3TestDestination()
	checkpoint := &durablePartCheckpoint{parts: make(map[uint32]S3ManifestPart)}
	destination.put = func(key string, _ []byte) error {
		if strings.HasSuffix(key, "manifest.json") {
			checkpoint.mu.Lock()
			defer checkpoint.mu.Unlock()
			require.Len(t, checkpoint.parts, 2)
		}
		return nil
	}
	options := s3TestOptions()
	options.CheckpointPartCount = 16
	manifest, err := ExportToS3WithCheckpoint(
		newContext(), source, "snapshot", destination, options,
		&S3ExportState{}, checkpoint,
	)
	require.NoError(t, err)
	require.NoError(t, validateS3Manifest(manifest))
	var total int
	for _, size := range checkpoint.batchSizes {
		require.LessOrEqual(t, size, 16)
		total += size
	}
	require.Equal(t, 2, total)
}

func TestS3ExternalCheckpointFlushesAtConfiguredInterval(t *testing.T) {
	source := &s3TestSource{meta: storage.SnapshotMeta{
		ID: "snapshot", Ready: true, Size: 4 * chunkSize, ChunkCount: 4,
	}}
	partSaved := make(chan struct{})
	checkpoint := &durablePartCheckpoint{
		parts: make(map[uint32]S3ManifestPart), partSaved: partSaved,
	}
	ctx, cancel := context.WithTimeout(newContext(), 750*time.Millisecond)
	defer cancel()
	destination := newS3TestDestination()
	uploads := 0
	destination.put = func(key string, _ []byte) error {
		if strings.Contains(key, "part-") {
			uploads++
		}
		if uploads == 2 {
			// The export cannot finish the batch until the timer saves part one.
			select {
			case <-partSaved:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	options := s3TestOptions()
	options.Compression = "none"
	options.UploadWorkerCount = 1
	options.CheckpointPartCount = 16
	options.CheckpointInterval = 10 * time.Millisecond
	manifest, err := ExportToS3WithCheckpoint(
		ctx, source, "snapshot", destination, options,
		&S3ExportState{}, checkpoint,
	)
	require.NoError(t, err)
	require.NoError(t, validateS3Manifest(manifest))
	require.Equal(t, []int{1, 1}, checkpoint.batchSizes)
}

func TestS3ExternalCheckpointUsesConfiguredBatchSize(t *testing.T) {
	source := &s3TestSource{meta: storage.SnapshotMeta{
		ID: "snapshot", Ready: true, Size: 8 * chunkSize, ChunkCount: 8,
	}}
	checkpoint := &durablePartCheckpoint{parts: make(map[uint32]S3ManifestPart)}
	options := s3TestOptions()
	options.Compression = "none"
	options.CheckpointPartCount = 3
	options.CheckpointInterval = time.Hour
	manifest, err := ExportToS3WithCheckpoint(
		newContext(), source, "snapshot", newS3TestDestination(), options,
		&S3ExportState{}, checkpoint,
	)
	require.NoError(t, err)
	require.NoError(t, validateS3Manifest(manifest))
	require.Equal(t, []int{3, 1}, checkpoint.batchSizes)
}

// The snapshot is ready at the start of the export and after the first part is
// read. It stops being ready once deleted is closed.
type deletedS3Source struct {
	*s3TestSource
	deleted  <-chan struct{}
	notReady error
	checks   atomic.Int32
}

func (s *deletedS3Source) CheckSnapshotReady(
	ctx context.Context,
	snapshotID string,
) (storage.SnapshotMeta, error) {

	if s.checks.Add(1) <= 2 {
		return s.meta, nil
	}

	select {
	case <-s.deleted:
		return storage.SnapshotMeta{}, s.notReady
	case <-ctx.Done():
		return storage.SnapshotMeta{}, ctx.Err()
	}
}

func TestS3ExportFailsWhenSnapshotIsDeletedDuringExport(t *testing.T) {
	// The snapshot is deleted after the first of its two parts is confirmed.
	partSaved := make(chan struct{})
	checkpoint := &durablePartCheckpoint{
		parts:     make(map[uint32]S3ManifestPart),
		partSaved: partSaved,
	}

	source := &deletedS3Source{
		s3TestSource: &s3TestSource{
			meta: storage.SnapshotMeta{
				ID:         "snapshot",
				Ready:      true,
				Size:       4 * chunkSize,
				ChunkCount: 4,
			},
		},
		deleted: partSaved,
		notReady: task_errors.NewSilentNonRetriableErrorf(
			"snapshot is not ready",
		),
	}

	ctx, cancel := context.WithTimeout(newContext(), time.Minute)
	defer cancel()

	destination := newS3TestDestination()
	options := s3TestOptions()
	options.CheckpointPartCount = 1
	options.CheckpointInterval = time.Hour

	_, err := ExportToS3WithCheckpoint(
		ctx,
		source,
		"snapshot",
		destination,
		options,
		&S3ExportState{},
		checkpoint,
	)
	require.ErrorIs(t, err, source.notReady)
	require.False(t, task_errors.CanRetry(err))

	// The part read after the deletion is neither uploaded nor confirmed.
	require.Len(t, destination.uploads, 1)
	require.Len(t, checkpoint.parts, 1)
	require.NotContains(t, destination.objects, "parent/manifest.json")
}

func TestS3ExportRejectsSnapshotCreatedAgainWithSameID(t *testing.T) {
	firstCreatingAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	newSource := func(creatingAt time.Time) *s3TestSource {
		return &s3TestSource{
			meta: storage.SnapshotMeta{
				ID:         "snapshot",
				CreatingAt: creatingAt,
				Ready:      true,
				Size:       4 * chunkSize,
				ChunkCount: 4,
			},
		}
	}

	options := s3TestOptions()
	options.CheckpointPartCount = 1
	options.CheckpointInterval = time.Hour

	// The export of the first snapshot stops after its first part is
	// confirmed.
	checkpoint := &durablePartCheckpoint{
		parts:     make(map[uint32]S3ManifestPart),
		interrupt: true,
	}
	destination := newS3TestDestination()
	_, err := ExportToS3WithCheckpoint(
		newContext(),
		newSource(firstCreatingAt),
		"snapshot",
		destination,
		options,
		&S3ExportState{},
		checkpoint,
	)
	require.Error(t, err)
	require.Len(t, checkpoint.parts, 1)

	// The creation time survives the serialized task state.
	var resumed S3ExportState
	require.NoError(t, json.Unmarshal(checkpoint.state, &resumed))
	require.NotNil(t, resumed.SourceCreatingAt)
	require.True(t, firstCreatingAt.Equal(*resumed.SourceCreatingAt))

	// The snapshot is deleted and created again with the same ID and the same
	// geometry before the export resumes.
	checkpoint.interrupt = false
	uploads := len(destination.uploads)
	_, err = ExportToS3WithCheckpoint(
		newContext(),
		newSource(firstCreatingAt.Add(time.Hour)),
		"snapshot",
		destination,
		options,
		&resumed,
		checkpoint,
	)
	require.ErrorContains(t, err, "created again")
	require.False(t, task_errors.CanRetry(err))
	require.Len(t, destination.uploads, uploads)
	require.Len(t, checkpoint.parts, 1)
	require.NotContains(t, destination.objects, "parent/manifest.json")
}

// The snapshot is created again with the same ID after the export reads its
// first part.
type recreatedS3Source struct {
	*s3TestSource
	checks atomic.Int32
}

func (s *recreatedS3Source) CheckSnapshotReady(
	ctx context.Context,
	snapshotID string,
) (storage.SnapshotMeta, error) {

	meta := s.meta
	if s.checks.Add(1) > 2 {
		meta.CreatingAt = meta.CreatingAt.Add(time.Hour)
	}

	return meta, nil
}

func TestS3ExportFailsWhenSnapshotIsCreatedAgainDuringExport(t *testing.T) {
	source := &recreatedS3Source{
		s3TestSource: &s3TestSource{
			meta: storage.SnapshotMeta{
				ID:         "snapshot",
				CreatingAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
				Ready:      true,
				Size:       4 * chunkSize,
				ChunkCount: 4,
			},
		},
	}
	checkpoint := &durablePartCheckpoint{
		parts: make(map[uint32]S3ManifestPart),
	}

	options := s3TestOptions()
	options.UploadWorkerCount = 1
	options.CheckpointPartCount = 1
	options.CheckpointInterval = time.Hour

	destination := newS3TestDestination()
	_, err := ExportToS3WithCheckpoint(
		newContext(),
		source,
		"snapshot",
		destination,
		options,
		&S3ExportState{},
		checkpoint,
	)
	require.ErrorContains(t, err, "created again")
	require.False(t, task_errors.CanRetry(err))
	require.NotContains(t, destination.objects, "parent/manifest.json")
	require.LessOrEqual(t, len(checkpoint.parts), 1)
}

// Fails the snapshot check with checkErr once a chunk read has failed.
type failedReadS3Source struct {
	*s3TestSource
	checkErr error
	failed   atomic.Bool
}

func (s *failedReadS3Source) CheckSnapshotReady(
	ctx context.Context,
	snapshotID string,
) (storage.SnapshotMeta, error) {

	if s.failed.Load() && s.checkErr != nil {
		return storage.SnapshotMeta{}, s.checkErr
	}

	return s.s3TestSource.CheckSnapshotReady(ctx, snapshotID)
}

func TestS3ExportReportsDeletionWhenChunkReadFails(t *testing.T) {
	readErr := task_errors.NewNonRetriableErrorf("chunk not found")
	notReady := task_errors.NewSilentNonRetriableError(
		&storage.SnapshotNotReadyError{
			SnapshotID: "snapshot",
			Reason:     "not ready",
		},
	)
	unavailable := task_errors.NewRetriableErrorf("storage is unavailable")
	unparsed := task_errors.NewNonRetriableErrorf("failed to parse row")

	testCases := []struct {
		name     string
		checkErr error
		expected error
	}{
		{name: "snapshot is deleted", checkErr: notReady, expected: notReady},
		{name: "snapshot is ready", expected: readErr},
		{name: "check fails", checkErr: unavailable, expected: readErr},
		{name: "row is not parsed", checkErr: unparsed, expected: readErr},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The chunk map is read before the snapshot data is deleted, and
			// the chunk itself after that.
			source := &failedReadS3Source{
				s3TestSource: &s3TestSource{
					meta: storage.SnapshotMeta{
						ID:         "snapshot",
						Ready:      true,
						Size:       2 * chunkSize,
						ChunkCount: 2,
					},
					entries: []storage.ChunkMapEntry{
						{ChunkIndex: 0, ChunkID: "chunk"},
					},
				},
				checkErr: tc.checkErr,
			}
			source.readHook = func(context.Context, *common.Chunk) error {
				source.failed.Store(true)
				return readErr
			}

			checkpoint := &durablePartCheckpoint{
				parts: make(map[uint32]S3ManifestPart),
			}
			destination := newS3TestDestination()

			_, err := ExportToS3WithCheckpoint(
				newContext(),
				source,
				"snapshot",
				destination,
				s3TestOptions(),
				&S3ExportState{},
				checkpoint,
			)
			require.ErrorIs(t, err, tc.expected)
			require.Empty(t, checkpoint.parts)
			require.NotContains(t, destination.objects, "parent/manifest.json")
		})
	}
}
