package scrub

import (
	"context"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	tasks_common "github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

var testNow = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

const testMinAge = 24 * time.Hour

func init() {
	// No pause before the read of the table is resumed.
	readResumeDelay = 0
}

func oldObject(chunkID string, size uint64) backup.ChunkObject {
	return backup.ChunkObject{
		ChunkID:      chunkID,
		Size:         size,
		LastModified: testNow.Add(-48 * time.Hour),
	}
}

func youngObject(chunkID string, size uint64) backup.ChunkObject {
	return backup.ChunkObject{
		ChunkID:      chunkID,
		Size:         size,
		LastModified: testNow.Add(-time.Hour),
	}
}

////////////////////////////////////////////////////////////////////////////////

// Lists its objects in ID order, pageSize at a time whatever the limit is.
type fakeLister struct {
	objects  []backup.ChunkObject
	pageSize int
}

func (l *fakeLister) ListChunks(
	ctx context.Context,
	idPrefix string,
	afterChunkID string,
	limit int,
) ([]backup.ChunkObject, bool, error) {

	var matched []backup.ChunkObject
	for _, object := range l.objects {
		if strings.HasPrefix(object.ChunkID, idPrefix) &&
			object.ChunkID > afterChunkID {

			matched = append(matched, object)
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		return matched[i].ChunkID < matched[j].ChunkID
	})

	pageSize := limit
	if l.pageSize != 0 && l.pageSize < pageSize {
		pageSize = l.pageSize
	}
	if len(matched) > pageSize {
		return matched[:pageSize], true, nil
	}
	return matched, false, nil
}

////////////////////////////////////////////////////////////////////////////////

type fakeFollowerStorage struct {
	// What the stream of the follower chunks table returns.
	rows []storage.FollowerChunk
	// The stream fails with it after the rows.
	readErr error
	// The first read breaks with a retriable error after this many rows; the
	// reads after it do not break.
	firstReadBreaksAfter int

	mutex sync.Mutex
	// afterChunkID of every read, in order.
	readsAfter []string
	// The table at the time of a lookup; nil means the same as rows.
	current map[string]bool
	// The delete queue.
	toDelete []string
}

func (s *fakeFollowerStorage) ReadFollowerChunks(
	ctx context.Context,
	idPrefix string,
	afterChunkID string,
) (<-chan storage.FollowerChunk, <-chan error) {

	rows := make(chan storage.FollowerChunk)
	errs := make(chan error, 1)

	s.mutex.Lock()
	s.readsAfter = append(s.readsAfter, afterChunkID)
	breakAfter := 0
	if len(s.readsAfter) == 1 {
		breakAfter = s.firstReadBreaksAfter
	}
	s.mutex.Unlock()

	go func() {
		defer close(rows)
		defer close(errs)

		sent := 0
		for _, row := range s.rows {
			if !strings.HasPrefix(row.ChunkID, idPrefix) ||
				row.ChunkID <= afterChunkID {

				continue
			}

			if breakAfter != 0 && sent == breakAfter {
				errs <- errors.NewRetriableErrorf("stream is broken")
				return
			}

			select {
			case rows <- row:
				sent++
			case <-ctx.Done():
				errs <- ctx.Err()
				return
			}
		}

		if s.readErr != nil {
			errs <- s.readErr
		}
	}()

	return rows, errs
}

func (s *fakeFollowerStorage) FindFollowerChunks(
	ctx context.Context,
	chunkIDs []string,
) (map[string]bool, error) {

	current := s.current
	if current == nil {
		current = make(map[string]bool)
		for _, row := range s.rows {
			current[row.ChunkID] = row.Copied
		}
	}

	found := make(map[string]bool)
	for _, chunkID := range chunkIDs {
		if copied, ok := current[chunkID]; ok {
			found[chunkID] = copied
		}
	}
	return found, nil
}

func (s *fakeFollowerStorage) FindBackupChunksToDelete(
	ctx context.Context,
	chunkIDs []string,
) (tasks_common.StringSet, error) {

	queued := tasks_common.NewStringSet(s.toDelete...)
	found := tasks_common.NewStringSet()
	for _, chunkID := range chunkIDs {
		if queued.Has(chunkID) {
			found.Add(chunkID)
		}
	}
	return found, nil
}

////////////////////////////////////////////////////////////////////////////////

type recordingSink struct {
	missing []string
	extra   []string
}

func (s *recordingSink) Missing(chunkID string) {
	s.missing = append(s.missing, chunkID)
}

func (s *recordingSink) Extra(chunk backup.ChunkObject) {
	s.extra = append(s.extra, chunk.ChunkID)
}

func scrub(
	t *testing.T,
	lister *fakeLister,
	followerStorage *fakeFollowerStorage,
) (BackupBucketStats, *recordingSink, error) {

	sink := &recordingSink{}
	stats, err := ScrubBackupChunks(
		context.Background(),
		lister,
		followerStorage,
		"", // idPrefix
		testMinAge,
		testNow,
		sink,
	)
	return stats, sink, err
}

////////////////////////////////////////////////////////////////////////////////

func TestScrubBackupChunksClassifiesEveryCase(t *testing.T) {
	stats, sink, err := scrub(
		t,
		&fakeLister{objects: []backup.ChunkObject{
			oldObject("a.copied-and-present", 10),
			oldObject("d.queued-for-deletion", 40),
			oldObject("e.being-copied", 50),
			oldObject("f.unknown-old", 60),
			youngObject("g.unknown-young", 70),
		}},
		&fakeFollowerStorage{
			rows: []storage.FollowerChunk{
				{ChunkID: "a.copied-and-present", Copied: true},
				{ChunkID: "b.copied-but-absent", Copied: true},
				{ChunkID: "c.waiting-for-copy", Copied: false},
				{ChunkID: "e.being-copied", Copied: false},
			},
			toDelete: []string{"d.queued-for-deletion"},
		},
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{
		OK:                    1,
		OKBytes:               10,
		Missing:               1,
		Pending:               2,
		AwaitingDeletion:      1,
		AwaitingDeletionBytes: 40,
		Extra:                 1,
		ExtraBytes:            60,
		Young:                 1,
		YoungBytes:            70,
	}, stats)
	require.Equal(t, []string{"b.copied-but-absent"}, sink.missing)
	require.Equal(t, []string{"f.unknown-old"}, sink.extra)
}

func TestScrubBackupChunksDropsMissingChunkThatDiedDuringThePass(t *testing.T) {
	stats, sink, err := scrub(
		t,
		&fakeLister{},
		&fakeFollowerStorage{
			rows: []storage.FollowerChunk{
				{ChunkID: "a", Copied: true},
				{ChunkID: "b", Copied: true},
			},
			// By the time of the recheck "a" is gone from the table.
			current: map[string]bool{"b": true},
		},
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{Missing: 1}, stats)
	require.Equal(t, []string{"b"}, sink.missing)
}

func TestScrubBackupChunksFailsOnReadErrorWithoutReportingTheRest(t *testing.T) {
	_, sink, err := scrub(
		t,
		&fakeLister{objects: []backup.ChunkObject{
			oldObject("a", 10),
			oldObject("b", 20),
			oldObject("c", 30),
		}},
		&fakeFollowerStorage{
			rows:    []storage.FollowerChunk{{ChunkID: "a", Copied: true}},
			readErr: errors.NewRetriableErrorf("stream is broken"),
		},
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyRetriableError()))
	// "b" and "c" are beyond the break: nothing is known about them.
	require.Empty(t, sink.extra)
}

func TestScrubBackupChunksWalksPagesShorterThanTheLimit(t *testing.T) {
	stats, sink, err := scrub(
		t,
		&fakeLister{
			objects: []backup.ChunkObject{
				oldObject("a", 1),
				oldObject("b", 2),
				oldObject("c", 4),
			},
			pageSize: 1,
		},
		&fakeFollowerStorage{rows: []storage.FollowerChunk{
			{ChunkID: "a", Copied: true},
			{ChunkID: "b", Copied: true},
			{ChunkID: "c", Copied: true},
		}},
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{OK: 3, OKBytes: 7}, stats)
	require.Empty(t, sink.missing)
	require.Empty(t, sink.extra)
}

func TestScrubBackupChunksComparesIDsBytewise(t *testing.T) {
	// "task.snapshot.10" goes before "task.snapshot.9" in both sources.
	stats, sink, err := scrub(
		t,
		&fakeLister{objects: []backup.ChunkObject{
			oldObject("task.snapshot.9", 1),
			oldObject("task.snapshot.10", 2),
		}},
		&fakeFollowerStorage{rows: []storage.FollowerChunk{
			{ChunkID: "task.snapshot.10", Copied: true},
			{ChunkID: "task.snapshot.9", Copied: true},
		}},
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{OK: 2, OKBytes: 3}, stats)
	require.Empty(t, sink.missing)
	require.Empty(t, sink.extra)
}

func TestScrubBackupChunksReturnsZeroStatsForEmptySources(t *testing.T) {
	stats, sink, err := scrub(t, &fakeLister{}, &fakeFollowerStorage{})
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{}, stats)
	require.Empty(t, sink.missing)
	require.Empty(t, sink.extra)
}

func TestScrubBackupChunksTakesOnlyThePrefix(t *testing.T) {
	sink := &recordingSink{}
	stats, err := ScrubBackupChunks(
		context.Background(),
		&fakeLister{objects: []backup.ChunkObject{
			oldObject("a1", 1),
			oldObject("b1", 2),
		}},
		&fakeFollowerStorage{rows: []storage.FollowerChunk{
			{ChunkID: "a1", Copied: true},
			{ChunkID: "a2", Copied: true},
			{ChunkID: "b2", Copied: true},
		}},
		"a", // idPrefix
		testMinAge,
		testNow,
		sink,
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{OK: 1, OKBytes: 1, Missing: 1}, stats)
	require.Equal(t, []string{"a2"}, sink.missing)
	require.Empty(t, sink.extra)
}

////////////////////////////////////////////////////////////////////////////////

func TestScrubBackupBucketSumsTheParts(t *testing.T) {
	sink := &recordingSink{}
	var done []string

	stats, err := ScrubBackupBucket(
		context.Background(),
		&fakeLister{objects: []backup.ChunkObject{
			oldObject("a1", 1),
			oldObject("b1", 2),
		}},
		&fakeFollowerStorage{rows: []storage.FollowerChunk{
			{ChunkID: "a1", Copied: true},
			{ChunkID: "a2", Copied: true},
			{ChunkID: "b1", Copied: true},
			{ChunkID: "b2", Copied: true},
		}},
		[]string{"a", "b"}, // idPrefixes
		2,                  // parallelism
		testMinAge,
		testNow,
		sink,
		func(idPrefix string, stats BackupBucketStats) {
			require.Equal(
				t,
				BackupBucketStats{OK: 1, OKBytes: stats.OKBytes, Missing: 1},
				stats,
			)
			done = append(done, idPrefix)
		},
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{OK: 2, OKBytes: 3, Missing: 2}, stats)
	require.ElementsMatch(t, []string{"a2", "b2"}, sink.missing)
	require.ElementsMatch(t, []string{"a", "b"}, done)
}

func TestScrubBackupBucketFailsWhenAPartFails(t *testing.T) {
	_, err := ScrubBackupBucket(
		context.Background(),
		&fakeLister{},
		&fakeFollowerStorage{
			readErr: errors.NewRetriableErrorf("stream is broken"),
		},
		[]string{"a", "b"}, // idPrefixes
		2,                  // parallelism
		testMinAge,
		testNow,
		&recordingSink{},
		nil, // onPartDone
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyRetriableError()))
}

func TestChunkIDPrefixesCoverEveryPrintableFirstCharacter(t *testing.T) {
	prefixes := ChunkIDPrefixes()

	require.Len(t, prefixes, 94)
	for character := '!'; character <= '~'; character++ {
		require.Contains(t, prefixes, string(character))
	}
}

func TestScrubBackupChunksResumesTheReadAfterARetriableError(t *testing.T) {
	followerStorage := &fakeFollowerStorage{
		rows: []storage.FollowerChunk{
			{ChunkID: "a", Copied: true},
			{ChunkID: "b", Copied: true},
			{ChunkID: "c", Copied: true},
		},
		firstReadBreaksAfter: 1,
	}

	stats, sink, err := scrub(
		t,
		&fakeLister{objects: []backup.ChunkObject{
			oldObject("a", 1),
			oldObject("b", 2),
			oldObject("c", 4),
		}},
		followerStorage,
	)
	require.NoError(t, err)

	require.Equal(t, BackupBucketStats{OK: 3, OKBytes: 7}, stats)
	require.Empty(t, sink.missing)
	require.Empty(t, sink.extra)
	// The second read goes on from the last row of the first.
	require.Equal(t, []string{"", "a"}, followerStorage.readsAfter)
}
