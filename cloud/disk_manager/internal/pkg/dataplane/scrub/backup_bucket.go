package scrub

import (
	"context"
	"sync"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	tasks_common "github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"golang.org/x/sync/errgroup"
)

////////////////////////////////////////////////////////////////////////////////

const (
	// Chunks listed in the follower bucket at a time.
	listPageSize = 1000
	// Chunks looked up in the database at a time.
	lookupBatchSize = 1000
	// A broken read of the follower chunks table is resumed this many times in
	// a row without a single new row before the part fails.
	maxEmptyReadResumes = 5
)

// Pause before a broken read of the follower chunks table is resumed.
var readResumeDelay = 5 * time.Second

////////////////////////////////////////////////////////////////////////////////

// Lists the chunks of the follower bucket in chunk ID order.
type ChunkLister interface {
	ListChunks(
		ctx context.Context,
		idPrefix string,
		afterChunkID string,
		limit int,
	) (chunks []backup.ChunkObject, truncated bool, err error)
}

// The part of the snapshot storage that knows what is in the follower bucket.
type FollowerStorage interface {
	ReadFollowerChunks(
		ctx context.Context,
		idPrefix string,
		afterChunkID string,
	) (<-chan storage.FollowerChunk, <-chan error)

	FindFollowerChunks(
		ctx context.Context,
		chunkIDs []string,
	) (map[string]bool, error)

	FindBackupChunksToDelete(
		ctx context.Context,
		chunkIDs []string,
	) (tasks_common.StringSet, error)
}

// What the comparison of the follower bucket with the follower chunks table
// has found. Bytes are sizes of the objects in the bucket.
type BackupBucketStats struct {
	// Marked as copied and present in the bucket.
	OK      uint64
	OKBytes uint64
	// Marked as copied but absent from the bucket.
	Missing uint64
	// Queued for the bucket and not marked as copied yet.
	Pending uint64
	// Not in the table, queued for deletion from the bucket.
	AwaitingDeletion      uint64
	AwaitingDeletionBytes uint64
	// Not in the table and not queued for deletion.
	Extra      uint64
	ExtraBytes uint64
	// Would be Extra, but too young to judge.
	Young      uint64
	YoungBytes uint64
}

// Receives the chunks that need attention.
type BackupBucketSink interface {
	Missing(chunkID string)
	Extra(chunk backup.ChunkObject)
}

////////////////////////////////////////////////////////////////////////////////

// Reads the rows of a prefix. A part of the table is read for hours, so a
// read broken by a retriable error goes on from the last row instead of
// failing the part.
type followerChunkIterator struct {
	ctx      context.Context
	storage  FollowerStorage
	idPrefix string

	chunks <-chan storage.FollowerChunk
	errors <-chan error
	// The last row returned.
	last string
	// Resumes in a row that brought no rows.
	emptyResumes int
}

// An ended stream is told from a broken one by its error.
func (it *followerChunkIterator) next() (storage.FollowerChunk, bool, error) {
	for {
		if it.chunks == nil {
			it.chunks, it.errors = it.storage.ReadFollowerChunks(
				it.ctx,
				it.idPrefix,
				it.last,
			)
		}

		chunk, ok := <-it.chunks
		if ok {
			it.last = chunk.ChunkID
			it.emptyResumes = 0
			return chunk, true, nil
		}

		err := <-it.errors
		if err == nil {
			return storage.FollowerChunk{}, false, nil
		}

		if !errors.Is(err, errors.NewEmptyRetriableError()) ||
			it.emptyResumes >= maxEmptyReadResumes {

			return storage.FollowerChunk{}, false, err
		}

		it.emptyResumes++
		it.chunks = nil

		select {
		case <-time.After(readResumeDelay):
		case <-it.ctx.Done():
			return storage.FollowerChunk{}, false, it.ctx.Err()
		}
	}
}

type chunkObjectIterator struct {
	lister   ChunkLister
	idPrefix string

	page      []backup.ChunkObject
	position  int
	listed    bool
	truncated bool
	last      string
}

func (it *chunkObjectIterator) next(
	ctx context.Context,
) (backup.ChunkObject, bool, error) {

	for it.position >= len(it.page) {
		if it.listed && !it.truncated {
			return backup.ChunkObject{}, false, nil
		}

		page, truncated, err := it.lister.ListChunks(
			ctx,
			it.idPrefix,
			it.last,
			listPageSize,
		)
		if err != nil {
			return backup.ChunkObject{}, false, err
		}

		// Nothing to continue the listing from.
		if truncated && len(page) == 0 {
			return backup.ChunkObject{}, false, errors.NewNonRetriableErrorf(
				"listing of chunks with prefix %q after %q is truncated "+
					"but empty",
				it.idPrefix,
				it.last,
			)
		}

		it.page = page
		it.position = 0
		it.listed = true
		it.truncated = truncated
	}

	chunk := it.page[it.position]
	it.position++
	it.last = chunk.ChunkID
	return chunk, true, nil
}

////////////////////////////////////////////////////////////////////////////////

type backupBucketScrub struct {
	storage FollowerStorage
	minAge  time.Duration
	now     time.Time
	sink    BackupBucketSink
	stats   BackupBucketStats

	// Marked as copied, absent from the listing: to be checked again.
	missing []string
	// Listed, absent from the table: to be looked up in the delete queue.
	unlisted []backup.ChunkObject
}

// A chunk may die between the read of its row and the listing: its row is
// gone by now, and so is its object. Only the chunks still marked as copied
// are missing.
func (s *backupBucketScrub) flushMissing(ctx context.Context) error {
	if len(s.missing) == 0 {
		return nil
	}

	found, err := s.storage.FindFollowerChunks(ctx, s.missing)
	if err != nil {
		return err
	}

	for _, chunkID := range s.missing {
		if found[chunkID] {
			s.stats.Missing++
			s.sink.Missing(chunkID)
		}
	}

	s.missing = nil
	return nil
}

func (s *backupBucketScrub) flushUnlisted(ctx context.Context) error {
	if len(s.unlisted) == 0 {
		return nil
	}

	chunkIDs := make([]string, 0, len(s.unlisted))
	for _, chunk := range s.unlisted {
		chunkIDs = append(chunkIDs, chunk.ChunkID)
	}

	toDelete, err := s.storage.FindBackupChunksToDelete(ctx, chunkIDs)
	if err != nil {
		return err
	}

	for _, chunk := range s.unlisted {
		switch {
		case toDelete.Has(chunk.ChunkID):
			s.stats.AwaitingDeletion++
			s.stats.AwaitingDeletionBytes += chunk.Size
		case s.now.Sub(chunk.LastModified) < s.minAge:
			s.stats.Young++
			s.stats.YoungBytes += chunk.Size
		default:
			s.stats.Extra++
			s.stats.ExtraBytes += chunk.Size
			s.sink.Extra(chunk)
		}
	}

	s.unlisted = nil
	return nil
}

////////////////////////////////////////////////////////////////////////////////

// Compares the chunks of the follower bucket whose IDs start with idPrefix
// with the rows of the follower chunks table. Both go in chunk ID order, so
// they are compared as two sorted streams, a page at a time.
//
// Reads only. An object younger than minAge at the time now is not reported
// as extra.
func ScrubBackupChunks(
	ctx context.Context,
	lister ChunkLister,
	followerStorage FollowerStorage,
	idPrefix string,
	minAge time.Duration,
	now time.Time,
	sink BackupBucketSink,
) (BackupBucketStats, error) {

	// Stops the read of the table when the comparison ends early.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	rows := &followerChunkIterator{
		ctx:      ctx,
		storage:  followerStorage,
		idPrefix: idPrefix,
	}
	objects := &chunkObjectIterator{lister: lister, idPrefix: idPrefix}

	s := &backupBucketScrub{
		storage: followerStorage,
		minAge:  minAge,
		now:     now,
		sink:    sink,
	}

	row, hasRow, err := rows.next()
	if err != nil {
		return s.stats, err
	}

	object, hasObject, err := objects.next(ctx)
	if err != nil {
		return s.stats, err
	}

	for hasRow || hasObject {
		switch {
		case hasRow && (!hasObject || row.ChunkID < object.ChunkID):
			if row.Copied {
				s.missing = append(s.missing, row.ChunkID)
				if len(s.missing) >= lookupBatchSize {
					err = s.flushMissing(ctx)
					if err != nil {
						return s.stats, err
					}
				}
			} else {
				s.stats.Pending++
			}

			row, hasRow, err = rows.next()

		case hasObject && (!hasRow || object.ChunkID < row.ChunkID):
			s.unlisted = append(s.unlisted, object)
			if len(s.unlisted) >= lookupBatchSize {
				err = s.flushUnlisted(ctx)
				if err != nil {
					return s.stats, err
				}
			}

			object, hasObject, err = objects.next(ctx)

		default:
			if row.Copied {
				s.stats.OK++
				s.stats.OKBytes += object.Size
			} else {
				// The object is there, the mark follows.
				s.stats.Pending++
			}

			row, hasRow, err = rows.next()
			if err != nil {
				return s.stats, err
			}

			object, hasObject, err = objects.next(ctx)
		}

		// A broken stream of rows must not turn the rest of the bucket into
		// extra chunks.
		if err != nil {
			return s.stats, err
		}
	}

	err = s.flushMissing(ctx)
	if err != nil {
		return s.stats, err
	}

	err = s.flushUnlisted(ctx)
	if err != nil {
		return s.stats, err
	}

	return s.stats, nil
}

////////////////////////////////////////////////////////////////////////////////

func (s *BackupBucketStats) add(other BackupBucketStats) {
	s.OK += other.OK
	s.OKBytes += other.OKBytes
	s.Missing += other.Missing
	s.Pending += other.Pending
	s.AwaitingDeletion += other.AwaitingDeletion
	s.AwaitingDeletionBytes += other.AwaitingDeletionBytes
	s.Extra += other.Extra
	s.ExtraBytes += other.ExtraBytes
	s.Young += other.Young
	s.YoungBytes += other.YoungBytes
}

// Lets the parts running at the same time share one sink.
type lockedBackupBucketSink struct {
	mutex sync.Mutex
	sink  BackupBucketSink
}

func (s *lockedBackupBucketSink) Missing(chunkID string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.sink.Missing(chunkID)
}

func (s *lockedBackupBucketSink) Extra(chunk backup.ChunkObject) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.sink.Extra(chunk)
}

// Prefixes that together take every chunk ID: one per printable ASCII
// character. Chunk IDs start with the ID of the task that wrote the chunk, so
// in practice only the hexadecimal digits have chunks; the rest make sure
// that nothing else is left out.
func ChunkIDPrefixes() []string {
	var prefixes []string
	for character := '!'; character <= '~'; character++ {
		prefixes = append(prefixes, string(character))
	}
	return prefixes
}

// Runs ScrubBackupChunks for every prefix, up to parallelism at a time, and
// sums the results. The sink and onPartDone are never called concurrently.
// onPartDone may be nil.
func ScrubBackupBucket(
	ctx context.Context,
	lister ChunkLister,
	followerStorage FollowerStorage,
	idPrefixes []string,
	parallelism int,
	minAge time.Duration,
	now time.Time,
	sink BackupBucketSink,
	onPartDone func(idPrefix string, stats BackupBucketStats),
) (BackupBucketStats, error) {

	lockedSink := &lockedBackupBucketSink{sink: sink}

	var mutex sync.Mutex
	var total BackupBucketStats

	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(parallelism)

	for _, idPrefix := range idPrefixes {
		idPrefix := idPrefix
		group.Go(func() error {
			stats, err := ScrubBackupChunks(
				groupCtx,
				lister,
				followerStorage,
				idPrefix,
				minAge,
				now,
				lockedSink,
			)
			if err != nil {
				return err
			}

			mutex.Lock()
			defer mutex.Unlock()

			total.add(stats)
			if onPartDone != nil {
				onPartDone(idPrefix, stats)
			}
			return nil
		})
	}

	err := group.Wait()
	if err != nil {
		return BackupBucketStats{}, err
	}

	return total, nil
}
