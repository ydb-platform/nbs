package checksum

import (
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sync"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type targetEntry struct {
	index    uint32
	checksum uint32
}

// Computes the checksum of the transferred chunks, does not store anything.
//
// The checksum is CRC32 (IEEE) of the concatenation of 8-byte records
// (little-endian chunk index, little-endian chunk checksum) of all non-zero
// chunks, ordered by index.
// Zero chunks are not counted: the same contents might be stored with zero
// chunks, with data chunks full of zeroes or without these chunks at all
// (e.g. zero chunks are not copied when a snapshot is migrated), and the
// checksum should be the same in all these cases.
// Checksums are stored persistently, so this format should not be changed.
//
// Chunks are written in arbitrary order, so the written chunk is remembered
// (only its index and checksum) until the milestone of the transfer gets past
// it, then it is folded into the checksum, see AdvanceTo.
// The checksum and the milestone are enough to continue after a restart: the
// target should be created from the checksum and the transfer should be
// resumed from the milestone.
// Methods can be called concurrently.
type Target struct {
	// Chunks of the snapshot have indices less than this, other chunks are not
	// accepted.
	chunkCount uint32

	mutex    sync.Mutex
	checksum uint32
	// Written non-zero chunks that are not folded into the checksum yet.
	entries []targetEntry
}

var _ common.Target = (*Target)(nil)

func (t *Target) Write(ctx context.Context, chunk common.Chunk) error {
	// A snapshot has such a chunk only if its chunk map is damaged. Zero
	// chunks are checked as well.
	// The check also guarantees that AdvanceTo(chunkCount) folds all the
	// accepted chunks.
	if chunk.Index >= t.chunkCount {
		return errors.NewNonRetriableErrorf(
			"chunk index %v is out of range %v",
			chunk.Index,
			t.chunkCount,
		)
	}

	// Zero flag is checked first: data of zero chunk is garbage, source does
	// not fill it.
	if chunk.Zero || chunk.CheckDataIsAllZeroes() {
		// Zero chunks are not counted, so there is nothing to remember.
		return nil
	}

	entry := targetEntry{
		index: chunk.Index,
		// Data is reused after Write returns, so it should not be retained.
		checksum: chunk.Checksum(),
	}

	t.mutex.Lock()
	defer t.mutex.Unlock()

	t.entries = append(t.entries, entry)
	return nil
}

func (t *Target) Close(ctx context.Context) {
}

// Folds the written chunks with indices less than |milestoneChunkIndex| into
// the checksum in the order of their indices and returns the checksum.
//
// The checksum depends on the order of chunks, so a chunk can be folded only
// when nothing is going to be written before it. That is what the milestone
// of the transfer guarantees. When the transfer is finished, the rest is
// folded with the chunk count of the snapshot.
func (t *Target) AdvanceTo(milestoneChunkIndex uint32) uint32 {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	slices.SortFunc(t.entries, func(a, b targetEntry) int {
		return cmp.Compare(a.index, b.index)
	})

	foldedCount := 0
	for _, entry := range t.entries {
		if entry.index >= milestoneChunkIndex {
			break
		}

		var record [8]byte
		binary.LittleEndian.PutUint32(record[0:4], entry.index)
		binary.LittleEndian.PutUint32(record[4:8], entry.checksum)

		t.checksum = crc32.Update(t.checksum, crc32.IEEETable, record[:])
		foldedCount++
	}

	// Folded entries are removed by moving the rest to the beginning, so the
	// memory of the slice is reused.
	t.entries = slices.Delete(t.entries, 0, foldedCount)
	return t.checksum
}

////////////////////////////////////////////////////////////////////////////////

// |checksum| is the checksum of the chunks that are before the milestone the
// transfer is resumed from, zero if the transfer starts from the beginning.
// |chunkCount| is the chunk count of the snapshot: writing a chunk with an
// index that is not less than it fails.
func NewTarget(checksum uint32, chunkCount uint32) *Target {
	return &Target{
		chunkCount: chunkCount,
		checksum:   checksum,
	}
}
