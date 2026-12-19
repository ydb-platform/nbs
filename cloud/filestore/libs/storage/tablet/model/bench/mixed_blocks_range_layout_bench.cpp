#include <cloud/filestore/libs/storage/tablet/model/block.h>
#include <cloud/filestore/libs/storage/tablet/model/block_list.h>
#include <cloud/filestore/libs/storage/tablet/model/mixed_blocks.h>
#include <cloud/filestore/libs/storage/tablet/model/split_range.h>

#include <library/cpp/testing/benchmark/bench.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/random/fast.h>
#include <util/stream/output.h>
#include <util/string/printf.h>

#include <memory>

using namespace NCloud;
using namespace NCloud::NFileStore;
using namespace NCloud::NFileStore::NStorage;

// TMixedBlocks::FindBlocks cost of the same data on RangeIdHasherType 1 (64
// blocks per range, "g64") and 3 (256 blocks per range, "g256"), without the
// tablet and the actor runtime.
//
// A range is one block group of NodeGroupSize consecutive nodes, and
// FindBlocks visits every blob of the range on each read. With the same files
// and the same writes, a g256 range covers 4x the blocks of a g64 range and so
// collects up to 4x the blobs. So every dataset below is built by the same
// sequence of writes on both layouts, and blobs per range is a result (printed
// to stderr when the dataset is built), not an input.
//
// The datasets and the read positions are the same as in
// cloud/filestore/libs/storage/tablet/bench/tablet_range_layout_bench.cpp,
// and the blob counts must match the ones the tablet reports there. The
// write, flush, compaction and cleanup steps follow the tablet code:
// tablet_actor_writedata.cpp, TIndexTabletState::WriteMixedBlocks (deletion
// markers + rebase), tablet_actor_compaction.cpp and
// TIndexTabletState::CleanupBlockDeletions. No checkpoints, no fresh blocks
// at read time.

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 BlockSize = 4_KB;

// One node group: all files of a dataset share every range of the dataset.
constexpr ui32 FilesPerDataset = NodeGroupSize;
constexpr ui64 FirstNodeId = 100 * NodeGroupSize;
constexpr ui32 BlocksPerFile = 2_MB / BlockSize;
constexpr ui32 FillWriteBlocks = 1_MB / BlockSize;

// MaxBlobSize (4 MiB) / BlockSize
constexpr ui32 MaxBlocksInBlob = MaxBlocksCount;

constexpr ui32 ReadPositionCount = 1024;

constexpr ui32 G64HasherType = 1;
constexpr ui32 G256HasherType = 3;

ui64 GetNodeId(ui32 file)
{
    return FirstNodeId + file;
}

////////////////////////////////////////////////////////////////////////////////

enum class EDataset
{
    Written,
    Compacted,
    Ow32,
    Ow72,
    Ow288,
    Ow72Dm,
    Ow1152,
    Count,
};

struct TDatasetSpec
{
    const char* Name;

    // Compaction + cleanup of every range after the fill.
    bool Compact;

    // Random 4 KiB overwrites, each flushed on its own into a one-block blob.
    ui32 Overwrites;

    // Cleanup of every range at the end. Without it the deletion markers of
    // the overwrites stay and FindBlocks applies them per block.
    bool Cleanup;
};

// A dataset is 16 files x 2 MiB: 8 ranges on g64, 2 ranges on g256.
// Expected blobs per range (g64 / g256):
//   Written     16 / 16   1 MiB writes as is
//   Compacted    1 / 4    4 MiB blobs (MaxBlobSize)
//   Ow32         5 / 20   + 32 overwrites
//   Ow72        10 / 40   + 72 overwrites: CompactionThreshold 10 (preprod),
//                         scaled x4 for g256 by ScaleCompactionThreshold
//   Ow288       37 / 147  + 288 overwrites
//   Ow72Dm      10 / 40   as Ow72, deletion markers not cleaned up
//   Ow1152     ~145 / ~580 + 1152 overwrites
constexpr TDatasetSpec DatasetSpecs[] = {
    {"Written",   false, 0,    true },
    {"Compacted", true,  0,    true },
    {"Ow32",      true,  32,   true },
    {"Ow72",      true,  72,   true },
    {"Ow288",     true,  288,  true },
    {"Ow72Dm",    true,  72,   false},
    {"Ow1152",    true,  1152, true },
};

static_assert(
    std::size(DatasetSpecs) == static_cast<size_t>(EDataset::Count));

////////////////////////////////////////////////////////////////////////////////

struct TCountingVisitor final
    : public IMixedBlockVisitor
{
    ui32 BlocksCount = 0;

    void Accept(
        const TBlock& block,
        const TPartialBlobId& blobId,
        ui32 blobOffset,
        ui32 blocksCount) override
    {
        Y_UNUSED(block);
        Y_UNUSED(blobId);
        Y_UNUSED(blobOffset);

        BlocksCount += blocksCount;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TRangeLayout
{
private:
    const IBlockLocation2RangeIndexPtr Hasher;
    TMixedBlocks MixedBlocks;

    TVector<ui32> RangeIds;
    THashSet<ui32> KnownRangeIds;

    ui32 LastStep = 0;
    ui64 LastBlobUniqueId = 0;

    i64 BlobsCount = 0;
    i64 DeletionMarkerBlocks = 0;

public:
    explicit TRangeLayout(ui32 hasherType)
        : Hasher(CreateRangeIdHasher(hasherType))
        , MixedBlocks(TDefaultAllocator::Instance())
    {
        Y_ABORT_UNLESS(Hasher);
    }

    ui32 GetBlockGroupSize() const
    {
        return Hasher->GetBlockGroupSize();
    }

    const TVector<ui32>& GetRangeIds() const
    {
        return RangeIds;
    }

    i64 GetBlobsCount() const
    {
        return BlobsCount;
    }

    i64 GetDeletionMarkerBlocks() const
    {
        return DeletionMarkerBlocks;
    }

    // An aligned write of at least WriteBlobThreshold: deletion markers for
    // the blocks it overwrites and one blob per range, as written (no rebase).
    void WriteBlob(ui64 nodeId, ui32 blockIndex, ui32 blocksCount)
    {
        const ui64 commitId = GenerateCommitId();

        SplitRange(
            blockIndex,
            blocksCount,
            GetBlockGroupSize(),
            [&] (ui32 blockOffset, ui32 count) {
                const ui32 first = blockIndex + blockOffset;
                const ui32 rangeId = RefRange(nodeId, first);

                AddDeletionMarker(rangeId, {nodeId, commitId, first, count});
                AddBlob(
                    rangeId,
                    NextBlobId(commitId),
                    TBlockList::EncodeBlocks(
                        TBlock(nodeId, first, commitId, InvalidCommitId),
                        count,
                        TDefaultAllocator::Instance()));
            });
    }

    // A one-block write goes to fresh blocks, with a deletion marker for the
    // mixed block it overwrites, and the next Flush writes it as a one-block
    // blob of its range.
    void WriteBlockAndFlush(ui64 nodeId, ui32 blockIndex)
    {
        const ui64 commitId = GenerateCommitId();
        const ui32 rangeId = RefRange(nodeId, blockIndex);
        AddDeletionMarker(rangeId, {nodeId, commitId, blockIndex, 1});

        const ui64 flushCommitId = GenerateCommitId();
        TVector<TBlock> blocks = {
            TBlock(nodeId, blockIndex, commitId, InvalidCommitId)};
        WriteMixedBlocks(rangeId, NextBlobId(flushCommitId), blocks);
    }

    // All live blocks of the range, sorted by node and block, into blobs of
    // up to MaxBlobSize.
    void Compact(ui32 rangeId)
    {
        auto blobs = MixedBlocks.GetBlobsForCompaction(rangeId);

        TVector<TBlock> blocks;
        for (const auto& blob: blobs) {
            for (const auto& block: blob.Blocks) {
                if (block.MinCommitId < block.MaxCommitId) {
                    blocks.push_back(block);
                }
            }
            RemoveBlob(rangeId, blob.BlobId);
        }

        Sort(blocks, TBlockCompare());

        const ui64 commitId = GenerateCommitId();
        for (size_t i = 0; i < blocks.size(); i += MaxBlocksInBlob) {
            const size_t end = Min(blocks.size(), i + MaxBlocksInBlob);
            TVector<TBlock> blobBlocks(
                blocks.begin() + i,
                blocks.begin() + end);
            WriteMixedBlocks(rangeId, NextBlobId(commitId), blobBlocks);
        }
    }

    // Applies the deletion markers to the blobs they affect (a blob with no
    // live blocks left is dropped) and removes the markers.
    void Cleanup(ui32 rangeId)
    {
        auto blobs = MixedBlocks.ApplyDeletionMarkersAndGetMetas(rangeId);
        for (auto& blob: blobs) {
            if (!blob.Affected) {
                continue;
            }

            RemoveBlob(rangeId, blob.BlobMeta.BlobId);
            WriteMixedBlocks(
                rangeId,
                blob.BlobMeta.BlobId,
                blob.BlobMeta.Blocks);
        }

        for (const auto& marker: MixedBlocks.ExtractDeletionMarkers(rangeId)) {
            DeletionMarkerBlocks -= marker.BlockCount;
        }
    }

    // The FindMixedBlocks part of ReadData / DescribeData: one FindBlocks per
    // range the request touches.
    void Read(ui64 nodeId, ui32 blockIndex, ui32 blocksCount) const
    {
        const ui64 commitId = MakeCommitId(1, LastStep);

        TCountingVisitor visitor;
        SplitRange(
            blockIndex,
            blocksCount,
            GetBlockGroupSize(),
            [&] (ui32 blockOffset, ui32 count) {
                const ui32 first = blockIndex + blockOffset;
                MixedBlocks.FindBlocks(
                    visitor,
                    Hasher->Calc(nodeId, first),
                    nodeId,
                    commitId,
                    first,
                    count);
            });

        // Every block has exactly one visible version
        Y_ABORT_UNLESS(
            visitor.BlocksCount == blocksCount,
            "node %lu, block %u: expected %u blocks, found %u",
            nodeId,
            blockIndex,
            blocksCount,
            visitor.BlocksCount);
    }

private:
    ui64 GenerateCommitId()
    {
        return MakeCommitId(1, ++LastStep);
    }

    TPartialBlobId NextBlobId(ui64 commitId)
    {
        return TPartialBlobId(commitId, ++LastBlobUniqueId);
    }

    ui32 RefRange(ui64 nodeId, ui32 blockIndex)
    {
        const ui32 rangeId = Hasher->Calc(nodeId, blockIndex);
        if (KnownRangeIds.insert(rangeId).second) {
            MixedBlocks.RefRange(rangeId);
            RangeIds.push_back(rangeId);
        }
        return rangeId;
    }

    void AddDeletionMarker(ui32 rangeId, TDeletionMarker marker)
    {
        DeletionMarkerBlocks += marker.BlockCount;
        MixedBlocks.AddDeletionMarker(rangeId, marker);
    }

    void AddBlob(
        ui32 rangeId,
        const TPartialBlobId& blobId,
        TBlockList blockList)
    {
        const bool added = MixedBlocks.AddBlocks(
            rangeId,
            blobId,
            std::move(blockList),
            nullptr /* compressionInfo */);
        Y_ABORT_UNLESS(added);
        ++BlobsCount;
    }

    void RemoveBlob(ui32 rangeId, const TPartialBlobId& blobId)
    {
        const bool removed = MixedBlocks.RemoveBlocks(rangeId, blobId);
        Y_ABORT_UNLESS(removed);
        --BlobsCount;
    }

    // TIndexTabletState::WriteMixedBlocks: applies the deletion markers of
    // the range and rebases the blocks to the current commit (live blocks get
    // MinCommitId = current, garbage blocks 0 / 0). A blob with no live blocks
    // is not written.
    void WriteMixedBlocks(
        ui32 rangeId,
        const TPartialBlobId& blobId,
        TVector<TBlock>& blocks)
    {
        MixedBlocks.ApplyDeletionMarkers(*Hasher, blocks);

        const ui64 currentCommitId = MakeCommitId(1, LastStep);
        ui32 liveBlocks = 0;
        for (auto& block: blocks) {
            if (block.MinCommitId < block.MaxCommitId &&
                block.MaxCommitId == InvalidCommitId)
            {
                block.MinCommitId = currentCommitId;
                ++liveBlocks;
            } else {
                block.MinCommitId = 0;
                block.MaxCommitId = 0;
            }
        }

        if (!liveBlocks) {
            return;
        }

        AddBlob(
            rangeId,
            blobId,
            TBlockList::EncodeBlocks(blocks, TDefaultAllocator::Instance()));
    }
};

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<TRangeLayout> BuildLayout(ui32 hasherType, EDataset dataset)
{
    const auto& spec = DatasetSpecs[static_cast<size_t>(dataset)];
    auto layout = std::make_unique<TRangeLayout>(hasherType);

    // Aligned 1 MiB writes: 4 x 256 KiB blobs on g64, 1 x 1 MiB on g256
    for (ui32 file = 0; file < FilesPerDataset; ++file) {
        for (ui32 block = 0; block < BlocksPerFile; block += FillWriteBlocks) {
            layout->WriteBlob(GetNodeId(file), block, FillWriteBlocks);
        }
    }

    if (spec.Compact) {
        for (const ui32 rangeId: layout->GetRangeIds()) {
            layout->Compact(rangeId);
            layout->Cleanup(rangeId);
        }
    }

    // The same overwrite sequence on both layouts and in the tablet bench
    TReallyFastRng32 rng(static_cast<ui32>(dataset) + 1);
    for (ui32 i = 0; i < spec.Overwrites; ++i) {
        const ui32 file = rng.Uniform(FilesPerDataset);
        const ui32 block = rng.Uniform(BlocksPerFile);
        layout->WriteBlockAndFlush(GetNodeId(file), block);
    }

    if (spec.Cleanup) {
        for (const ui32 rangeId: layout->GetRangeIds()) {
            layout->Cleanup(rangeId);
        }
    }

    const size_t ranges = layout->GetRangeIds().size();
    Cerr << Sprintf(
                "range layout g%u %s: ranges %lu, mixed blobs %ld "
                "(%.1f per range), deletion markers %ld",
                layout->GetBlockGroupSize(),
                spec.Name,
                ranges,
                layout->GetBlobsCount(),
                static_cast<double>(layout->GetBlobsCount()) / ranges,
                layout->GetDeletionMarkerBlocks())
         << Endl;

    return layout;
}

// Built the first time a benchmark uses it, in the untimed warmup
template <ui32 HasherType, EDataset Dataset>
const TRangeLayout& GetLayout()
{
    static const auto layout = BuildLayout(HasherType, Dataset);
    return *layout;
}

////////////////////////////////////////////////////////////////////////////////

struct TReadPosition
{
    ui32 File = 0;
    ui32 BlockIndex = 0;
};

// The same random positions for both layouts and all datasets (and the same
// as in the tablet bench)
TVector<TReadPosition> MakeReadPositions(ui32 readBlocks)
{
    Y_ABORT_UNLESS(readBlocks && BlocksPerFile % readBlocks == 0);
    const ui32 slots = BlocksPerFile / readBlocks;

    TReallyFastRng32 rng(static_cast<ui64>(readBlocks) * BlockSize);
    TVector<TReadPosition> positions(Reserve(ReadPositionCount));
    for (ui32 i = 0; i < ReadPositionCount; ++i) {
        const ui32 file = rng.Uniform(FilesPerDataset);
        const ui32 slot = rng.Uniform(slots);
        positions.push_back({.File = file, .BlockIndex = slot * readBlocks});
    }
    return positions;
}

const TVector<TReadPosition>& GetReadPositions(ui32 readBlocks)
{
    static const auto positions4KiB = MakeReadPositions(4_KB / BlockSize);
    static const auto positions1MiB = MakeReadPositions(1_MB / BlockSize);

    switch (readBlocks) {
        case 4_KB / BlockSize: return positions4KiB;
        case 1_MB / BlockSize: return positions1MiB;
    }
    Y_ABORT("unexpected read size %u blocks", readBlocks);
}

template <ui32 HasherType, EDataset Dataset>
void RunFindBlocks(NBench::NCpu::TParams& iface, ui64 readSize)
{
    const ui32 readBlocks = readSize / BlockSize;
    const auto& layout = GetLayout<HasherType, Dataset>();
    const auto& positions = GetReadPositions(readBlocks);

    for (size_t i = 0; i < iface.Iterations(); ++i) {
        const auto& p = positions[i % positions.size()];
        layout.Read(GetNodeId(p.File), p.BlockIndex, readBlocks);
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

#define RANGE_LAYOUT_BENCHMARK(layout, hasherType, dataset, readName, size)    \
    Y_CPU_BENCHMARK(                                                           \
        TMixedBlocks_RangeLayout_##layout##_##dataset##_##readName,            \
        iface)                                                                 \
    {                                                                          \
        RunFindBlocks<hasherType, EDataset::dataset>(iface, size);             \
    }                                                                          \
// RANGE_LAYOUT_BENCHMARK

#define RANGE_LAYOUT_BENCHMARKS(dataset)                                       \
    RANGE_LAYOUT_BENCHMARK(G64, G64HasherType, dataset, 4KiB, 4_KB)            \
    RANGE_LAYOUT_BENCHMARK(G256, G256HasherType, dataset, 4KiB, 4_KB)          \
    RANGE_LAYOUT_BENCHMARK(G64, G64HasherType, dataset, 1MiB, 1_MB)            \
    RANGE_LAYOUT_BENCHMARK(G256, G256HasherType, dataset, 1MiB, 1_MB)          \
// RANGE_LAYOUT_BENCHMARKS

RANGE_LAYOUT_BENCHMARKS(Written)
RANGE_LAYOUT_BENCHMARKS(Compacted)
RANGE_LAYOUT_BENCHMARKS(Ow32)
RANGE_LAYOUT_BENCHMARKS(Ow72)
RANGE_LAYOUT_BENCHMARKS(Ow288)
RANGE_LAYOUT_BENCHMARKS(Ow72Dm)
RANGE_LAYOUT_BENCHMARKS(Ow1152)

#undef RANGE_LAYOUT_BENCHMARKS
#undef RANGE_LAYOUT_BENCHMARK
