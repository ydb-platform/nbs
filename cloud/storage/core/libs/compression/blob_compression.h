#pragma once

#include "codec.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/protos/compression.pb.h>

#include <contrib/ydb/core/base/blobstorage_grouptype.h>
#include <contrib/ydb/library/actors/util/rope.h>

#include <util/generic/array_ref.h>
#include <util/generic/buffer.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/system/yassert.h>

#include <algorithm>
#include <concepts>
#include <optional>
#include <ranges>
#include <utility>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

bool IsWorthStoringCompressed(
    ui64 compressedSize,
    ui64 size,
    ui32 minSavedPercent);

struct THugeBlobParams
{
    // Encoded part slot sizes in bytes; must be sorted for compression
    // decisions. Sorted by NormalizeBlobCompressionConfig.
    TVector<ui32> SlotSizes;

    // On-disk header bytes added after erasure alignment and CRC.
    ui32 HeaderSize = 0;

    // Effective VDisk thresholds, after append-block alignment and +1,
    // including the on-disk header but before slot rounding.
    // Zero treats every blob as huge for that media kind.
    // MinPartSizeHDD covers HDD/hybrid.
    ui32 MinPartSizeHDD = 0;
    ui32 MinPartSizeSSD = 0;

    ui32 GetMinPartSize(bool isSsd) const
    {
        return isSsd ? MinPartSizeSSD : MinPartSizeHDD;
    }
};

struct TBlobCompressionConfig
{
    NProto::ECompressionCodec Codec = NProto::COMPRESSION_CODEC_NONE;
    ui32 BlockSize = 0;
    // Rounded up to a positive multiple of BlockSize by
    // NormalizeBlobCompressionConfig.
    ui64 ChunkSize = 0;

    // A blob keeps the compressed format only if it saves strictly more than
    // this percentage. With HugeBlobs it applies to non-huge blobs.
    ui64 MinSavingsPercent = 0;

    // Set if huge blobs are kept compressed by the huge blob rule.
    std::optional<THugeBlobParams> HugeBlobs;

    TBlobCompressionConfig() = default;

    TBlobCompressionConfig(
        NProto::ECompressionCodec codec,
        ui32 blockSize,
        ui64 chunkSize,
        ui64 minSavingsPercent);

    TBlobCompressionConfig(
        ui32 blockSize,
        ui64 chunkSize,
        TVector<ui32> hugeBlobSlotSizes,
        ui32 hugeBlobHeaderSize,
        ui32 minHugeBlobPartSizeHDD,
        ui32 minHugeBlobPartSizeSSD,
        ui64 minSavingsPercent);
};

// Checks the codec, the block size and the chunk size, rounds the chunk size
// up and sorts the huge blob slot sizes.
NProto::TError NormalizeBlobCompressionConfig(TBlobCompressionConfig& config);

bool ShouldKeepCompressedBlob(
    ui64 originalSize,
    ui64 compressedSize,
    ui64 minSavingsPercent);

// Compares payload savings or encoded part sizes, including the on-disk header.
// isSsd selects the SSD threshold; false selects the HDD/hybrid threshold.
// groupType and crcMode must be valid; payloads larger than ui32 are rejected.
// Without config.HugeBlobs only the payload savings are compared.
bool ShouldKeepCompressedBlob(
    ui64 originalSize,
    ui64 compressedSize,
    bool isSsd,
    const NKikimr::TBlobStorageGroupType& groupType,
    NKikimr::TErasureType::ECrcMode crcMode,
    const TBlobCompressionConfig& config);

TVector<ui32> SplitIntoChunks(TConstArrayRef<ui32> runSizes, ui32 chunkSize);

struct TCompressedBlob
{
    TString Content;
    NProto::TBlobCompressionInfo Info;
};

enum class ECompressDecision
{
    CompressChunk,
    SkipChunk,
    StopBlobCompression
};

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateCompressionInput(
    ui32 blockSize,
    ui32 chunkSize,
    size_t dataSize,
    TConstArrayRef<ui32> chunkSizes);

void InitCompressionInfo(
    NProto::ECompressionCodec codec,
    ui32 chunkSize,
    TConstArrayRef<ui32> chunkSizes,
    NProto::TBlobCompressionInfo& info);

NProto::TError ApplyCompressionDecision(
    ECompressDecision decision,
    TStringBuf remainingData,
    TConstArrayRef<ui32> remainingChunkSizes,
    size_t storedSize,
    size_t compressedSize,
    TCompressedBlob& result);

}   // namespace NDetail

template <typename T>
concept TCompressedChunkVisitor =
    requires(T visitor, ui64 compressedSize, ui64 size) {
        {
            visitor(compressedSize, size)
        } -> std::same_as<ECompressDecision>;
    };

template <TCompressedChunkVisitor TVisitor>
TResultOrError<TCompressedBlob> CompressChunks(
    NProto::ECompressionCodec codec,
    ui32 blockSize,
    ui32 chunkSize,
    TVisitor&& compressedChunkVisitor,
    TStringBuf data,
    TConstArrayRef<ui32> uncompressedChunkSizes)
{
    const auto codecOrError = GetCompressionCodec(codec);
    if (HasError(codecOrError.GetError())) {
        return codecOrError.GetError();
    }
    const auto* blockCodec = codecOrError.GetResult();

    const auto error = NDetail::ValidateCompressionInput(
        blockSize,
        chunkSize,
        data.size(),
        uncompressedChunkSizes);
    if (HasError(error)) {
        return error;
    }

    TCompressedBlob result;
    NDetail::InitCompressionInfo(
        codec,
        chunkSize,
        uncompressedChunkSizes,
        result.Info);

    auto& content = result.Content;

    size_t offset = 0;
    try {
        content.reserve(blockCodec->MaxCompressedLength(data));

        for (size_t chunkIdx = 0; chunkIdx < uncompressedChunkSizes.size();
             ++chunkIdx)
        {
            size_t size = uncompressedChunkSizes[chunkIdx];
            const auto chunk = data.SubStr(offset, size);
            const size_t storedSize = content.size();
            const size_t maxChunkSize =
                Max(chunk.size(), blockCodec->MaxCompressedLength(chunk));
            content.ReserveAndResize(storedSize + maxChunkSize);

            const size_t compressedSize =
                blockCodec->Compress(chunk, content.begin() + storedSize);
            const auto decision = compressedChunkVisitor(compressedSize, size);
            const auto decisionError = NDetail::ApplyCompressionDecision(
                decision,
                data.SubStr(offset),
                uncompressedChunkSizes.subspan(chunkIdx),
                storedSize,
                compressedSize,
                result);
            if (HasError(decisionError)) {
                return decisionError;
            }
            if (decision == ECompressDecision::StopBlobCompression) {
                return result;
            }
            offset += size;
        }
    } catch (...) {
        return MakeError(
            E_FAIL,
            TStringBuilder()
                << "failed to compress chunk: " << CurrentExceptionMessage());
    }

    return result;
}

// Compresses data chunk by chunk. chunkSize is a multiple of blockSize.
// chunkSizes are the uncompressed chunk sizes: each one is a nonzero
// multiple of blockSize and at most chunkSize, their sum is data.size(). A
// chunk which is not worth storing compressed is stored raw. Invalid
// arguments return E_ARGUMENT, codec failures return E_FAIL.
TResultOrError<TCompressedBlob> CompressChunks(
    NProto::ECompressionCodec codec,
    ui32 blockSize,
    ui32 chunkSize,
    ui32 minSavedPercent,
    TStringBuf data,
    TConstArrayRef<ui32> chunkSizes);

////////////////////////////////////////////////////////////////////////////////

// Offsets of the chunks of a compressed blob.
class TBlobChunkLayout
{
private:
    // Codec of the chunks which are not raw.
    const NBlockCodecs::ICodec* Codec = nullptr;
    ui32 ChunkCount = 0;
    ui64 UncompressedSize = 0;
    // Regular chunks: the size of every chunk except the last one. Zero for
    // explicit chunks.
    ui64 RegularChunkSize = 0;
    // Explicit chunks: Offsets[i] is the offset of chunk i in the uncompressed
    // blob, Offsets.back() is the uncompressed blob size. Empty for regular
    // chunks.
    TVector<ui64> Offsets;
    // StoredOffsets[i] is the offset of chunk i in the stored blob,
    // StoredOffsets.back() is the stored blob size.
    TVector<ui64> StoredOffsets;

public:
    static TResultOrError<TBlobChunkLayout> Create(
        const NProto::TBlobCompressionInfo& info,
        ui64 blobSize,
        ui32 blockSize);

    const NBlockCodecs::ICodec* GetCodec() const
    {
        return Codec;
    }

    ui32 GetChunkCount() const
    {
        return ChunkCount;
    }

    ui64 GetUncompressedSize() const
    {
        return UncompressedSize;
    }

    // offset < GetUncompressedSize()
    ui32 GetChunkIndex(ui64 offset) const
    {
        Y_ABORT_UNLESS(offset < UncompressedSize);
        return RegularChunkSize
            ? offset / RegularChunkSize
            : FindExplicitChunk(offset);
    }

    ui64 GetChunkOffset(ui32 chunk) const
    {
        return RegularChunkSize ? chunk * RegularChunkSize : Offsets[chunk];
    }

    ui64 GetChunkLength(ui32 chunk) const
    {
        if (!RegularChunkSize) {
            return Offsets[chunk + 1] - Offsets[chunk];
        }
        return chunk + 1 == ChunkCount
            ? UncompressedSize - chunk * RegularChunkSize
            : RegularChunkSize;
    }

    ui64 GetSpanLength(ui32 firstChunk, ui32 lastChunk) const
    {
        return GetChunkOffset(lastChunk) + GetChunkLength(lastChunk)
            - GetChunkOffset(firstChunk);
    }

    ui64 GetStoredChunkOffset(ui32 chunk) const
    {
        return StoredOffsets[chunk];
    }

    ui64 GetStoredChunkLength(ui32 chunk) const
    {
        return StoredOffsets[chunk + 1] - StoredOffsets[chunk];
    }

    ui64 GetStoredSpanLength(ui32 firstChunk, ui32 lastChunk) const
    {
        return StoredOffsets[lastChunk + 1] - StoredOffsets[firstChunk];
    }

    // A compressed chunk is smaller than its data.
    bool IsRawChunk(ui32 chunk) const
    {
        return GetStoredChunkLength(chunk) == GetChunkLength(chunk);
    }

    // Returns the chunk containing a byte of the stored blob.
    ui64 GetChunkIdxByStoredOffset(ui64 offset) const
    {
        Y_ABORT_UNLESS(ChunkCount && offset < StoredOffsets.back());
        const auto next = std::upper_bound(
            StoredOffsets.begin(),
            StoredOffsets.end(),
            offset);
        return next - StoredOffsets.begin() - 1;
    }

private:
    ui32 FindExplicitChunk(ui64 offset) const;
};

// Returns the chunk which holds the uncompressed offset. previousChunkHint is
// the chunk of the previous offset. Callers go through offsets in ascending
// order and several offsets in a row often fall into one chunk, so a lot of
// calls hit it and skip the search.
inline ui32 FindChunk(
    const TBlobChunkLayout& layout,
    std::optional<ui32> previousChunkHint,
    ui64 offset)
{
    if (previousChunkHint) {
        const ui64 begin = layout.GetChunkOffset(*previousChunkHint);
        const ui64 end = begin + layout.GetChunkLength(*previousChunkHint);
        if (begin <= offset && offset < end) {
            return *previousChunkHint;
        }
    }
    return layout.GetChunkIndex(offset);
}

////////////////////////////////////////////////////////////////////////////////

// out.size() is layout.GetChunkLength(chunk).
NProto::TError DecompressChunk(
    const TBlobChunkLayout& layout,
    ui32 chunk,
    TStringBuf stored,
    TArrayRef<char> out);

// out.size() is layout.GetSpanLength(firstChunk, lastChunk).
NProto::TError DecompressChunks(
    const TBlobChunkLayout& layout,
    TStringBuf stored,
    ui32 firstChunk,
    ui32 lastChunk,
    TArrayRef<char> out);

// Returns the next size bytes of iter, copying them into buffer only if they
// span rope segments. iter has at least size bytes left.
TStringBuf ExtractContiguous(
    TRope::TConstIterator& iter,
    size_t size,
    TBuffer& buffer);

struct TStoredReadOptions
{
    // Maximum gap in stored bytes between consecutive requested pieces.
    ui64 MaxGap;
};

// One contiguous read of the stored blob, e.g. one TEvGet query.
struct TStoredRead
{
    size_t Offset;
    size_t Length;

    // Slice of the original sequence of uncompressed ranges.
    size_t FirstRange;
    size_t RangeCount;
};

// The layout, rope and any supplied read plan must outlive the reader.
class TStoredChunkReader
{
private:
    const TBlobChunkLayout& Layout;
    const TConstArrayRef<TStoredRead> Reads;
    TRope::TConstIterator Iter;
    size_t RemainingBytes;
    TBuffer Stored;
    TBuffer Decoded;

    size_t ReadIndex;
    size_t OffsetInRead;

public:
    // Consume the next bytes in rope order, even for disjoint chunks.
    TStoredChunkReader(const TBlobChunkLayout& layout, const TRope& data);

    // The rope contains the concatenated responses. Skip gaps within each
    // planned read. An empty plan consumes bytes in rope order.
    TStoredChunkReader(
        const TBlobChunkLayout& layout,
        const TRope& data,
        TConstArrayRef<TStoredRead> reads);

    size_t GetRemainingBytes() const
    {
        return RemainingBytes;
    }

    // Returns the uncompressed data of a complete stored chunk.
    // The data is valid until the next call.
    TResultOrError<TStringBuf> ReadChunk(ui32 chunk);

    // Reads size bytes of a raw chunk at byte offset offsetInChunk. Without a
    // plan the rope must already be positioned at the first requested byte.
    // The data is valid until the next call.
    // Returns E_ARGUMENT for a missing or compressed chunk, an empty or
    // out-of-bounds range, or insufficient rope bytes.
    TResultOrError<TStringBuf>
    ReadRawBlocks(ui32 chunk, ui64 offsetInChunk, ui64 size);

private:
    TResultOrError<TStringBuf>
    ReadStoredBytes(ui32 chunk, ui64 offsetInChunk, size_t size);
};

////////////////////////////////////////////////////////////////////////////////

struct TBlobRange
{
    ui64 Offset = 0;
    ui64 Length = 0;
};

/**
 * Checks one range of a sequence which go in ascending order.
 *
 * @param layout - Chunk layout of the blob.
 * @param range - Range of the uncompressed blob to check.
 * @param prevEnd - End offset of the previous range, zero for the first one.
 *
 * @return - E_ARGUMENT if the range is empty, starts before prevEnd or does
 *  not lie inside the uncompressed blob.
 */
NProto::TError ValidateBlobRange(
    const TBlobChunkLayout& layout,
    const TBlobRange& range,
    ui64 prevEnd);

// Adjacent chunks in the closed interval [FirstChunk, LastChunk].
struct TChunkSpan
{
    ui32 FirstChunk = 0;
    ui32 LastChunk = 0;
};

// A container of blob ranges or a view that computes them on demand.
template <typename T>
concept TBlobRanges = std::ranges::input_range<T>
    && std::convertible_to<std::ranges::range_reference_t<T>, TBlobRange>;

// Receives the bytes of a range one chunk at a time.
template <typename T>
concept TChunkPieceVisitor = requires(
    T visitor,
    size_t rangeIndex,
    ui64 offsetInRange,
    TStringBuf piece)
{
    { visitor(rangeIndex, offsetInRange, piece) } -> std::same_as<void>;
};

/**
 * Finds the chunks which hold the given ranges of the uncompressed blob and
 * joins adjacent chunks into spans. A span is a contiguous part of the stored
 * blob.
 *
 * @param layout - Chunk layout of the blob.
 * @param ranges - Nonempty blob ranges in ascending order without overlap.
 *
 * @return - Spans in ascending order, a chunk belongs to at most one span.
 *  E_ARGUMENT for an invalid range.
 */
template <TBlobRanges TRanges>
TResultOrError<TVector<TChunkSpan>> FindChunkSpans(
    const TBlobChunkLayout& layout,
    TRanges&& ranges)
{
    TVector<TChunkSpan> spans;

    ui64 prevEnd = 0;
    std::optional<ui32> chunk;
    for (const TBlobRange range: ranges) {
        auto error = ValidateBlobRange(layout, range, prevEnd);
        if (HasError(error)) {
            return error;
        }
        const ui64 rangeEnd = range.Offset + range.Length;

        const ui32 firstChunk = FindChunk(layout, chunk, range.Offset);
        const ui32 lastChunk = FindChunk(layout, firstChunk, rangeEnd - 1);
        chunk = lastChunk;

        if (spans && firstChunk <= spans.back().LastChunk + 1) {
            spans.back().LastChunk = lastChunk;
        } else {
            spans.push_back({firstChunk, lastChunk});
        }

        prevEnd = rangeEnd;
    }

    return spans;
}

namespace NDetail {

inline ui64
StoredRangeBegin(const TBlobChunkLayout& layout, ui32 chunk, ui64 offset)
{
    const ui64 begin = layout.GetStoredChunkOffset(chunk);
    return layout.IsRawChunk(chunk)
               ? begin + (offset - layout.GetChunkOffset(chunk))
               : begin;
}

}   // namespace NDetail

/**
 * Maps uncompressed byte ranges to reads of the stored blob. Compressed
 * chunks are read in full. Raw chunks contribute the requested bytes.
 * Overlapping and adjacent reads are joined.
 *
 * @param layout - Chunk layout of the blob.
 * @param ranges - Nonempty uncompressed byte ranges in ascending order
 *  without overlap.
 * @param options - Join reads separated by at most options.MaxGap stored
 *  bytes, including those bytes in the resulting read.
 *
 * @return - Disjoint reads in stored byte order, each identifying the slice
 *  of ranges it covers, or E_ARGUMENT for an invalid range.
 */
template <TBlobRanges TRanges>
TResultOrError<TVector<TStoredRead>> PlanStoredReads(
    const TBlobChunkLayout& layout,
    TRanges&& ranges,
    TStoredReadOptions options)
{
    TVector<TStoredRead> reads;
    ui64 prevEnd = 0;
    ui64 prevStoredEnd = 0;
    size_t rangeIndex = 0;
    std::optional<ui32> chunk;
    for (const TBlobRange range: ranges) {
        auto error = ValidateBlobRange(layout, range, prevEnd);
        if (HasError(error)) {
            return error;
        }
        const ui64 rangeEnd = range.Offset + range.Length;
        const ui32 firstChunk = FindChunk(layout, chunk, range.Offset);
        const ui32 lastChunk = FindChunk(layout, firstChunk, rangeEnd - 1);

        const ui64 storedBegin =
            NDetail::StoredRangeBegin(layout, firstChunk, range.Offset);
        const ui64 storedEnd =
            layout.GetStoredChunkOffset(lastChunk) +
            (layout.IsRawChunk(lastChunk)
                 ? rangeEnd - layout.GetChunkOffset(lastChunk)
                 : layout.GetStoredChunkLength(lastChunk));

        if (reads && (storedBegin <= prevStoredEnd ||
                      storedBegin - prevStoredEnd <= options.MaxGap))
        {
            auto& read = reads.back();
            read.Length = storedEnd - read.Offset;
            ++read.RangeCount;
        } else {
            reads.push_back(
                {.Offset = storedBegin,
                 .Length = storedEnd - storedBegin,
                 .FirstRange = rangeIndex,
                 .RangeCount = 1});
        }

        chunk = lastChunk;
        prevEnd = rangeEnd;
        prevStoredEnd = storedEnd;
        ++rangeIndex;
    }

    return reads;
}

namespace NDetail {

template <
    bool ReadWholeChunks,
    TBlobRanges TRanges,
    TChunkPieceVisitor TVisitor>
NProto::TError ReadBlobRanges(
    const TBlobChunkLayout& layout,
    TConstArrayRef<TStoredRead> reads,
    const TRope& data,
    TRanges&& ranges,
    TVisitor&& visitor)
{
    auto reader = ReadWholeChunks ? TStoredChunkReader(layout, data)
                                  : TStoredChunkReader(layout, data, reads);

    size_t rangeIndex = 0;
    std::optional<ui32> chunk;
    TStringBuf chunkData;
    for (const TBlobRange range: ranges) {
        const ui64 rangeEnd = range.Offset + range.Length;

        // Goes through the range chunk by chunk. A compressed chunk stays
        // decoded for later ranges in the same chunk. Each step gives the
        // visitor the part of the range which lies in the current chunk.
        ui64 offset = range.Offset;
        while (offset < rangeEnd) {
            // the current chunk is the hint: the offset is usually still in it
            const ui32 nextChunk = FindChunk(layout, chunk, offset);
            const ui64 chunkOffset = layout.GetChunkOffset(nextChunk);
            TStringBuf piece;
            if (!ReadWholeChunks && layout.IsRawChunk(nextChunk)) {
                const ui64 offsetInChunk = offset - chunkOffset;
                const ui64 size = std::min(
                    rangeEnd - offset,
                    layout.GetChunkLength(nextChunk) - offsetInChunk);
                const auto result =
                    reader.ReadRawBlocks(nextChunk, offsetInChunk, size);
                if (HasError(result)) {
                    return result.GetError();
                }
                piece = result.GetResult();
            } else {
                if (nextChunk != chunk) {
                    const auto result = reader.ReadChunk(nextChunk);
                    if (HasError(result)) {
                        return result.GetError();
                    }
                    chunkData = result.GetResult();
                }
                piece =
                    chunkData.SubStr(offset - chunkOffset, rangeEnd - offset);
            }
            chunk = nextChunk;

            visitor(rangeIndex, offset - range.Offset, piece);
            offset += piece.size();
        }

        ++rangeIndex;
    }

    if (reader.GetRemainingBytes()) {
        return MakeError(
            E_ARGUMENT,
            "stored bytes are left after the chunks of the ranges");
    }

    return {};
}

}   // namespace NDetail

/**
 * Reads ranges from complete stored chunks, decompressing each chunk once.
 *
 * @param layout - Chunk layout of the blob.
 * @param data - Stored bytes of the spans returned by FindChunkSpans for these
 *  ranges, concatenated in span order. Raw chunks are included in full.
 * @param ranges - Exactly the uncompressed ranges validated by FindChunkSpans,
 *  in the same order. Decoding skips range validation.
 * @param visitor - Called as visitor(rangeIndex, offsetInRange, piece).
 *  A range crossing a chunk boundary is delivered in several pieces.
 *  Each piece is valid until the visitor returns.
 *
 * @return - Success or E_ARGUMENT for missing or extra stored bytes or
 *  decompression failures. Some pieces may already be delivered.
 */
template <TBlobRanges TRanges, TChunkPieceVisitor TVisitor>
NProto::TError ReadRangesFromChunks(
    const TBlobChunkLayout& layout,
    const TRope& data,
    TRanges&& ranges,
    TVisitor&& visitor)
{
    return NDetail::ReadBlobRanges<true>(
        layout,
        {},
        data,
        std::forward<TRanges>(ranges),
        std::forward<TVisitor>(visitor));
}

/**
 * Restores the requested byte ranges from planned reads. Each requested
 * compressed chunk is decompressed once.
 *
 * @param layout - Chunk layout of the blob.
 * @param reads - Reads from PlanStoredReads in their original order. An empty
 *  plan requires empty ranges and data.
 * @param data - Stored bytes concatenated in read order. Include gaps within
 *  each read and omit gaps between reads.
 * @param ranges - Exactly the uncompressed ranges validated by PlanStoredReads
 *  for the supplied reads, in the same order. Decoding skips range validation.
 * @param visitor - Called as visitor(rangeIndex, offsetInRange, piece).
 *  Pieces follow range and byte order. A range crossing a chunk boundary is
 *  delivered in several pieces. Each piece is valid until the visitor returns.
 *
 * @return - Success or E_ARGUMENT for missing or extra stored bytes or
 *  decompression failures. Some pieces may already be delivered.
 */
template <TBlobRanges TRanges, TChunkPieceVisitor TVisitor>
NProto::TError DecodeStoredReads(
    const TBlobChunkLayout& layout,
    TConstArrayRef<TStoredRead> reads,
    const TRope& data,
    TRanges&& ranges,
    TVisitor&& visitor)
{
    if (reads.empty()) {
        if (!data.empty() ||
            std::ranges::begin(ranges) != std::ranges::end(ranges))
        {
            return MakeError(
                E_ARGUMENT,
                "empty read plan requires empty ranges and data");
        }
        return {};
    }

    return NDetail::ReadBlobRanges<false>(
        layout,
        reads,
        data,
        std::forward<TRanges>(ranges),
        std::forward<TVisitor>(visitor));
}

////////////////////////////////////////////////////////////////////////////////

ui64 EstimateCompressedSize(
    const NBlockCodecs::ICodec& codec,
    TStringBuf data,
    ui64 chunkSize);

}   // namespace NCloud
