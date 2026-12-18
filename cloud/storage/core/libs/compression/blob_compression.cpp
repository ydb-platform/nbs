#include "blob_compression.h"

#include <cloud/storage/core/libs/common/numeric.h>
#include <cloud/storage/core/libs/tablet/huge_blob.h>

#include <util/generic/algorithm.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>

#include <cstring>
#include <iterator>
#include <utility>

namespace NCloud {


namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateCompressionInput(
    ui32 blockSize,
    ui32 chunkSize,
    size_t dataSize,
    TConstArrayRef<ui32> chunkSizes)
{
    if (!blockSize || !chunkSize || chunkSize % blockSize != 0) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "invalid chunk size " << chunkSize
                             << " for block size " << blockSize);
    }

    if (chunkSizes.empty()) {
        return MakeError(E_ARGUMENT, "chunk sizes are empty");
    }

    size_t offset = 0;
    for (ui32 size: chunkSizes) {
        if (!size || size % blockSize != 0 || size > chunkSize ||
            size > dataSize - offset)
        {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "invalid chunk size " << size << " at offset " << offset
                    << ", data size " << dataSize);
        }

        offset += size;
    }

    if (offset != dataSize) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "chunk sizes doesn't match data size, size of all chunks: "
                << offset << " size of data " << dataSize);
    }

    return {};
}

void InitCompressionInfo(
    NProto::ECompressionCodec codec,
    ui32 chunkSize,
    TConstArrayRef<ui32> chunkSizes,
    NProto::TBlobCompressionInfo& info)
{
    info.SetCodec(codec);

    const bool fullChunks = !chunkSizes.empty() &&
                            AllOf(
                                chunkSizes.first(chunkSizes.size() - 1),
                                [=](ui32 size) { return size == chunkSize; });
    if (fullChunks) {
        auto* regular = info.MutableRegularChunks();
        regular->SetMaxUncompressedChunkSize(chunkSize);
        regular->SetLastUncompressedChunkSize(chunkSizes.back());
    } else {
        info.MutableExplicitChunks()->MutableUncompressedChunkSizes()->Assign(
            chunkSizes.begin(),
            chunkSizes.end());
    }
}

NProto::TError ApplyCompressionDecision(
    ECompressDecision decision,
    TStringBuf remainingData,
    TConstArrayRef<ui32> remainingChunkSizes,
    size_t storedSize,
    size_t compressedSize,
    TCompressedBlob& result)
{
    auto& content = result.Content;
    auto& info = result.Info;
    const size_t size = remainingChunkSizes.front();

    // A non-shrinking chunk must be stored raw.
    if (compressedSize >= size && decision == ECompressDecision::CompressChunk)
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "compressed chunk size " << compressedSize
                << " is not smaller than uncompressed size " << size);
    }

    switch (decision) {
        case ECompressDecision::CompressChunk:
            content.resize(storedSize + compressedSize);
            info.AddCompressedChunkSizes(compressedSize);
            break;
        case ECompressDecision::SkipChunk:
            content.resize(storedSize + size);
            memcpy(content.begin() + storedSize, remainingData.data(), size);
            info.AddCompressedChunkSizes(0);
            break;
        case ECompressDecision::StopBlobCompression:
            content.resize(storedSize + remainingData.size());
            memcpy(
                content.begin() + storedSize,
                remainingData.data(),
                remainingData.size());
            for (size_t i = 0; i < remainingChunkSizes.size(); ++i) {
                info.AddCompressedChunkSizes(0);
            }
            break;
        default:
            return MakeError(E_ARGUMENT, "invalid compression decision");
    }

    return {};
}

}   // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

bool IsWorthStoringCompressed(
    ui64 compressedSize,
    ui64 size,
    ui32 minSavedPercent)
{
    return compressedSize < size && minSavedPercent <= 100
        && compressedSize * 100 <= size * (100 - minSavedPercent);
}

TBlobCompressionConfig::TBlobCompressionConfig(
    NProto::ECompressionCodec codec,
    ui32 blockSize,
    ui64 chunkSize,
    ui64 minSavingsPercent)
    : Codec(codec)
    , BlockSize(blockSize)
    , ChunkSize(chunkSize)
    , MinSavingsPercent(minSavingsPercent)
{}

TBlobCompressionConfig::TBlobCompressionConfig(
    ui32 blockSize,
    ui64 chunkSize,
    TVector<ui32> hugeBlobSlotSizes,
    ui32 hugeBlobHeaderSize,
    ui32 minHugeBlobPartSizeHDD,
    ui32 minHugeBlobPartSizeSSD,
    ui64 minSavingsPercent)
    : BlockSize(blockSize)
    , ChunkSize(chunkSize)
    , MinSavingsPercent(minSavingsPercent)
    , HugeBlobs(THugeBlobParams{
          .SlotSizes = std::move(hugeBlobSlotSizes),
          .HeaderSize = hugeBlobHeaderSize,
          .MinPartSizeHDD = minHugeBlobPartSizeHDD,
          .MinPartSizeSSD = minHugeBlobPartSizeSSD})
{}

NProto::TError NormalizeBlobCompressionConfig(TBlobCompressionConfig& config)
{
    const auto codec = GetCompressionCodec(config.Codec);
    if (HasError(codec.GetError())) {
        return codec.GetError();
    }
    if (!config.BlockSize) {
        return MakeError(E_ARGUMENT, "Block size must be nonzero");
    }
    if (config.ChunkSize <= Max<ui32>()) {
        const ui64 blockSize = config.BlockSize;
        config.ChunkSize =
            (Max(config.ChunkSize, blockSize) + blockSize - 1) / blockSize *
            blockSize;
    }
    if (config.ChunkSize > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "Compression chunk size exceeds ui32");
    }
    if (config.HugeBlobs) {
        SortUnique(config.HugeBlobs->SlotSizes);
    }
    return {};
}

bool ShouldKeepCompressedBlob(
    ui64 originalSize,
    ui64 compressedSize,
    ui64 minSavingsPercent)
{
    if (minSavingsPercent >= 100 || compressedSize >= originalSize) {
        return false;
    }
    const ui64 minSavings = PercentOf(originalSize, minSavingsPercent);
    return originalSize - compressedSize > minSavings;
}

bool ShouldKeepCompressedBlob(
    ui64 originalSize,
    ui64 compressedSize,
    bool isSsd,
    const NKikimr::TBlobStorageGroupType& groupType,
    NKikimr::TErasureType::ECrcMode crcMode,
    const TBlobCompressionConfig& config)
{
    if (originalSize > Max<ui32>() || compressedSize > Max<ui32>()) {
        return false;
    }
    if (!config.HugeBlobs) {
        return ShouldKeepCompressedBlob(
            originalSize,
            compressedSize,
            config.MinSavingsPercent);
    }
    const auto& hugeBlobs = *config.HugeBlobs;
    const ui32 hugeBlobThreshold = hugeBlobs.GetMinPartSize(isSsd);
    if (!IsHugeBlob(
            originalSize,
            groupType,
            crcMode,
            hugeBlobs.HeaderSize,
            hugeBlobThreshold))
    {
        return ShouldKeepCompressedBlob(
            originalSize,
            compressedSize,
            config.MinSavingsPercent);
    }

    if (!IsHugeBlob(
            compressedSize,
            groupType,
            crcMode,
            hugeBlobs.HeaderSize,
            hugeBlobThreshold))
    {
        return false;
    }
    const ui64 originalPartSize =
        groupType.MaxPartSize(crcMode, static_cast<ui32>(originalSize)) +
        hugeBlobs.HeaderSize;
    const ui64 compressedPartSize =
        groupType.MaxPartSize(crcMode, static_cast<ui32>(compressedSize)) +
        hugeBlobs.HeaderSize;
    const auto originalSlot = LowerBound(
        hugeBlobs.SlotSizes.begin(),
        hugeBlobs.SlotSizes.end(),
        originalPartSize);
    const auto compressedSlot = LowerBound(
        hugeBlobs.SlotSizes.begin(),
        hugeBlobs.SlotSizes.end(),
        compressedPartSize);
    return originalSlot != hugeBlobs.SlotSizes.end() &&
           compressedSlot != hugeBlobs.SlotSizes.end() &&
           *compressedSlot < *originalSlot;
}

TVector<ui32> SplitIntoChunks(TConstArrayRef<ui32> runSizes, ui32 chunkSize)
{
    TVector<ui32> chunkSizes;
    if (!chunkSize) {
        return chunkSizes;
    }

    for (ui32 runSize: runSizes) {
        while (runSize) {
            chunkSizes.push_back(Min(runSize, chunkSize));
            runSize -= chunkSizes.back();
        }
    }
    return chunkSizes;
}

TResultOrError<TCompressedBlob> CompressChunks(
    NProto::ECompressionCodec codec,
    ui32 blockSize,
    ui32 chunkSize,
    ui32 minSavedPercent,
    TStringBuf data,
    TConstArrayRef<ui32> chunkSizes)
{
    struct TMinSavedPercentVisitor
    {
        ui32 MinSavedPercent;

        ECompressDecision operator()(ui64 compressedSize, ui64 size) const
        {
            return IsWorthStoringCompressed(
                       compressedSize,
                       size,
                       MinSavedPercent)
                       ? ECompressDecision::CompressChunk
                       : ECompressDecision::SkipChunk;
        }
    };

    auto visitor = TMinSavedPercentVisitor{minSavedPercent};

    return CompressChunks(
        codec,
        blockSize,
        chunkSize,
        visitor,
        data,
        chunkSizes);
}

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TBlobChunkLayout> TBlobChunkLayout::Create(
    const NProto::TBlobCompressionInfo& info,
    ui64 blobSize,
    ui32 blockSize)
{
    const auto codec = GetCompressionCodec(info.GetCodec());
    if (HasError(codec)) {
        return codec.GetError();
    }

    const auto& compressedSizes = info.GetCompressedChunkSizes();
    const size_t chunkCount = compressedSizes.size();
    if (!blockSize || !chunkCount) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid chunk count " << chunkCount << " or block size "
            << blockSize);
    }

    TBlobChunkLayout layout;
    layout.Codec = codec.GetResult();
    layout.ChunkCount = chunkCount;
    layout.StoredOffsets.yresize(chunkCount + 1);

    ui64 storedOffset = 0;

    const auto invalidChunk = [&] (size_t i, ui32 chunkSize) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "chunk " << i << " has invalid sizes: " << compressedSizes[i]
            << " compressed, " << chunkSize << " uncompressed");
    };

    if (info.HasRegularChunks()) {
        const auto& regular = info.GetRegularChunks();
        const ui32 maxSize = regular.GetMaxUncompressedChunkSize();
        const ui32 lastSize = regular.GetLastUncompressedChunkSize();
        if (!maxSize || maxSize % blockSize != 0
                || !lastSize || lastSize % blockSize != 0
                || lastSize > maxSize)
        {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "invalid regular chunks: maximum " << maxSize
                << ", last " << lastSize << ", block size " << blockSize);
        }

        for (size_t i = 0; i < chunkCount; ++i) {
            const ui32 chunkSize = i + 1 == chunkCount ? lastSize : maxSize;
            const ui32 compressedSize = compressedSizes[i];
            if (compressedSize >= chunkSize) {
                return invalidChunk(i, chunkSize);
            }
            layout.StoredOffsets[i] = storedOffset;
            storedOffset += compressedSize ? compressedSize : chunkSize;
        }

        layout.RegularChunkSize = maxSize;
        layout.UncompressedSize =
            static_cast<ui64>(chunkCount - 1) * maxSize + lastSize;
    } else if (info.HasExplicitChunks()) {
        const auto& sizes =
            info.GetExplicitChunks().GetUncompressedChunkSizes();
        if (static_cast<size_t>(sizes.size()) != chunkCount) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "invalid chunk sizes: " << chunkCount << " stored, "
                << sizes.size() << " uncompressed");
        }

        layout.Offsets.yresize(chunkCount + 1);
        ui64 offset = 0;
        for (size_t i = 0; i < chunkCount; ++i) {
            const ui32 chunkSize = sizes[i];
            const ui32 compressedSize = compressedSizes[i];
            if (!chunkSize || chunkSize % blockSize != 0
                    || compressedSize >= chunkSize)
            {
                return invalidChunk(i, chunkSize);
            }
            layout.Offsets[i] = offset;
            offset += chunkSize;
            layout.StoredOffsets[i] = storedOffset;
            storedOffset += compressedSize ? compressedSize : chunkSize;
        }

        layout.Offsets[chunkCount] = offset;
        layout.UncompressedSize = offset;
    } else {
        return MakeError(E_ARGUMENT, "missing uncompressed chunk layout");
    }

    layout.StoredOffsets[chunkCount] = storedOffset;

    if (storedOffset != blobSize) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "chunks occupy " << storedOffset << " bytes, blob size is "
            << blobSize);
    }

    return layout;
}

ui32 TBlobChunkLayout::FindExplicitChunk(ui64 offset) const
{
    const auto next = UpperBound(Offsets.begin(), Offsets.end(), offset);
    return std::distance(Offsets.begin(), next) - 1;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError DecompressChunk(
    const TBlobChunkLayout& layout,
    ui32 chunk,
    TStringBuf stored,
    TArrayRef<char> out)
{
    if (chunk >= layout.GetChunkCount()
            || stored.size() != layout.GetStoredChunkLength(chunk)
            || out.size() != layout.GetChunkLength(chunk))
    {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid chunk " << chunk << " of " << layout.GetChunkCount()
            << ", stored size " << stored.size() << ", output size "
            << out.size());
    }

    const ui64 expected = out.size();

    if (layout.IsRawChunk(chunk)) {
        memcpy(out.data(), stored.data(), expected);
        return {};
    }

    const auto* codec = layout.GetCodec();

    try {
        const ui64 declared = codec->DecompressedLength(stored);
        if (declared != expected) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "chunk " << chunk << " declares " << declared
                << " uncompressed bytes, expected " << expected);
        }

        const ui64 decompressed = codec->Decompress(stored, out.data());
        if (decompressed != expected) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "chunk " << chunk << " decompressed to " << decompressed
                << " bytes, expected " << expected);
        }
    } catch (...) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "chunk " << chunk << " decompression failed: "
            << CurrentExceptionMessage());
    }

    return {};
}

NProto::TError DecompressChunks(
    const TBlobChunkLayout& layout,
    TStringBuf stored,
    ui32 firstChunk,
    ui32 lastChunk,
    TArrayRef<char> out)
{
    if (firstChunk > lastChunk || lastChunk >= layout.GetChunkCount()
            || stored.size()
                != layout.GetStoredSpanLength(firstChunk, lastChunk)
            || out.size() != layout.GetSpanLength(firstChunk, lastChunk))
    {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid chunk range [" << firstChunk << ", " << lastChunk
            << "] of " << layout.GetChunkCount() << " chunks, stored size "
            << stored.size() << ", output size " << out.size());
    }

    const ui64 outOffset = layout.GetChunkOffset(firstChunk);
    const ui64 storedOffset = layout.GetStoredChunkOffset(firstChunk);

    for (ui32 chunk = firstChunk; chunk <= lastChunk; ++chunk) {
        auto error = DecompressChunk(
            layout,
            chunk,
            stored.SubStr(
                layout.GetStoredChunkOffset(chunk) - storedOffset,
                layout.GetStoredChunkLength(chunk)),
            out.subspan(
                layout.GetChunkOffset(chunk) - outOffset,
                layout.GetChunkLength(chunk)));
        if (HasError(error)) {
            return error;
        }
    }

    return {};
}

TStringBuf ExtractContiguous(
    TRope::TConstIterator& iter,
    size_t size,
    TBuffer& buffer)
{
    if (iter.ContiguousSize() >= size) {
        const TStringBuf data(iter.ContiguousData(), size);
        iter += size;
        return data;
    }

    buffer.Resize(size);
    iter.ExtractPlainDataAndAdvance(buffer.Data(), size);
    return {buffer.Data(), size};
}

TStoredChunkReader::TStoredChunkReader(
    const TBlobChunkLayout& layout,
    const TRope& data)
    : TStoredChunkReader(layout, data, {})
{}

TStoredChunkReader::TStoredChunkReader(
    const TBlobChunkLayout& layout,
    const TRope& data,
    TConstArrayRef<TStoredRead> reads)
    : Layout(layout)
    , Reads(reads)
    , Iter(data.Begin())
    , RemainingBytes(data.GetSize())
    , ReadIndex(0)
    , OffsetInRead(0)
{}

TResultOrError<TStringBuf> TStoredChunkReader::ReadChunk(ui32 chunk)
{
    if (chunk >= Layout.GetChunkCount()) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid chunk " << chunk << " of " << Layout.GetChunkCount());
    }

    auto stored = ReadStoredBytes(chunk, 0, Layout.GetStoredChunkLength(chunk));
    if (HasError(stored) || Layout.IsRawChunk(chunk)) {
        return stored;
    }

    Decoded.Resize(Layout.GetChunkLength(chunk));
    auto error = DecompressChunk(
        Layout,
        chunk,
        stored.GetResult(),
        TArrayRef<char>(Decoded.Data(), Decoded.Size()));
    if (HasError(error)) {
        return error;
    }
    return TStringBuf(Decoded.Data(), Decoded.Size());
}

TResultOrError<TStringBuf>
TStoredChunkReader::ReadRawBlocks(ui32 chunk, ui64 offsetInChunk, ui64 size)
{
    if (chunk >= Layout.GetChunkCount()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "invalid chunk " << chunk << " of "
                             << Layout.GetChunkCount());
    }
    if (!Layout.IsRawChunk(chunk)) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "chunk " << chunk << " is compressed");
    }

    const ui64 chunkSize = Layout.GetChunkLength(chunk);
    if (!size || offsetInChunk >= chunkSize || size > chunkSize - offsetInChunk)
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "invalid raw range in chunk " << chunk
                             << ": offset " << offsetInChunk << ", size "
                             << size << ", chunk size " << chunkSize);
    }

    return ReadStoredBytes(chunk, offsetInChunk, size);
}

TResultOrError<TStringBuf>
TStoredChunkReader::ReadStoredBytes(ui32 chunk, ui64 offsetInChunk, size_t size)
{
    if (size > RemainingBytes) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "Incomplete "
                << (Layout.IsRawChunk(chunk) ? "raw" : "compressed")
                << " chunk " << chunk << ": expected " << size << " bytes, got "
                << RemainingBytes);
    }

    if (!Reads.empty()) {
        if (ReadIndex >= Reads.size()) {
            return MakeError(E_ARGUMENT, "no more planned reads");
        }

        const auto& read = Reads[ReadIndex];
        const ui64 offset = Layout.GetStoredChunkOffset(chunk) + offsetInChunk;
        if (offset < read.Offset) {
            return MakeError(E_ARGUMENT, "offset before planned read");
        }

        const ui64 begin = offset - read.Offset;
        if (begin < OffsetInRead || begin > read.Length ||
            size > read.Length - begin)
        {
            return MakeError(
                E_ARGUMENT,
                "range outside remaining planned read");
        }

        const ui64 gap = begin - OffsetInRead;
        if (gap > RemainingBytes - size) {
            return MakeError(E_ARGUMENT, "incomplete stored read after gap");
        }
        if (gap) {
            Iter += gap;
            RemainingBytes -= gap;
        }

        // Gaps between separate queries are absent from the rope.
        OffsetInRead = begin + size;
        if (OffsetInRead == read.Length) {
            ++ReadIndex;
            OffsetInRead = 0;
        }
    }

    RemainingBytes -= size;
    return ExtractContiguous(Iter, size, Stored);
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateBlobRange(
    const TBlobChunkLayout& layout,
    const TBlobRange& range,
    ui64 prevEnd)
{
    const ui64 size = layout.GetUncompressedSize();
    if (!range.Length || range.Offset < prevEnd || range.Offset >= size
            || range.Length > size - range.Offset)
    {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid range: offset " << range.Offset << ", length "
            << range.Length << ", the previous range ends at " << prevEnd
            << ", " << size << " uncompressed bytes");
    }
    return {};
}

////////////////////////////////////////////////////////////////////////////////

ui64 EstimateCompressedSize(
    const NBlockCodecs::ICodec& codec,
    TStringBuf data,
    ui64 chunkSize)
{
    Y_ABORT_UNLESS(chunkSize > 0);
    const ui64 uncompressedSize = data.size();

    TString out;
    ui64 compressedSize = 0;
    while (data) {
        const auto chunk = data.SubStr(0, Min<ui64>(chunkSize, data.size()));
        out.ReserveAndResize(codec.MaxCompressedLength(chunk));
        compressedSize += codec.Compress(chunk, out.begin());
        data.Skip(chunk.size());
    }
    return Min(compressedSize, uncompressedSize);
}

}   // namespace NCloud
