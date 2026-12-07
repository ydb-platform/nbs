#include "blob_compressor.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/zeroes.h>
#include <cloud/storage/core/libs/tablet/blob_id.h>
#include <cloud/storage/core/libs/tablet/huge_blob.h>

#include <library/cpp/blockcodecs/codecs.h>

#include <util/generic/algorithm.h>
#include <util/generic/cast.h>
#include <util/string/builder.h>

#include <cstring>
#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NProto;

namespace {

////////////////////////////////////////////////////////////////////////////////

TError ValidateDecompressionBuffers(
    ui32 blockSize,
    const TRope& compressedData,
    std::span<const ui16> blockOffsets,
    std::span<const TBlockDataRef> outputBuffers)
{
    if (outputBuffers.size() != blockOffsets.size()) {
        return MakeError(
            E_ARGUMENT,
            "Output buffer count must match block offset count");
    }
    for (const auto& buffer: outputBuffers) {
        if (!buffer.Data()) {
            return MakeError(E_ARGUMENT, "Output buffer must be non-null");
        }
        if (buffer.Size() != blockSize) {
            return MakeError(
                E_ARGUMENT,
                "Output buffer size must match block size");
        }
    }

    if (compressedData.empty() && !blockOffsets.empty()) {
        return MakeError(E_REJECTED, "Missing compressed buffers");
    }
    return {};
}

struct TCompressedChunkVisitor
{
    const ui32 HugeThreshold;
    const ui32 HugeBlobHeaderSize;
    const NKikimr::TBlobStorageGroupType& GroupType;
    const NKikimr::TErasureType::ECrcMode CrcMode;
    const bool OriginallyHuge;
    ui64 BlobSize;

    TCompressedChunkVisitor(
        ui64 originalBlobSize,
        bool isSsd,
        const NKikimr::TBlobStorageGroupType& groupType,
        NKikimr::TErasureType::ECrcMode crcMode,
        const TBlobCompressionConfig& config)
        : HugeThreshold(config.GetMinHugeBlobPartSize(isSsd))
        , HugeBlobHeaderSize(config.HugeBlobHeaderSize)
        , GroupType(groupType)
        , CrcMode(crcMode)
        , OriginallyHuge(IsHuge(originalBlobSize))
        , BlobSize(originalBlobSize)
    {}

    bool IsHuge(ui64 blobSize) const
    {
        return IsHugeBlob(
            blobSize,
            GroupType,
            CrcMode,
            HugeBlobHeaderSize,
            HugeThreshold);
    }

    ECompressDecision operator()(ui64 compressedSize, ui64 size)
    {
        if (compressedSize >= size) {
            return ECompressDecision::SkipChunk;
        }

        const ui64 sizeAfterAcceptingCompression =
            BlobSize - (size - compressedSize);
        if (OriginallyHuge == IsHuge(sizeAfterAcceptingCompression)) {
            BlobSize = sizeAfterAcceptingCompression;
            return ECompressDecision::CompressChunk;
        }
        return ECompressDecision::StopBlobCompression;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateBlobCompressionMetadataPresence(
    bool verify,
    ui64 readerTabletId,
    const NKikimr::TLogoBlobID& blobId,
    bool metadataKnown)
{
    if (verify && !metadataKnown) {
        auto error = MakeError(
            E_REJECTED,
            TStringBuilder()
                << "Compression metadata not found for blob " << blobId);
        ReportBlobCompressionMetadataAbsent(
            error.GetMessage(),
            {{"tabletId", readerTabletId}, {"blobId", blobId.ToString()}});
        return error;
    }
    return {};
}

TError ValidateCompressionMetadata(
    ui32 blockSize,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    ui32 expectedBlockCount)
{
    const auto layout =
        TBlobChunkLayout::Create(compression, blobSize, blockSize);
    if (HasError(layout.GetError())) {
        return layout.GetError();
    }
    const ui64 blockCount =
        layout.GetResult().GetUncompressedSize() / blockSize;
    if (blockCount != expectedBlockCount) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "Compression metadata covers " << blockCount
                             << " blocks, expected " << expectedBlockCount);
    }
    return {};
}

TResultOrError<TValidatedBlobRead> ValidateReadBlobInput(
    ui32 blockSize,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    std::span<const ui16> blockOffsets)
{
    auto layout = TBlobChunkLayout::Create(compression, blobSize, blockSize);
    if (HasError(layout.GetError())) {
        return layout.GetError();
    }
    if (!blockOffsets.empty() &&
        static_cast<ui64>(blockOffsets.back()) * blockSize >=
            layout.GetResult().GetUncompressedSize())
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "Block offset " << blockOffsets.back()
                             << " is outside the uncompressed blob");
    }
    return TValidatedBlobRead{blockSize, layout.ExtractResult()};
}

TResultOrError<TReadPlan> PlanReadBlob(
    ui32 blockSize,
    const NKikimr::TLogoBlobID& blobId,
    const NProto::TBlobCompressionInfo& compression,
    std::span<const ui16> blockOffsets)
{
    if (blockOffsets.empty()) {
        return TReadPlan{};
    }

    auto read = ValidateReadBlobInput(
        blockSize,
        compression,
        blobId.BlobSize(),
        blockOffsets);
    if (HasError(read.GetError())) {
        return read.GetError();
    }
    return PlanReadBlob(read.GetResult(), blobId, blockOffsets);
}

TReadPlan PlanReadBlob(
    const TValidatedBlobRead& read,
    const NKikimr::TLogoBlobID& blobId,
    std::span<const ui16> blockOffsets)
{
    const auto& layout = read.Layout;

    // A query reads a run of adjacent chunks.
    const size_t maxQueryCount =
        Min<size_t>(blockOffsets.size(), layout.GetChunkCount());

    TReadPlan plan;
    plan.Queries.reserve(maxQueryCount);
    plan.QueryBlockRanges.reserve(maxQueryCount);

    std::optional<ui32> currentChunk;
    for (const auto blockOffset: blockOffsets) {
        const ui64 blockStart = static_cast<ui64>(blockOffset) * read.BlockSize;
        if (blockStart >= layout.GetUncompressedSize()) {
            continue;
        }

        const ui32 chunk = FindChunk(layout, currentChunk, blockStart);

        if (!layout.IsRawChunk(chunk) && chunk == currentChunk) {
            plan.QueryBlockRanges.back().End = blockOffset;
            continue;
        }

        NKikimr::TEvBlobStorage::TEvGet::TQuery queryForThisBlockOffset;

        const auto storedChunkSize =
            SafeIntegerCast<ui32>(layout.GetStoredChunkLength(chunk));
        const ui64 storedChunkOffset = layout.GetStoredChunkOffset(chunk);

        if (layout.IsRawChunk(chunk)) {
            const ui64 chunkOffset = layout.GetChunkOffset(chunk);
            const ui64 blockOffsetInChunk = blockStart - chunkOffset;

            queryForThisBlockOffset.Set(
                blobId,
                SafeIntegerCast<ui32>(storedChunkOffset + blockOffsetInChunk),
                read.BlockSize);
        } else {
            queryForThisBlockOffset.Set(
                blobId,
                SafeIntegerCast<ui32>(storedChunkOffset),
                storedChunkSize);
        }

        const bool adjacent =
            plan.Queries &&
            plan.Queries.back().Shift + plan.Queries.back().Size ==
                queryForThisBlockOffset.Shift;

        if (adjacent) {
            plan.Queries.back().Size += queryForThisBlockOffset.Size;
        } else {
            plan.Queries.emplace_back(queryForThisBlockOffset);
            plan.QueryBlockRanges.push_back(
                TBlockRange32::MakeOneBlock(blockOffset));
        }
        plan.QueryBlockRanges.back().End = blockOffset;
        currentChunk = chunk;
    }

    return plan;
}

TError DecompressBlob(
    ui32 blockSize,
    const TRope& compressedData,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    std::span<const ui16> blockOffsets,
    std::span<const TBlockDataRef> outputBuffers,
    TVector<ui32>* blockChecksums)
{
    auto read =
        ValidateReadBlobInput(blockSize, compression, blobSize, blockOffsets);
    if (HasError(read.GetError())) {
        return read.GetError();
    }
    return DecompressBlob(
        read.GetResult(),
        compressedData,
        blockOffsets,
        outputBuffers,
        blockChecksums);
}

TError DecompressBlob(
    const TValidatedBlobRead& read,
    const TRope& compressedData,
    std::span<const ui16> blockOffsets,
    std::span<const TBlockDataRef> outputBuffers,
    TVector<ui32>* blockChecksums)
{
    if (auto error = ValidateDecompressionBuffers(
            read.BlockSize,
            compressedData,
            blockOffsets,
            outputBuffers);
        HasError(error))
    {
        return error;
    }

    const auto& layout = read.Layout;
    TStoredChunkReader reader(layout, compressedData);

    std::optional<ui32> currentChunk;
    TStringBuf chunkData;
    for (size_t i = 0; i < blockOffsets.size(); ++i) {
        const ui64 blockStart =
            static_cast<ui64>(blockOffsets[i]) * read.BlockSize;
        if (blockStart >= layout.GetUncompressedSize()) {
            return MakeError(
                E_REJECTED,
                TStringBuilder() << "Block offset " << blockOffsets[i]
                                 << " is outside the uncompressed blob");
        }

        const ui32 chunk = FindChunk(layout, currentChunk, blockStart);

        const bool needToReadData =
            layout.IsRawChunk(chunk) || chunk != currentChunk;
        if (needToReadData) {
            TResultOrError<TStringBuf> readResult =
                layout.IsRawChunk(chunk) ? reader.ReadRawBytes(read.BlockSize)
                                         : reader.ReadChunk(chunk);
            if (HasError(readResult.GetError())) {
                return MakeError(E_REJECTED, readResult.GetError().GetMessage());
            }
            chunkData = readResult.GetResult();
            currentChunk = chunk;
        }

        const ui64 offsetInChunk = blockStart - layout.GetChunkOffset(chunk);
        const char* block = layout.IsRawChunk(chunk)
                                ? chunkData.data()
                                : chunkData.data() + offsetInChunk;

        if (blockChecksums) {
            blockChecksums->push_back(
                ComputeDefaultDigest({block, read.BlockSize}));
        }

        std::memcpy(
            const_cast<char*>(outputBuffers[i].Data()),
            block,
            read.BlockSize);
    }

    if (reader.GetRemainingBytes() != 0) {
        return MakeError(E_REJECTED, "Unexpected compressed data after chunks");
    }
    return {};
}

////////////////////////////////////////////////////////////////////////////////

TBlobCompressor::TBlobCompressor(
    NCloud::NProto::ECompressionCodec codec,
    TCompressionConfig compressionConfig)
    : Codec(codec)
    , CompressionConfig(std::move(compressionConfig))
{}

TResultOrError<TBlobCompressorPtr> TBlobCompressor::Create(
    NCloud::NProto::ECompressionCodec codec,
    TCompressionConfig compressionConfig)
{
    const auto blobCodec = GetCompressionCodec(codec);
    if (HasError(blobCodec.GetError())) {
        return blobCodec.GetError();
    }
    if (!compressionConfig.BlockSize) {
        return MakeError(E_ARGUMENT, "Block size must be nonzero");
    }
    if (compressionConfig.ChunkSize <= Max<ui32>()) {
        const ui64 blockSize = compressionConfig.BlockSize;
        compressionConfig.ChunkSize =
            (Max(compressionConfig.ChunkSize, blockSize) + blockSize - 1) /
            blockSize * blockSize;
    }
    if (compressionConfig.ChunkSize > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "Compression chunk size exceeds ui32");
    }
    SortUnique(compressionConfig.HugeBlobSlotSizes);
    return TBlobCompressorPtr(
        new TBlobCompressor(codec, std::move(compressionConfig)));
}

TResultOrError<TCompressedBlob> TBlobCompressor::CompressBlob(
    std::span<const TBlockDataRef> blobPayload,
    bool isSsd,
    const NKikimr::TBlobStorageGroupType& groupType,
    NKikimr::TErasureType::ECrcMode crcMode,
    bool calculateChecksums) const
{
    const auto& config = CompressionConfig;
    if (blobPayload.empty()) {
        return MakeError(E_ARGUMENT, "Blob payload must be nonempty");
    }
    for (const auto& buffer: blobPayload) {
        if (buffer.Size() != config.BlockSize) {
            auto message = Sprintf(
                "Input buffer size must match block size, buffer size: %lu, "
                "block size: %u",
                buffer.Size(),
                config.BlockSize);
            return MakeError(E_ARGUMENT, std::move(message));
        }
    }
    const ui64 originalSize =
        blobPayload.size() * static_cast<ui64>(config.BlockSize);
    if (originalSize > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "Uncompressed blob size exceeds ui32");
    }
    auto data = TString::Uninitialized(originalSize);
    SgListCopy(blobPayload, TBlockDataRef(data.data(), data.size()));

    TVector<ui32> checksums;
    if (calculateChecksums) {
        checksums.reserve(blobPayload.size());
        for (size_t offset = 0; offset < data.size();
             offset += config.BlockSize)
        {
            checksums.push_back(
                ComputeDefaultDigest({data.data() + offset, config.BlockSize}));
        }
    }

    const auto chunkSize = static_cast<ui32>(config.ChunkSize);
    auto compressed = CompressChunks(
        Codec,
        config.BlockSize,
        chunkSize,
        TCompressedChunkVisitor(
            originalSize,
            isSsd,
            groupType,
            crcMode,
            config),
        data,
        SplitIntoChunks({static_cast<ui32>(originalSize)}, chunkSize));
    if (HasError(compressed.GetError())) {
        return compressed.GetError();
    }
    auto result = compressed.ExtractResult();
    return TCompressedBlob{
        std::move(result.Content),
        std::move(result.Info),
        std::move(checksums)};
}

TResultOrError<TCompressedBlob> TBlobCompressor::CompressBlobIfNeeded(
    std::span<const TBlockDataRef> blobPayload,
    bool isSsd,
    const NKikimr::TBlobStorageGroupType& groupType,
    NKikimr::TErasureType::ECrcMode crcMode,
    bool calculateChecksums) const
{
    auto compressed = CompressBlob(
        blobPayload,
        isSsd,
        groupType,
        crcMode,
        calculateChecksums);
    if (HasError(compressed.GetError())) {
        return compressed.GetError();
    }

    const ui64 compressedSize = compressed.GetResult().Content.size();
    if (!ShouldKeepCompressedBlob(
            blobPayload.size() * static_cast<ui64>(CompressionConfig.BlockSize),
            compressedSize,
            isSsd,
            groupType,
            crcMode,
            CompressionConfig))
    {
        return MakeError(S_ALREADY);
    }
    return compressed;
}

////////////////////////////////////////////////////////////////////////////////

TBlobCompressionMetrics::TBlobCompressionMetrics(
    const NBlockCodecs::ICodec* blobCodec,
    TConfig metricsConfig)
    : BlobCodec(blobCodec)
    , MetricsConfig(std::move(metricsConfig))
{}

TResultOrError<TBlobCompressionMetricsPtr> TBlobCompressionMetrics::Create(
    NCloud::NProto::ECompressionCodec codec,
    TConfig metricsConfig)
{
    const auto blobCodec = GetCompressionCodec(codec);
    if (HasError(blobCodec.GetError())) {
        return blobCodec.GetError();
    }
    if (!metricsConfig.BlockSize) {
        return MakeError(E_ARGUMENT, "Block size must be nonzero");
    }
    if (metricsConfig.CompressionRate && !metricsConfig.PartCounters) {
        return MakeError(
            E_ARGUMENT,
            "Compression metrics require partition counters");
    }
    SortUnique(metricsConfig.ChunkSizes);
    return TBlobCompressionMetricsPtr(new TBlobCompressionMetrics(
        blobCodec.GetResult(),
        std::move(metricsConfig)));
}

void TBlobCompressionMetrics::CalculateCompressionMetrics(
    const TPartialBlobId& blobId,
    TStringBuf blobContent) const
{
    if (!MetricsConfig.CompressionRate ||
        blobId.GetHash() % MetricsConfig.CompressionRate != 0)
    {
        return;
    }

    const ui32 blockSize = MetricsConfig.BlockSize;
    Y_ABORT_UNLESS(blockSize && blobContent.size() % blockSize == 0);
    ui64 zeroBlocks = 0;
    for (size_t offset = 0; offset < blobContent.size(); offset += blockSize) {
        zeroBlocks +=
            NCloud::IsAllZeroes(blobContent.data() + offset, blockSize);
    }

    const auto size =
        EstimateCompressedSize(*BlobCodec, blobContent, blobContent.size());
    MetricsConfig.PartCounters->Access(
        [&](auto& counters)
        {
            counters->Cumulative.UncompressedBytesWritten.Increment(
                blobContent.size());
            counters->Cumulative.CompressedBytesWritten.Increment(size);
            counters->Cumulative.ZeroBytesWritten.Increment(
                zeroBlocks * blockSize);
        });
    for (const ui64 chunkSize: MetricsConfig.ChunkSizes) {
        const auto size = EstimateCompressedSize(
            *BlobCodec,
            blobContent,
            chunkSize ? chunkSize : blobContent.size());
        MetricsConfig.PartCounters->Access(
            [&](auto& counters)
            {
                auto* compression =
                    counters->BlobCompression.FindPtr(chunkSize);
                if (!compression) {
                    ReportCompressionChunkNotFound(
                        TStringBuilder() << "Compression counters not "
                                            "found for chunk size "
                                         << FormatByteSize(chunkSize));
                    return;
                }
                compression->UncompressedBytesWritten.Increment(
                    blobContent.size());
                compression->CompressedBytesWritten.Increment(size);
            });
    }
}

}   // namespace NCloud::NBlockStore::NStorage
