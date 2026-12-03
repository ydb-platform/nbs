#include "blob_compressor.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/zeroes.h>
#include <cloud/storage/core/libs/tablet/blob_id.h>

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
        return static_cast<ui64>(GroupType.MaxPartSize(
                   CrcMode,
                   static_cast<ui32>(blobSize))) +
                   HugeBlobHeaderSize >=
               HugeThreshold;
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

template <typename TPolicy>
TResultOrError<TCompressedBlob> CompressBlobImpl(
    ui32 blockSize,
    ui32 chunkSize,
    NCloud::NProto::ECompressionCodec compressionType,
    std::span<const TBlockDataRef> blobPayload,
    TPolicy&& policy)
{
    if (!blockSize) {
        return MakeError(E_ARGUMENT, "Block size must be nonzero");
    }
    if (blobPayload.empty()) {
        return MakeError(E_ARGUMENT, "Blob payload must be nonempty");
    }
    for (const auto& buffer: blobPayload) {
        if (buffer.Size() != blockSize) {
            return MakeError(
                E_ARGUMENT,
                "Input buffer size must match block size");
        }
    }
    const ui64 size = static_cast<ui64>(blobPayload.size()) * blockSize;
    if (size > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "Blob size exceeds ui32");
    }

    auto data = TString::Uninitialized(size);
    SgListCopy(blobPayload, TBlockDataRef(data.data(), data.size()));

    return CompressChunks(
        compressionType,
        blockSize,
        chunkSize,
        std::forward<TPolicy>(policy),
        data,
        SplitIntoChunks({static_cast<ui32>(size)}, chunkSize));
}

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

TResultOrError<TCompressedBlob> CompressBlob(
    ui32 blockSize,
    ui32 chunkSize,
    NCloud::NProto::ECompressionCodec compressionType,
    std::span<const TBlockDataRef> blobPayload)
{
    return CompressBlobImpl(
        blockSize,
        chunkSize,
        compressionType,
        blobPayload,
        ui32{0});   // minSavedPercent
}

////////////////////////////////////////////////////////////////////////////////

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
        if (chunk != currentChunk) {
            const auto size =
                SafeIntegerCast<ui32>(layout.GetStoredChunkLength(chunk));
            const bool adjacent = currentChunk && chunk == *currentChunk + 1;
            if (adjacent) {
                plan.Queries.back().Size += size;
            } else {
                plan.Queries.emplace_back().Set(
                    blobId,
                    SafeIntegerCast<ui32>(layout.GetStoredChunkOffset(chunk)),
                    size);
                plan.QueryBlockRanges.push_back(
                    TBlockRange32::MakeOneBlock(blockOffset));
            }
            currentChunk = chunk;
        }
        plan.QueryBlockRanges.back().End = blockOffset;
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
        if (chunk != currentChunk) {
            auto data = reader.ReadChunk(chunk);
            if (HasError(data.GetError())) {
                return MakeError(E_REJECTED, data.GetError().GetMessage());
            }
            chunkData = data.GetResult();
            currentChunk = chunk;
        }

        const char* block =
            chunkData.data() + (blockStart - layout.GetChunkOffset(chunk));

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

TResultOrError<TCompressedBlob> TBlobCompressor::CompressBlobIfNeeded(
    std::span<const TBlockDataRef> blobPayload,
    bool isSsd,
    const NKikimr::TBlobStorageGroupType& groupType,
    NKikimr::TErasureType::ECrcMode crcMode) const
{
    const auto& config = CompressionConfig;
    const ui64 originalSize =
        blobPayload.size() * static_cast<ui64>(config.BlockSize);
    if (originalSize > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "Uncompressed blob size exceeds ui32");
    }
    auto compressed = CompressBlobImpl(
        config.BlockSize,
        static_cast<ui32>(config.ChunkSize),
        Codec,
        blobPayload,
        TCompressedChunkVisitor(
            originalSize,
            isSsd,
            groupType,
            crcMode,
            config));
    if (HasError(compressed.GetError())) {
        return compressed.GetError();
    }

    const ui64 compressedSize = compressed.GetResult().Content.size();
    if (!ShouldKeepCompressedBlob(
            originalSize,
            compressedSize,
            isSsd,
            groupType,
            crcMode,
            config))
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
