#include "blob_compressor.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/protos/part.pb.h>

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/zeroes.h>
#include <cloud/storage/core/libs/tablet/blob_id.h>
#include <cloud/storage/core/libs/tablet/huge_blob.h>

#include <library/cpp/blockcodecs/codecs.h>

#include <util/datetime/cputimer.h>
#include <util/generic/algorithm.h>
#include <util/generic/cast.h>
#include <util/string/builder.h>
#include <util/system/datetime.h>

#include <cstring>
#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NProto;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Coalesces sorted, unique block offsets into uncompressed byte ranges.
TVector<TBlobRange> MakeBlobRanges(
    std::span<const ui16> blockOffsets,
    ui32 blockSize)
{
    TVector<TBlobRange> ranges;
    for (const ui16 blockOffset: blockOffsets) {
        const ui64 offset = static_cast<ui64>(blockOffset) * blockSize;
        if (ranges && ranges.back().Offset + ranges.back().Length == offset) {
            ranges.back().Length += blockSize;
        } else {
            ranges.push_back({offset, blockSize});
        }
    }
    return ranges;
}

////////////////////////////////////////////////////////////////////////////////

struct TCompressedChunkVisitor
{
    const bool HugeBlobRuleEnabled;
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
        : HugeBlobRuleEnabled(config.HugeBlobs.has_value())
        , HugeThreshold(
              HugeBlobRuleEnabled ? config.HugeBlobs->GetMinPartSize(isSsd) : 0)
        , HugeBlobHeaderSize(
              HugeBlobRuleEnabled ? config.HugeBlobs->HeaderSize : 0)
        , GroupType(groupType)
        , CrcMode(crcMode)
        , OriginallyHuge(IsHuge(originalBlobSize))
        , BlobSize(originalBlobSize)
    {}

    bool IsHuge(ui64 blobSize) const
    {
        return HugeBlobRuleEnabled &&
               IsHugeBlob(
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

TResultOrError<TValidatedBlobRead> ValidateAndPlanBlobRead(
    ui32 blockSize,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    std::span<const ui16> blockOffsets,
    ui32 maxGapBlocks)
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
    auto ranges = MakeBlobRanges(blockOffsets, blockSize);
    auto reads = PlanStoredReads(
        layout.GetResult(),
        ranges,
        {.MaxGap = static_cast<ui64>(maxGapBlocks) * blockSize});
    if (HasError(reads)) {
        return reads.GetError();
    }
    return TValidatedBlobRead{
        blockSize,
        layout.ExtractResult(),
        std::move(ranges),
        reads.ExtractResult()};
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

    auto read = ValidateAndPlanBlobRead(
        blockSize,
        compression,
        blobId.BlobSize(),
        blockOffsets,
        0 /* maxGapBlocks */);
    if (HasError(read)) {
        return read.GetError();
    }
    return MakeReadBlobQueries(read.GetResult(), blobId);
}

TReadPlan MakeReadBlobQueries(
    const TValidatedBlobRead& read,
    const NKikimr::TLogoBlobID& blobId)
{
    TReadPlan plan;
    plan.Queries.reserve(read.StoredReads.size());
    plan.QueryBlockRanges.reserve(read.StoredReads.size());
    for (const auto& stored: read.StoredReads) {
        plan.Queries.emplace_back().Set(
            blobId,
            SafeIntegerCast<ui32>(stored.Offset),
            SafeIntegerCast<ui32>(stored.Length));

        const auto& first = read.BlobRanges[stored.FirstRange];
        const auto& last =
            read.BlobRanges[stored.FirstRange + stored.RangeCount - 1];
        plan.QueryBlockRanges.push_back(TBlockRange32::MakeClosedInterval(
            SafeIntegerCast<ui32>(first.Offset / read.BlockSize),
            SafeIntegerCast<ui32>(
                (last.Offset + last.Length) / read.BlockSize - 1)));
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
    auto read = ValidateAndPlanBlobRead(
        blockSize,
        compression,
        blobSize,
        blockOffsets,
        0 /* maxGapBlocks */);
    if (HasError(read)) {
        return read.GetError();
    }
    return DecompressBlob(
        read.GetResult(),
        compressedData,
        outputBuffers,
        blockChecksums);
}

TError DecompressBlob(
    const TValidatedBlobRead& read,
    const TRope& data,
    std::span<const TBlockDataRef> outputBuffers,
    TVector<ui32>* blockChecksums)
{
    size_t blockCount = 0;
    for (const auto& range: read.BlobRanges) {
        blockCount += range.Length / read.BlockSize;
    }
    if (outputBuffers.size() != blockCount) {
        return MakeError(
            E_ARGUMENT,
            "Output buffer count must match block count");
    }
    for (const auto& buffer: outputBuffers) {
        if (!buffer.Data() || buffer.Size() != read.BlockSize) {
            return MakeError(E_ARGUMENT, "Invalid output buffer");
        }
    }

    size_t blockIndex = 0;
    auto putPieceIntoSgList = [&](size_t, ui64, TStringBuf piece)
    {
        for (size_t offset = 0; offset < piece.size(); offset += read.BlockSize)
        {
            const char* block = piece.data() + offset;
            if (blockChecksums) {
                blockChecksums->push_back(
                    ComputeDefaultDigest({block, read.BlockSize}));
            }
            std::memcpy(
                const_cast<char*>(outputBuffers[blockIndex].Data()),
                block,
                read.BlockSize);
            ++blockIndex;
        }
    };

    const auto error = DecodeStoredReads(
        read.Layout,
        read.StoredReads,
        data,
        read.BlobRanges,
        putPieceIntoSgList);
    if (HasError(error)) {
        return MakeError(E_REJECTED, error.GetMessage());
    }
    return {};
}

////////////////////////////////////////////////////////////////////////////////

TBlobCompressor::TBlobCompressor(
    TBlobCompressionConfig compressionConfig,
    TVector<TChannel> channels,
    TThreadSafePartCountersPtr partCounters)
    : CompressionConfig(std::move(compressionConfig))
    , Channels(std::move(channels))
    , PartCounters(std::move(partCounters))
{}

TResultOrError<TBlobCompressorPtr> TBlobCompressor::Create(
    NCloud::NProto::ECompressionCodec codec,
    const TStorageConfig& storageConfig,
    const NProto::TPartitionConfig& partitionConfig,
    ui32 hugeBlobHeaderSize,
    TThreadSafePartCountersPtr partCounters)
{
    if (!partCounters) {
        return MakeError(E_ARGUMENT, "Missing compression counters");
    }

    TBlobCompressionConfig compressionConfig{
        partitionConfig.GetBlockSize(),
        storageConfig.GetMergedBlobsCompressionChunkSize(),
        storageConfig.GetHugeBlobSlotSizes(),
        hugeBlobHeaderSize,
        storageConfig.GetMinHugeBlobPartSizeHDD(),
        storageConfig.GetMinHugeBlobPartSizeSSD(),
        storageConfig.GetMergedBlobsCompressionMinSavingsPercent()};
    compressionConfig.Codec = codec;
    if (auto error = NormalizeBlobCompressionConfig(compressionConfig);
        HasError(error))
    {
        return error;
    }

    const auto mediaKinds = storageConfig.GetPoolKindToMediaKindMapping();
    const auto erasures = storageConfig.GetPoolKindToErasureSpeciesMapping();
    TVector<TChannel> channels(
        Reserve(partitionConfig.ExplicitChannelProfilesSize()));
    for (const auto& profile: partitionConfig.GetExplicitChannelProfiles()) {
        const auto& pool = profile.GetPoolKind();
        const auto* erasure = erasures.FindPtr(pool);
        if (!erasure) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << "Unknown erasure for pool kind '" << pool
                                 << "' on channel " << channels.size());
        }

        const auto* media = mediaKinds.FindPtr(pool);
        if (!media || (*media != NCloud::NProto::STORAGE_MEDIA_SSD &&
                       *media != NCloud::NProto::STORAGE_MEDIA_HDD))
        {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder() << "Unknown media kind for pool kind '" << pool
                                 << "' on channel " << channels.size());
        }
        channels.push_back(
            {.IsSsd = *media == NCloud::NProto::STORAGE_MEDIA_SSD,
             .GroupType = NKikimr::TBlobStorageGroupType(*erasure)});
    }
    return TBlobCompressorPtr(new TBlobCompressor(
        std::move(compressionConfig),
        std::move(channels),
        std::move(partCounters)));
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
        config.Codec,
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
    ui32 channel,
    NKikimr::TErasureType::ECrcMode crcMode,
    bool calculateChecksums) const
{
    if (channel >= Channels.size()) {
        return MakeError(
            E_ARGUMENT,
            "Missing compression settings for channel");
    }
    const auto& settings = Channels[channel];
    auto compressed = CompressBlob(
        blobPayload,
        settings.IsSsd,
        settings.GroupType,
        crcMode,
        calculateChecksums);
    if (HasError(compressed.GetError())) {
        return compressed.GetError();
    }

    const ui64 compressedSize = compressed.GetResult().Content.size();
    if (!ShouldKeepCompressedBlob(
            blobPayload.size() * static_cast<ui64>(CompressionConfig.BlockSize),
            compressedSize,
            settings.IsSsd,
            settings.GroupType,
            crcMode,
            CompressionConfig))
    {
        return MakeError(S_ALREADY);
    }
    return compressed;
}

TResultOrError<TCompressedBlob> TBlobCompressor::CompressBlobForWrite(
    std::span<const TBlockDataRef> blobPayload,
    ui64 tabletId,
    const TPartialBlobId& blobId,
    ui32 expectedBlockCount,
    bool calculateChecksums) const
{
    const ui64 startCycles = GetCycleCount();
    auto compressed = CompressBlobIfNeeded(
        blobPayload,
        blobId.Channel(),
        NKikimr::TErasureType::CrcModeNone,
        calculateChecksums);
    const auto elapsed = CyclesToDurationSafe(GetCycleCount() - startCycles);
    if (HasError(compressed.GetError())) {
        ReportBlobCompressionError(
            FormatError(compressed.GetError()),
            {{"tabletId", tabletId}, {"blobId", ToString(blobId)}});
        return compressed;
    }

    const bool accepted = compressed.GetError().GetCode() != S_ALREADY;
    if (accepted) {
        const auto& result = compressed.GetResult();
        auto error = ValidateCompressionMetadata(
            CompressionConfig.BlockSize,
            result.Info,
            static_cast<ui32>(result.Content.size()),
            expectedBlockCount);
        if (HasError(error)) {
            ReportInvalidBlobCompressionMetadata(
                FormatError(error),
                {{"tabletId", tabletId}, {"blobId", ToString(blobId)}});
            return error;
        }
    }

    PartCounters->Access(
        [&](auto& counters)
        {
            auto& time =
                accepted
                    ? counters->Cumulative.CompressionAcceptedElapsedTimeUs
                    : counters->Cumulative.CompressionRejectedElapsedTimeUs;
            time.Increment(elapsed.MicroSeconds());
        });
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
