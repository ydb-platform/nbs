#include "part_ut.h"

#include "part_events_private.h"
#include "part_ut_overlay.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/storage/api/stats_service.h>
#include <cloud/blockstore/libs/storage/core/compaction_options.h>
#include <cloud/blockstore/libs/storage/partition_common/blob_compressor.h>
#include <cloud/blockstore/libs/storage/partition_common/events_private.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>

#include <cloud/storage/core/libs/common/sglist_test.h>
#include <cloud/storage/core/libs/compression/blob_compression.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/tablet/blob_id.h>

#include <contrib/ydb/core/control/immediate_control_board_impl.h>

#include <library/cpp/blockcodecs/codecs.h>
#include <library/cpp/blockcodecs/core/register.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/random/fast.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

TPartitionDiskCountersPtr TakePartCounters(TPartitionClient& partition)
{
    partition.SendToPipe(
        std::make_unique<
            TEvPartitionCommonPrivate::TEvGetPartCountersRequest>());
    auto response = partition.RecvResponse<
        TEvPartitionCommonPrivate::TEvGetPartCountersResponse>();
    UNIT_ASSERT_C(!HasError(response->GetError()), response->GetErrorReason());
    return std::move(response->DiskCounters);
}

void DoTestCompression(
    ui32 writeBlobThreshold,
    ui32 uncompressedExpected,
    ui32 compressedExpected,
    ui64 chunkSize = 0)
{
    auto config = DefaultConfig();
    config.SetBlobCompressionRate(1);
    config.SetWriteBlobThreshold(writeBlobThreshold);
    config.SetFreshChannelWriteRequestsEnabled(true);
    NProto::TDiagnosticsConfig diagnosticsConfig;
    if (chunkSize) {
        diagnosticsConfig.AddBlobCompressionChunkSizes(chunkSize);
    }

    auto runtime = PrepareTestActorRuntime(
        config,
        1024,
        {},
        TTestPartitionInfo(),
        {},
        EStorageAccessMode::Default,
        std::move(diagnosticsConfig));

    TPartitionClient partition(*runtime);
    partition.WaitReady();

    ui32 uncompressed = 0;
    ui32 compressed = 0;

    auto obs = [&](TAutoPtr<IEventHandle>& event)
    {
        if (event->GetTypeRewrite() == TEvStatsService::EvVolumePartCounters) {
            auto* msg = event->Get<TEvStatsService::TEvVolumePartCounters>();

            if (chunkSize) {
                const auto& cc =
                    msg->DiskCounters->BlobCompression.at(chunkSize);
                uncompressed = cc.UncompressedBytesWritten.Value;
                compressed = cc.CompressedBytesWritten.Value;
            } else {
                const auto& cc = msg->DiskCounters->Cumulative;
                uncompressed = cc.UncompressedBytesWritten.Value;
                compressed = cc.CompressedBytesWritten.Value;
            }
        }

        return TTestActorRuntime::DefaultObserverFunc(event);
    };

    runtime->SetObserverFunc(obs);

    partition.WriteBlocks(1, 1);

    partition.SendToPipe(
        std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
    {
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvStatsService::EvVolumePartCounters);
        runtime->DispatchEvents(options);
    }

    UNIT_ASSERT_VALUES_EQUAL(uncompressedExpected, uncompressed);
    UNIT_ASSERT_VALUES_EQUAL(compressedExpected, compressed);
}

enum class ECompressionBlobSource
{
    MergedWrite,
    MixedWrite,
    MixedFlush,
    MergedCompaction,
    MixedCompaction,
};

void DoTestChunkCompression(
    bool local,
    ui32 compressionRate,
    ECompressionBlobSource source = ECompressionBlobSource::MergedWrite)
{
    const bool mixedWrite = source == ECompressionBlobSource::MixedWrite ||
                            source == ECompressionBlobSource::MixedFlush;
    auto config = DefaultConfig();
    config.SetBlobCompressionRate(compressionRate);
    config.SetBlobCompressionCodec("lz4");
    config.SetWriteBlobThreshold(mixedWrite ? Max<ui32>() : 1);
    if (source == ECompressionBlobSource::MixedWrite) {
        config.SetWriteRequestBatchingEnabled(true);
        config.SetWriteMixedBlobThresholdHDD(DefaultBlockSize);
    }
    config.SetCompactionMergedBlobThresholdHDD(
        source == ECompressionBlobSource::MixedCompaction ? Max<ui32>() : 0);
    config.SetBlobPatchingEnabled(false);
    NProto::TDiagnosticsConfig diagnosticsConfig;
    const TVector<ui64> chunkSizes{
        0,
        DefaultBlockSize,
        2 * DefaultBlockSize,
        10 * DefaultBlockSize,
        (1ull << 32) + 1};
    for (const ui64 size: chunkSizes) {
        diagnosticsConfig.AddBlobCompressionChunkSizes(size);
    }
    // Repeating a size should not count the same experiment twice.
    diagnosticsConfig.AddBlobCompressionChunkSizes(2 * DefaultBlockSize);

    auto runtime = PrepareTestActorRuntime(
        config,
        1024,
        {},
        TTestPartitionInfo(),
        {},
        EStorageAccessMode::Default,
        std::move(diagnosticsConfig));
    TPartitionClient partition(*runtime);
    partition.WaitReady();

    THashMap<ui64, TBlobCompressionCounters> compressionCounters;
    ui64 uncompressedBytes = 0;
    ui64 compressedBytes = 0;
    ui32 estimatedWrites = 0;
    ui32 skippedWrites = 0;
    runtime->SetObserverFunc(
        [&](auto& event)
        {
            if (event->GetTypeRewrite() ==
                TEvPartitionCommonPrivate::EvWriteBlobRequest)
            {
                const auto* msg = event->template Get<
                    TEvPartitionCommonPrivate::TEvWriteBlobRequest>();
                skippedWrites += !msg->CompressedSizeEstimationCandidate;
                estimatedWrites += msg->CompressedSizeEstimationCandidate;
            }
            if (event->GetTypeRewrite() ==
                TEvStatsService::EvVolumePartCounters) {
                const auto* msg = event->template Get<
                    TEvStatsService::TEvVolumePartCounters>();
                compressionCounters = msg->DiskCounters->BlobCompression;
                uncompressedBytes = msg->DiskCounters->Cumulative
                                        .UncompressedBytesWritten.Value;
                compressedBytes =
                    msg->DiskCounters->Cumulative.CompressedBytesWritten.Value;
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        });

    const TString block(DefaultBlockSize, 1);
    if (local) {
        auto request = partition.CreateWriteBlocksLocalRequest(
            TBlockRange32::WithLength(1, 5),
            block);
        request->Record.SetBlockSize(DefaultBlockSize);
        partition.SendToPipe(std::move(request));
        const auto response = partition.RecvWriteBlocksLocalResponse();
        UNIT_ASSERT_C(
            SUCCEEDED(response->GetStatus()),
            response->GetErrorReason());
    } else {
        partition.WriteBlocks(TBlockRange32::WithLength(1, 5), 1);
    }

    UNIT_ASSERT_VALUES_EQUAL(mixedWrite ? 0 : 1, estimatedWrites);
    if (source == ECompressionBlobSource::MixedWrite) {
        UNIT_ASSERT(skippedWrites > 0);
    }
    if (source == ECompressionBlobSource::MixedFlush) {
        partition.Flush();
        UNIT_ASSERT(skippedWrites > 0);
        UNIT_ASSERT_VALUES_EQUAL(0, estimatedWrites);
    } else if (
        source == ECompressionBlobSource::MergedCompaction ||
        source == ECompressionBlobSource::MixedCompaction)
    {
        partition.Compaction(
            0,
            TCompactionOptions().set(ToBit(ECompactionOption::Full)));
        if (source == ECompressionBlobSource::MergedCompaction) {
            UNIT_ASSERT_VALUES_EQUAL(2, estimatedWrites);
            UNIT_ASSERT_VALUES_EQUAL(0, skippedWrites);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(1, estimatedWrites);
            UNIT_ASSERT(skippedWrites > 0);
        }
    }

    // Compression is only an estimate; the original data must be stored.
    UNIT_ASSERT_VALUES_EQUAL(block, GetBlockContent(partition.ReadBlocks(1)));

    partition.SendToPipe(
        std::make_unique<TEvPartitionPrivate::TEvUpdateCounters>());
    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvStatsService::EvVolumePartCounters);
    runtime->DispatchEvents(options);

    if (!compressionRate || mixedWrite) {
        UNIT_ASSERT_VALUES_EQUAL(0, uncompressedBytes);
        UNIT_ASSERT_VALUES_EQUAL(0, compressedBytes);
        UNIT_ASSERT_VALUES_EQUAL(chunkSizes.size(), compressionCounters.size());
        for (const auto& [size, counters]: compressionCounters) {
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                counters.UncompressedBytesWritten.Value);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.CompressedBytesWritten.Value);
        }
        return;
    }

    const auto* codec = NBlockCodecs::Codec(config.GetBlobCompressionCodec());
    const auto oneBlockSize = codec->Encode(block).size();
    const auto twoBlocksSize =
        codec->Encode(TString(2 * DefaultBlockSize, 1)).size();
    const auto wholeBlobSize =
        codec->Encode(TString(5 * DefaultBlockSize, 1)).size();
    UNIT_ASSERT_VALUES_EQUAL(
        estimatedWrites * 5 * DefaultBlockSize,
        uncompressedBytes);
    UNIT_ASSERT_VALUES_EQUAL(estimatedWrites * wholeBlobSize, compressedBytes);
    UNIT_ASSERT_VALUES_EQUAL(chunkSizes.size(), compressionCounters.size());
    for (const ui64 size: chunkSizes) {
        const auto& counters = compressionCounters.at(size);
        UNIT_ASSERT_VALUES_EQUAL(
            estimatedWrites * 5 * DefaultBlockSize,
            counters.UncompressedBytesWritten.Value);
        ui64 expected = wholeBlobSize;
        if (size == DefaultBlockSize) {
            expected = 5 * oneBlockSize;
        } else if (size == 2 * DefaultBlockSize) {
            expected = 2 * twoBlocksSize + oneBlockSize;
        }
        UNIT_ASSERT_VALUES_EQUAL(
            estimatedWrites * expected,
            counters.CompressedBytesWritten.Value);
    }
}

void TestScanWithMissingCompressionMetadata(bool duplicateBlob)
{
    const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();

    auto config = DefaultConfig();
    config.SetWriteBlobThreshold(1);
    config.SetVerifyBlobCompressionMetadata(true);
    auto runtime = PrepareTestActorRuntime(config);
    TPartitionClient partition(*runtime);
    partition.WaitReady();
    partition.WriteBlocks(TBlockRange32::WithLength(0, 4), 'a');
    auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    InitCriticalEventsCounter(counters);
    auto missingMetadata = counters->GetCounter(
        GetCriticalEventForBlobCompressionMetadataAbsent(),
        true);
    ui32 reads = 0;
    ui32 completionStatus = S_OK;
    runtime->SetObserverFunc(
        [&](TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() ==
                TEvPartitionPrivate::EvScanDiskBatchResponse)
            {
                auto* batch =
                    event->Get<TEvPartitionPrivate::TEvScanDiskBatchResponse>();
                if (duplicateBlob) {
                    UNIT_ASSERT_VALUES_EQUAL(1, batch->BlobsInBatch.size());
                    const auto blob = batch->BlobsInBatch.front();
                    batch->BlobsInBatch.push_back(blob);
                } else {
                    batch->BlobId2CompressionMetadata.clear();
                }
            }
            if (event->GetTypeRewrite() ==
                TEvPartitionCommonPrivate::EvReadBlobRequest)
            {
                ++reads;
            }
            if (event->GetTypeRewrite() ==
                TEvPartitionPrivate::EvScanDiskCompleted) {
                completionStatus =
                    event->Get<TEvPartitionPrivate::TEvScanDiskCompleted>()
                        ->GetStatus();
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        });
    partition.ScanDisk(10);
    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvPartitionPrivate::EvScanDiskCompleted);
    runtime->DispatchEvents(options, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, completionStatus);
    UNIT_ASSERT_VALUES_EQUAL(1, missingMetadata->Val());
    UNIT_ASSERT_VALUES_EQUAL(duplicateBlob ? 1 : 0, reads);
}

enum class ECompressionFailure
{
    InvalidSettings,
    CodecError,
    InvalidMetadata,
};

class TFaultyCompressionCodec final: public NBlockCodecs::ICodec
{
private:
    const bool ThrowOnCompress;

public:
    explicit TFaultyCompressionCodec(bool throwOnCompress)
        : ThrowOnCompress(throwOnCompress)
    {}

    size_t DecompressedLength(const NBlockCodecs::TData&) const override
    {
        return 0;
    }

    size_t MaxCompressedLength(const NBlockCodecs::TData&) const override
    {
        return 0;
    }

    size_t Compress(const NBlockCodecs::TData&, void*) const override
    {
        if (ThrowOnCompress) {
            ythrow NBlockCodecs::TCodecError() << "Injected compression error";
        }
        return 0;
    }

    size_t Decompress(const NBlockCodecs::TData&, void*) const override
    {
        return 0;
    }

    TStringBuf Name() const noexcept override
    {
        return "lz4-fast14-safe";
    }
};

struct TPartitionWithRuntime
{
    std::unique_ptr<TTestActorRuntime> Runtime;
    TPartitionClient Partition;

    explicit TPartitionWithRuntime(
        const NProto::TStorageServiceConfig& config,
        TMaybe<ui32> maxBlocksInBlob = {},
        NCloud::NProto::EStorageMediaKind mediaKind =
            NCloud::NProto::STORAGE_MEDIA_DEFAULT)
        : Runtime(PrepareTestActorRuntime(
              config,
              1024,
              {},
              {.MediaKind = mediaKind, .MaxBlocksInBlob = maxBlocksInBlob}))
        , Partition(*Runtime)
    {
        Partition.WaitReady();
    }
};

struct TUserMergedWriteOptions
{
    bool Local = false;
    bool Deferred = false;
    bool RebootBeforeIndex = false;
    bool CompressionEnabled = true;
    ui64 MinSavingsPercent = 0;
    bool ChecksumsEnabled = true;
    TString CodecName = "lz4";
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TPartitionCompressionTest)
{
    Y_UNIT_TEST(ShouldPassMergedBlobCompressionMetadataToReaders)
    {
        for (bool splitCompactionTx: {false, true}) {
            auto config = DefaultConfig();
            config.SetWriteBlobThreshold(1);
            config.SetVerifyBlobCompressionMetadata(true);
            config.SetBlobPatchingEnabled(true);
            config.SetCompactionMergedBlobThresholdHDD(1);
            config.SetSplitCompactionTxEnabled(splitCompactionTx);
            auto runtime = PrepareTestActorRuntime(config, 2 * MaxBlocksCount);
            TPartitionClient partition(*runtime);
            partition.WaitReady();

            NProto::TBlobCompressionInfo compressionMetadata;
            compressionMetadata.SetCodec(
                NCloud::NProto::COMPRESSION_CODEC_ZSTD_3);
            // The writer stores plain data: two raw chunks of two blocks.
            compressionMetadata.AddCompressedChunkSizes(0);
            compressionMetadata.AddCompressedChunkSizes(0);
            auto* chunks = compressionMetadata.MutableRegularChunks();
            chunks->SetMaxUncompressedChunkSize(2 * DefaultBlockSize);
            chunks->SetLastUncompressedChunkSize(2 * DefaultBlockSize);
            ui32 readsWithCompressionMetadata = 0;
            bool patchSeen = false;
            runtime->SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvAddBlobsRequest)
                    {
                        auto* msg = event->Get<
                            TEvPartitionPrivate::TEvAddBlobsRequest>();
                        if (msg->Mode == ADD_WRITE_RESULT) {
                            TVector<TAddMergedBlob> blobs;
                            for (const auto& blob: msg->MergedBlobs) {
                                blobs.emplace_back(
                                    blob.BlobId,
                                    blob.BlockRange,
                                    blob.SkipMask,
                                    blob.Checksums,
                                    compressionMetadata);
                            }
                            msg->MergedBlobs = std::move(blobs);
                        }
                    }
                    if (event->GetTypeRewrite() ==
                        TEvPartitionCommonPrivate::EvReadBlobRequest)
                    {
                        auto* msg = event->Get<
                            TEvPartitionCommonPrivate::TEvReadBlobRequest>();
                        if (const auto* compression =
                                std::get_if<NProto::TBlobCompressionInfo>(
                                    &msg->CompressionMetadata))
                        {
                            UNIT_ASSERT_VALUES_EQUAL(
                                compression->SerializeAsString(),
                                compressionMetadata.SerializeAsString());
                            ++readsWithCompressionMetadata;
                            // This test checks metadata transport. The writer
                            // stores plain data; decompression has its own
                            // tests.
                            msg->CompressionMetadata =
                                TNotCompressedBlobMarker{};
                        }
                    }
                    patchSeen |= event->GetTypeRewrite() ==
                                 TEvPartitionCommonPrivate::EvPatchBlobRequest;
                    return TTestActorRuntime::DefaultObserverFunc(event);
                });

            const auto range = TBlockRange32::WithLength(0, 4);
            partition.WriteBlocks(range, 'a');
            partition.RebootTablet();
            partition.WaitReady();
            auto response = partition.ReadBlocks(range);
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlocksContent('a', range.Size()),
                GetBlocksContent(response));
            UNIT_ASSERT_VALUES_EQUAL(1, readsWithCompressionMetadata);

            const auto described = partition.DescribeBlocks(range);
            UNIT_ASSERT_VALUES_EQUAL(1, described->Record.BlobPiecesSize());
            const auto& blobPiece = described->Record.GetBlobPieces(0);
            UNIT_ASSERT(blobPiece.HasCompressedMetadata());
            UNIT_ASSERT_VALUES_EQUAL(
                compressionMetadata.SerializeAsString(),
                blobPiece.GetCompressedMetadata().SerializeAsString());

            readsWithCompressionMetadata = 0;
            partition.ScanDisk(10);
            TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvPartitionPrivate::EvScanDiskCompleted);
            runtime->DispatchEvents(options, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(1, readsWithCompressionMetadata);

            readsWithCompressionMetadata = 0;
            partition.Compaction(
                0,
                TCompactionOptions().set(ToBit(ECompactionOption::Full)));
            UNIT_ASSERT_VALUES_EQUAL(1, readsWithCompressionMetadata);
            UNIT_ASSERT(!patchSeen);
            response = partition.ReadBlocks(range);
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlocksContent('a', range.Size()),
                GetBlocksContent(response));
            UNIT_ASSERT_VALUES_EQUAL(1, readsWithCompressionMetadata);

            // Both compaction ranges need the metadata of this single blob.
            const auto crossingRange =
                TBlockRange32::WithLength(MaxBlocksCount - 2, 4);
            partition.WriteBlocks(crossingRange, 'b');
            readsWithCompressionMetadata = 0;
            partition.Compaction(
                TVector<ui32>{crossingRange.Start, crossingRange.End},
                TCompactionOptions().set(ToBit(ECompactionOption::Full)));
            UNIT_ASSERT_VALUES_EQUAL(2, readsWithCompressionMetadata);
        }
    }

    Y_UNIT_TEST(ShouldRejectScanWithoutCompressionMetadata)
    {
        TestScanWithMissingCompressionMetadata(false);
    }

    Y_UNIT_TEST(ShouldRejectSecondExtractionOfScanCompressionMetadata)
    {
        TestScanWithMissingCompressionMetadata(true);
    }

    Y_UNIT_TEST(ShouldRejectMissingMetadataBeforeDispatchingLocalReads)
    {
        const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();

        auto config = DefaultConfig();
        config.SetVerifyBlobCompressionMetadata(true);
        auto [runtime, partition] = NOverlayTest::SetupOverlayPartition(
            TestTabletId,
            TestTabletId2,
            {NOverlayTest::TBlob(1, 0), NOverlayTest::TBlob(2, 0)},
            {},
            DefaultBlockSize,
            2,
            config);

        ui32 reads = 0;
        runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                using TDescribeCompleted =
                    TEvPartitionCommonPrivate::TEvDescribeBlocksCompleted;
                if (event->GetTypeRewrite() == TDescribeCompleted::EventType) {
                    auto& metadata = event->Get<TDescribeCompleted>()
                                         ->BlobId2CompressionMetadata;
                    if (metadata) {
                        UNIT_ASSERT_VALUES_EQUAL(2, metadata.size());
                        const auto lastBlob = MaxElementBy(
                            metadata,
                            [](const auto& entry) { return entry.first; });
                        metadata.erase(lastBlob);
                    }
                }
                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvReadBlobRequest)
                {
                    ++reads;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        const auto range = TBlockRange32::WithLength(0, 2);
        TVector<TString> blocks;
        auto sglist = ResizeBlocks(blocks, range.Size(), GetBlockContent(1));
        partition->SendReadBlocksLocalRequest(range, std::move(sglist));
        const auto response = partition->RecvReadBlocksLocalResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(0, reads);
    }

    Y_UNIT_TEST(ShouldCompressBlobs)
    {
        DoTestCompression(1, DefaultBlockSize, 34);
    }

    Y_UNIT_TEST(ShouldSkipCompressionForFreshBlocks)
    {
        DoTestCompression(Max<ui32>(), 0, 0);
    }

    Y_UNIT_TEST(ShouldSkipChunkCompressionForFreshBlobs)
    {
        DoTestCompression(Max<ui32>(), 0, 0, 1);
    }

    Y_UNIT_TEST(ShouldEstimateCompressionForEachChunkSize)
    {
        DoTestChunkCompression(false, 1);
    }

    Y_UNIT_TEST(ShouldEstimateChunkCompressionForLocalWrites)
    {
        DoTestChunkCompression(true, 1);
    }

    Y_UNIT_TEST(ShouldDisableChunkCompressionWhenRateIsZero)
    {
        DoTestChunkCompression(false, 0);
    }

    Y_UNIT_TEST(ShouldEstimateChunkCompressionForMergedCompactionBlobs)
    {
        DoTestChunkCompression(
            false,
            1,
            ECompressionBlobSource::MergedCompaction);
    }

    Y_UNIT_TEST(ShouldSkipChunkCompressionForMixedFlushBlobs)
    {
        DoTestChunkCompression(false, 1, ECompressionBlobSource::MixedFlush);
    }

    Y_UNIT_TEST(ShouldSkipChunkCompressionForMixedUserBlobs)
    {
        DoTestChunkCompression(false, 1, ECompressionBlobSource::MixedWrite);
    }

    Y_UNIT_TEST(ShouldSkipChunkCompressionForMixedCompactionBlobs)
    {
        DoTestChunkCompression(
            false,
            1,
            ECompressionBlobSource::MixedCompaction);
    }

    void DoShouldCompressUserMergedWrites(
        const TUserMergedWriteOptions& options)
    {
        constexpr ui32 maxBlocksInBlob = 8;
        constexpr ui32 blocksPerChunk = 3;
        constexpr ui32 chunkSize = blocksPerChunk * DefaultBlockSize;
        constexpr ui32 blockCount = 2 * maxBlocksInBlob + 1;
        const auto range = TBlockRange32::WithLength(0, blockCount);
        const bool expectCompression =
            options.CompressionEnabled && options.MinSavingsPercent < 100;

        NProto::TStorageServiceConfig config;
        config.SetVerifyBlobCompressionMetadata(true);
        config.SetBlobCompressionCodec(options.CodecName);
        config.SetWriteBlobThreshold(1);
        config.SetWriteBlobThresholdSSD(1);
        config.SetAddingUnconfirmedBlobsEnabled(options.Deferred);
        config.SetMergedBlobsCompressionEnabled(options.CompressionEnabled);
        config.SetMergedBlobsCompressionChunkSize(chunkSize);
        config.SetMergedBlobsCompressionMinSavingsPercent(
            options.MinSavingsPercent);
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(
            options.ChecksumsEnabled ? 1_GB : 0);
        config.SetCheckBlockChecksumsInBlobsUponRead(true);
        config.SetExtendedBlobCountersEnabled(true);
        config.SetHDDMaxBlobsPerRange(100);
        config.SetSSDMaxBlobsPerRange(100);
        TPartitionWithRuntime env(config, maxBlocksInBlob);
        auto& partition = env.Partition;
        auto& runtime = *env.Runtime;

        TVector<TString> blocks;
        for (ui32 i = 0; i < blockCount; ++i) {
            blocks.emplace_back(DefaultBlockSize, 'a' + i);
        }

        bool inspectWrites = true;
        bool dropAddConfirmed = options.RebootBeforeIndex;
        TVector<TAddMergedBlob> indexedBlobs;
        ui32 unconfirmedBlobs = 0;
        TVector<std::pair<NKikimr::TLogoBlobID, size_t>> writtenBlobs;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (dropAddConfirmed &&
                    event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvAddConfirmedBlobsRequest)
                {
                    return true;
                }
                if (!inspectWrites) {
                    return false;
                }
                switch (event->GetTypeRewrite()) {
                    case NKikimr::TEvBlobStorage::EvPut: {
                        const auto* msg =
                            event->Get<NKikimr::TEvBlobStorage::TEvPut>();
                        if (msg->Id.Channel() >= 3) {
                            writtenBlobs.emplace_back(
                                msg->Id,
                                msg->Buffer.size());
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvAddUnconfirmedBlobsRequest: {
                        const auto* msg =
                            event->Get<TEvPartitionPrivate::
                                           TEvAddUnconfirmedBlobsRequest>();
                        unconfirmedBlobs += msg->Blobs.size();
                        for (const auto& blob: msg->Blobs) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                expectCompression,
                                std::holds_alternative<
                                    NProto::TBlobCompressionInfo>(
                                    blob.CompressionMetadata));
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvAddBlobsRequest: {
                        const auto* msg = event->Get<
                            TEvPartitionPrivate::TEvAddBlobsRequest>();
                        if (msg->Mode != ADD_WRITE_RESULT) {
                            break;
                        }
                        UNIT_ASSERT(msg->MixedBlobs.empty());
                        for (const auto& blob: msg->MergedBlobs) {
                            indexedBlobs.push_back(blob);
                        }
                        break;
                    }
                }
                return false;
            });

        if (options.Local) {
            auto request =
                partition.CreateWriteBlocksLocalRequest(range, blocks.front());
            TSgList sgList;
            for (const auto& block: blocks) {
                sgList.emplace_back(block.data(), block.size());
            }
            request->Record.Sglist = TGuardedSgList(std::move(sgList));
            request->Record.SetBlockSize(DefaultBlockSize);
            partition.SendToPipe(std::move(request));
            UNIT_ASSERT_C(
                !HasError(partition.RecvWriteBlocksLocalResponse()->GetError()),
                "Local write failed");
        } else {
            auto request = partition.CreateWriteBlocksRequest(range);
            for (ui32 i = 0; i < blockCount; ++i) {
                *request->Record.MutableBlocks()->MutableBuffers(i) = blocks[i];
            }
            partition.SendToPipe(std::move(request));
            UNIT_ASSERT_C(
                !HasError(partition.RecvWriteBlocksResponse()->GetError()),
                "Write failed");
        }

        UNIT_ASSERT_VALUES_EQUAL(3, writtenBlobs.size());
        UNIT_ASSERT_VALUES_EQUAL(options.Deferred ? 3 : 0, unconfirmedBlobs);
        if (options.RebootBeforeIndex) {
            UNIT_ASSERT(indexedBlobs.empty());
            dropAddConfirmed = false;
            partition.RebootTablet();
            partition.WaitReady();
        }

        const auto checkReads = [&]
        {
            for (const auto readRange:
                 {range,
                  TBlockRange32::WithLength(2, 4),
                  TBlockRange32::WithLength(7, 3),
                  TBlockRange32::WithLength(blockCount - 1, 1)})
            {
                const auto response = partition.ReadBlocks(readRange);
                for (ui32 i = 0; i < readRange.Size(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        blocks[readRange.Start + i],
                        response->Record.GetBlocks().GetBuffers(i));
                }
            }
        };
        checkReads();
        inspectWrites = false;

        ui64 storedBytes = 0;
        for (const auto& [blobId, size]: writtenBlobs) {
            UNIT_ASSERT_VALUES_EQUAL(blobId.BlobSize(), size);
            storedBytes += size;
        }
        UNIT_ASSERT_VALUES_EQUAL(3, indexedBlobs.size());
        for (const auto& blob: indexedBlobs) {
            UNIT_ASSERT_VALUES_EQUAL(
                expectCompression,
                std::holds_alternative<NProto::TBlobCompressionInfo>(
                    blob.CompressionMetadata));
            UNIT_ASSERT(AnyOf(
                writtenBlobs,
                [&](const auto& writtenBlob) {
                    return writtenBlob.first ==
                           MakeBlobId(TestTabletId, blob.BlobId);
                }));
            if (expectCompression) {
                const auto& info = std::get<NProto::TBlobCompressionInfo>(
                    blob.CompressionMetadata);
                UNIT_ASSERT(
                    ParseCompressionCodec(options.CodecName).GetResult() ==
                    info.GetCodec());
                UNIT_ASSERT_VALUES_EQUAL(
                    chunkSize,
                    info.GetRegularChunks().GetMaxUncompressedChunkSize());
                UNIT_ASSERT_VALUES_EQUAL(
                    ((blob.BlockRange.Size() - 1) % blocksPerChunk + 1) *
                        DefaultBlockSize,
                    info.GetRegularChunks().GetLastUncompressedChunkSize());
                UNIT_ASSERT_VALUES_EQUAL(
                    (blob.BlockRange.Size() + blocksPerChunk - 1) /
                        blocksPerChunk,
                    info.CompressedChunkSizesSize());
                UNIT_ASSERT(
                    blob.BlobId.BlobSize() <
                    blob.BlockRange.Size() * DefaultBlockSize);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(
                    blob.BlockRange.Size() * DefaultBlockSize,
                    blob.BlobId.BlobSize());
            }
            // Deferred checksums are not persisted across reboot.
            if (options.ChecksumsEnabled && !options.RebootBeforeIndex) {
                UNIT_ASSERT_VALUES_EQUAL(
                    blob.BlockRange.Size(),
                    blob.Checksums.size());
                for (ui32 i = 0; i < blob.Checksums.size(); ++i) {
                    const auto& block = blocks[blob.BlockRange.Start + i];
                    UNIT_ASSERT_VALUES_EQUAL(
                        ComputeDefaultDigest({block.data(), block.size()}),
                        blob.Checksums[i]);
                }
            } else {
                UNIT_ASSERT(blob.Checksums.empty());
            }
        }

        const auto checkCounters = [&](bool expectCompressionTime)
        {
            const auto diskCounters = TakePartCounters(partition);
            const auto& metrics = diskCounters->Cumulative;
            UNIT_ASSERT_VALUES_EQUAL(
                expectCompressionTime && expectCompression,
                metrics.CompressionAcceptedElapsedTimeUs.Value > 0);
            UNIT_ASSERT_VALUES_EQUAL(
                expectCompressionTime && !expectCompression,
                metrics.CompressionRejectedElapsedTimeUs.Value > 0);
            const auto& counters = diskCounters->Simple;
            UNIT_ASSERT_VALUES_EQUAL(
                storedBytes,
                counters.MergedBytesCount.Value);
            UNIT_ASSERT_VALUES_EQUAL(
                storedBytes,
                counters.MergedIndexBytesCount.Value);
            UNIT_ASSERT_VALUES_EQUAL(
                blockCount * DefaultBlockSize,
                counters.LogicalMergedBytesCount.Value);
            UNIT_ASSERT_VALUES_EQUAL(
                blockCount * DefaultBlockSize,
                counters.LogicalMergedIndexBytesCount.Value);
        };
        checkCounters(options.CompressionEnabled && !options.RebootBeforeIndex);
        partition.RebootTablet();
        partition.WaitReady();
        checkReads();
        checkCounters(false);

        blocks[0] = TString(DefaultBlockSize, 'z');
        partition.WriteBlocks(0, 'z');
        partition.Compaction(0);
        partition.Cleanup();
        checkReads();
        partition.RebootTablet();
        partition.WaitReady();
        checkReads();
    }

    Y_UNIT_TEST(ShouldCompressUserMergedWrites)
    {
        for (const bool local: {false, true}) {
            for (const bool deferred: {false, true}) {
                DoShouldCompressUserMergedWrites(
                    {.Local = local, .Deferred = deferred});
            }
        }
    }

    Y_UNIT_TEST(ShouldUseConfiguredCodecForMergedWrites)
    {
        for (const TString& codecName: {TString("snappy"), TString("zstd")}) {
            DoShouldCompressUserMergedWrites(
                {.Deferred = true, .CodecName = codecName});
        }
    }

    Y_UNIT_TEST(ShouldKeepBlobsUncompressedWithoutMetadataVerification)
    {
        NProto::TStorageServiceConfig config;
        config.SetWriteBlobThreshold(1);
        config.SetMergedBlobsCompressionEnabled(true);
        config.SetVerifyBlobCompressionMetadata(false);
        config.SetBlobCompressionRate(1);

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        auto settingsErrors = counters->GetCounter(
            GetCriticalEventForInvalidBlobCompressionSettings(),
            true);

        NKikimr::TControlBoard controlBoard;
        auto runtime = PrepareTestActorRuntime(
            config,
            1024,
            {},
            {},
            {},
            EStorageAccessMode::Default,
            {},
            &controlBoard);
        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 8);
        auto checkBlob = [&](bool compressed)
        {
            const auto response = partition.DescribeBlocks(range);
            UNIT_ASSERT_VALUES_EQUAL(1, response->Record.BlobPiecesSize());
            const auto& piece = response->Record.GetBlobPieces(0);
            UNIT_ASSERT_VALUES_EQUAL(compressed, piece.HasCompressedMetadata());
            UNIT_ASSERT_VALUES_EQUAL(
                !compressed,
                piece.HasNotCompressedMarker());
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlocksContent('a', range.Size()),
                GetBlocksContent(partition.ReadBlocks(range)));
        };
        auto compact = [&]
        {
            partition.Compaction(
                0,
                TCompactionOptions().set(ToBit(ECompactionOption::Full)));
        };

        partition.WriteBlocks(range, 'a');
        checkBlob(false);
        UNIT_ASSERT_VALUES_EQUAL(1, settingsErrors->Val());
        compact();
        checkBlob(false);
        UNIT_ASSERT_VALUES_EQUAL(2, settingsErrors->Val());
        const auto metrics = TakePartCounters(partition);
        UNIT_ASSERT_VALUES_EQUAL(
            2 * range.Size() * DefaultBlockSize,
            metrics->Cumulative.UncompressedBytesWritten.Value);

        TAtomic previousValue = {};
        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_VerifyBlobCompressionMetadata",
            1,
            previousValue));
        compact();
        checkBlob(true);
        UNIT_ASSERT_VALUES_EQUAL(2, settingsErrors->Val());

        controlBoard.RestoreDefault("BlockStore_VerifyBlobCompressionMetadata");
        compact();
        checkBlob(false);
        UNIT_ASSERT_VALUES_EQUAL(3, settingsErrors->Val());
        partition.WriteBlocks(range, 'a');
        checkBlob(false);
        UNIT_ASSERT_VALUES_EQUAL(4, settingsErrors->Val());
    }

    Y_UNIT_TEST(ShouldDisablePatchingOnlyForWriteCompression)
    {
        for (const auto& [compressionEnabled, verify]:
             {std::pair{false, false},
              std::pair{false, true},
              std::pair{true, false},
              std::pair{true, true}})
        {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            InitCriticalEventsCounter(counters);
            auto settingsErrors = counters->GetCounter(
                GetCriticalEventForInvalidBlobCompressionSettings(),
                true);
            NProto::TStorageServiceConfig config;
            config.SetWriteBlobThreshold(1);
            config.SetBlobPatchingEnabled(true);
            config.SetBlobCompressionRate(1);
            config.SetVerifyBlobCompressionMetadata(verify);
            config.SetMergedBlobsCompressionEnabled(compressionEnabled);
            // Keep the source blob uncompressed and eligible for patching.
            config.SetMergedBlobsCompressionMinSavingsPercent(100);
            TPartitionWithRuntime env(config);
            auto& partition = env.Partition;
            const auto range = TBlockRange32::WithLength(0, 8);
            partition.WriteBlocks(range, 'a');
            partition.WriteBlocks(0, 'b');

            using TPatch = TEvPartitionCommonPrivate::TEvPatchBlobRequest;
            using TWrite = TEvPartitionCommonPrivate::TEvWriteBlobRequest;
            ui32 patches = 0;
            ui32 writes = 0;
            auto patchObserver = env.Runtime->AddObserver<TPatch>(
                [&](TPatch::TPtr&) { ++patches; });
            auto writeObserver = env.Runtime->AddObserver<TWrite>(
                [&](TWrite::TPtr&) { ++writes; });

            partition.Compaction(
                0,
                TCompactionOptions().set(ToBit(ECompactionOption::Full)));
            const bool canCompress = compressionEnabled && verify;
            UNIT_ASSERT_VALUES_EQUAL(canCompress ? 0 : 1, patches);
            UNIT_ASSERT_VALUES_EQUAL(canCompress ? 1 : 0, writes);
            UNIT_ASSERT_VALUES_EQUAL(
                compressionEnabled && !verify ? 3 : 0,
                settingsErrors->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('b'),
                GetBlockContent(partition.ReadBlocks(0)));
            UNIT_ASSERT_VALUES_EQUAL(
                GetBlockContent('a'),
                GetBlockContent(partition.ReadBlocks(range.End)));
        }
    }

    Y_UNIT_TEST(ShouldUsePoolErasureForMergedWritesAndCompaction)
    {
        const auto range = TBlockRange32::WithLength(0, 8);
        for (const TString pool: {"rot", "rotmirror", "custom"}) {
            NProto::TStorageServiceConfig config;
            config.SetHDDMergedChannelPoolKind(pool);
            config.SetWriteBlobThreshold(1);
            config.SetCompactionMergedBlobThresholdHDD(1);
            config.SetVerifyBlobCompressionMetadata(true);
            config.SetMergedBlobsCompressionEnabled(true);
            config.SetMergedBlobsCompressionChunkSize(32_KB);
            // A 32 KiB blob has 8 KiB parts in block-4-2. Mirrored parts
            // are huge and cannot move to a smaller slot.
            config.SetMinHugeBlobPartSizeHDD(16_KB);
            config.AddHugeBlobSlotSizes(64_KB);
            auto* mapping = config.AddPoolKindToErasureSpeciesMapping();
            mapping->SetPoolKind("custom");
            mapping->SetErasureSpecies("block-4-2");
            for (const auto* kind: {"rot", "rotmirror", "custom"}) {
                auto* media = config.AddPoolKindToMediaKindMapping();
                media->SetPoolKind(kind);
                media->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_HDD);
            }

            TPartitionWithRuntime env(
                config,
                {},
                NCloud::NProto::STORAGE_MEDIA_HDD);
            auto checkCompression = [&]
            {
                const auto response = env.Partition.DescribeBlocks(range);
                UNIT_ASSERT_VALUES_EQUAL(1, response->Record.BlobPiecesSize());
                UNIT_ASSERT_VALUES_EQUAL_C(
                    pool != "rotmirror",
                    response->Record.GetBlobPieces(0).HasCompressedMetadata(),
                    pool);
            };

            env.Partition.WriteBlocks(range, 'a');
            checkCompression();
            env.Partition.Compaction(
                0,
                TCompactionOptions().set(ToBit(ECompactionOption::Full)));
            checkCompression();
        }
    }

    void CheckInvalidCompressionPoolSettings(bool missingMediaKind)
    {
        NProto::TStorageServiceConfig config;
        if (missingMediaKind) {
            config.SetHDDFreshChannelPoolKind("custom");
            auto* mapping = config.AddPoolKindToErasureSpeciesMapping();
            mapping->SetPoolKind("custom");
            mapping->SetErasureSpecies("block-4-2");
        } else {
            config.SetHDDMergedChannelPoolKind("custom");
            for (const auto* kind: {"rot", "custom"}) {
                auto* media = config.AddPoolKindToMediaKindMapping();
                media->SetPoolKind(kind);
                media->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_HDD);
            }
        }
        config.SetVerifyBlobCompressionMetadata(true);
        config.SetMergedBlobsCompressionEnabled(true);
        config.SetWriteBlobThreshold(1);
        config.SetCompactionMergedBlobThresholdHDD(1);
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        auto settingsErrors = counters->GetCounter(
            GetCriticalEventForInvalidBlobCompressionSettings(),
            true);

        TPartitionWithRuntime env(
            config,
            {},
            NCloud::NProto::STORAGE_MEDIA_HDD);
        UNIT_ASSERT_VALUES_EQUAL(1, settingsErrors->Val());
        const auto range = TBlockRange32::WithLength(0, 8);
        env.Partition.WriteBlocks(range, 'a');
        env.Partition.Compaction(
            0,
            TCompactionOptions().set(ToBit(ECompactionOption::Full)));
        const auto response = env.Partition.DescribeBlocks(range);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.BlobPiecesSize());
        UNIT_ASSERT(response->Record.GetBlobPieces(0).HasNotCompressedMarker());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlocksContent('a', range.Size()),
            GetBlocksContent(env.Partition.ReadBlocks(range)));
        UNIT_ASSERT_VALUES_EQUAL(1, settingsErrors->Val());
    }

    Y_UNIT_TEST(ShouldReportUnknownPoolErasureAtStartupAndWritePlainBlobs)
    {
        CheckInvalidCompressionPoolSettings(false);
    }

    Y_UNIT_TEST(ShouldReportUnknownPoolMediaAtStartupAndWritePlainBlobs)
    {
        CheckInvalidCompressionPoolSettings(true);
    }

    Y_UNIT_TEST(ShouldRecoverCompressedUserWritesBeforeDeferredIndexing)
    {
        for (const bool local: {false, true}) {
            DoShouldCompressUserMergedWrites(
                {.Local = local, .Deferred = true, .RebootBeforeIndex = true});
        }
    }

    Y_UNIT_TEST(ShouldKeepUserMergedWritesUncompressedWhenDisabledOrRejected)
    {
        for (const bool local: {false, true}) {
            for (const bool deferred: {false, true}) {
                DoShouldCompressUserMergedWrites(
                    {.Local = local,
                     .Deferred = deferred,
                     .CompressionEnabled = false});
                DoShouldCompressUserMergedWrites(
                    {.Local = local,
                     .Deferred = deferred,
                     .MinSavingsPercent = 100});
            }
        }
    }

    Y_UNIT_TEST(ShouldCompressUserMergedWritesWithoutChecksums)
    {
        for (const bool deferred: {false, true}) {
            DoShouldCompressUserMergedWrites(
                {.Deferred = deferred, .ChecksumsEnabled = false});
        }
    }

    Y_UNIT_TEST(ShouldMixCompressedAndIncompressibleBlobsInUserWrite)
    {
        for (const bool deferred: {false, true}) {
            NProto::TStorageServiceConfig config;
            config.SetWriteBlobThreshold(1);
            config.SetAddingUnconfirmedBlobsEnabled(deferred);
            config.SetVerifyBlobCompressionMetadata(true);
            config.SetMergedBlobsCompressionEnabled(true);
            config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(1_GB);
            config.SetCheckBlockChecksumsInBlobsUponRead(true);
            TPartitionWithRuntime env(config, 8);
            const auto range = TBlockRange32::WithLength(0, 16);
            auto request = env.Partition.CreateWriteBlocksRequest(range, 'a');
            TFastRng64 rng(123);
            for (ui32 i = 8; i < range.Size(); ++i) {
                for (auto& byte:
                     *request->Record.MutableBlocks()->MutableBuffers(i))
                {
                    byte = static_cast<char>(rng.GenRand());
                }
            }
            const auto expected = request->Record.GetBlocks();
            ui32 compressed = 0;
            ui32 uncompressed = 0;
            ui64 compressedSize = 0;
            env.Runtime->SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    if (event->GetTypeRewrite() ==
                        TEvPartitionPrivate::EvAddBlobsRequest)
                    {
                        const auto* msg = event->Get<
                            TEvPartitionPrivate::TEvAddBlobsRequest>();
                        for (const auto& blob: msg->MergedBlobs) {
                            const bool isCompressed = std::holds_alternative<
                                NProto::TBlobCompressionInfo>(
                                blob.CompressionMetadata);
                            UNIT_ASSERT_VALUES_EQUAL(
                                blob.BlockRange.Start == 0,
                                isCompressed);
                            UNIT_ASSERT_VALUES_EQUAL(
                                blob.BlockRange.Size(),
                                blob.Checksums.size());
                            if (isCompressed) {
                                ++compressed;
                                compressedSize = blob.BlobId.BlobSize();
                            } else {
                                ++uncompressed;
                            }
                        }
                    }
                    return TTestActorRuntime::DefaultObserverFunc(event);
                });
            env.Partition.SendToPipe(std::move(request));
            UNIT_ASSERT(
                !HasError(env.Partition.RecvWriteBlocksResponse()->GetError()));
            for (const bool reboot: {false, true}) {
                if (reboot) {
                    env.Partition.RebootTablet();
                    env.Partition.WaitReady();
                }
                const auto response = env.Partition.ReadBlocks(range);
                UNIT_ASSERT_VALUES_EQUAL(
                    expected.SerializeAsString(),
                    response->Record.GetBlocks().SerializeAsString());
                const auto counters = TakePartCounters(env.Partition);
                const auto& metrics = counters->Cumulative;
                UNIT_ASSERT_VALUES_EQUAL(
                    !reboot,
                    metrics.CompressionAcceptedElapsedTimeUs.Value > 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    !reboot,
                    metrics.CompressionRejectedElapsedTimeUs.Value > 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    compressedSize + 8 * DefaultBlockSize,
                    counters->RequestCounters.ReadBlob.RequestBytes);
            }
            UNIT_ASSERT_VALUES_EQUAL(1, compressed);
            UNIT_ASSERT_VALUES_EQUAL(1, uncompressed);
        }
    }

    void DoShouldWritePlainBlobOnCompressionFailure(
        bool deferred,
        ECompressionFailure failure)
    {
        // These tests deliberately trigger impossible events to verify
        // fallback.
        const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();

        constexpr TStringBuf originalCodec = "partition-test-original-lz4";
        NBlockCodecs::RegisterAlias(originalCodec, "lz4-fast14-safe");
        Y_DEFER
        {
            NBlockCodecs::RegisterAlias("lz4-fast14-safe", originalCodec);
        };
        if (failure != ECompressionFailure::InvalidSettings) {
            NBlockCodecs::RegisterCodec(MakeHolder<TFaultyCompressionCodec>(
                failure == ECompressionFailure::CodecError));
        }

        NProto::TStorageServiceConfig config;
        config.SetWriteBlobThreshold(1);
        config.SetWriteBlobThresholdSSD(1);
        config.SetAddingUnconfirmedBlobsEnabled(deferred);
        config.SetVerifyBlobCompressionMetadata(true);
        config.SetMergedBlobsCompressionEnabled(true);
        config.SetMergedBlobsCompressionChunkSize(
            failure == ECompressionFailure::InvalidSettings
                ? Max<ui64>()
                : 3 * DefaultBlockSize);
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        TPartitionWithRuntime env(config);
        auto& partition = env.Partition;
        const auto range = TBlockRange32::WithLength(0, 9);
        auto settingsErrors = counters->GetCounter(
            GetCriticalEventForInvalidBlobCompressionSettings(),
            true);
        auto compressionErrors = counters->GetCounter(
            GetCriticalEventForBlobCompressionError(),
            true);
        auto metadataErrors = counters->GetCounter(
            GetCriticalEventForInvalidBlobCompressionMetadata(),
            true);
        ui32 writtenBlobs = 0;
        ui32 indexedBlobs = 0;
        ui32 unconfirmedBlobs = 0;
        ui32 addConfirmedRequests = 0;
        env.Runtime->SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvPartitionCommonPrivate::EvWriteBlobRequest: {
                        const auto* msg = event->Get<
                            TEvPartitionCommonPrivate::TEvWriteBlobRequest>();
                        ++writtenBlobs;
                        UNIT_ASSERT_VALUES_EQUAL(
                            range.Size() * DefaultBlockSize,
                            msg->BlobId.BlobSize());
                        const auto* sgList =
                            std::get_if<TGuardedSgList>(&msg->Data);
                        UNIT_ASSERT(sgList);
                        auto guard = sgList->Acquire();
                        UNIT_ASSERT(guard);
                        UNIT_ASSERT_VALUES_EQUAL(
                            range.Size() * DefaultBlockSize,
                            SgListGetSize(guard.Get()));
                        for (const auto& block: guard.Get()) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                TString(block.Size(), 'a'),
                                block.AsStringBuf());
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvAddUnconfirmedBlobsRequest: {
                        const auto* msg =
                            event->Get<TEvPartitionPrivate::
                                           TEvAddUnconfirmedBlobsRequest>();
                        unconfirmedBlobs += msg->Blobs.size();
                        for (const auto& blob: msg->Blobs) {
                            UNIT_ASSERT(std::holds_alternative<
                                        TNotCompressedBlobMarker>(
                                blob.CompressionMetadata));
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvAddConfirmedBlobsRequest: {
                        ++addConfirmedRequests;
                        break;
                    }
                    case TEvPartitionPrivate::EvAddBlobsRequest: {
                        const auto* msg = event->Get<
                            TEvPartitionPrivate::TEvAddBlobsRequest>();
                        if (msg->Mode != ADD_WRITE_RESULT) {
                            break;
                        }
                        indexedBlobs += msg->MergedBlobs.size();
                        for (const auto& blob: msg->MergedBlobs) {
                            UNIT_ASSERT(std::holds_alternative<
                                        TNotCompressedBlobMarker>(
                                blob.CompressionMetadata));
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        partition.WriteBlocks(range, 'a');
        if (!indexedBlobs) {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return indexedBlobs != 0;
            };
            env.Runtime->DispatchEvents(options);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            failure == ECompressionFailure::CodecError ? 1 : 0,
            compressionErrors->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            failure == ECompressionFailure::InvalidMetadata ? 1 : 0,
            metadataErrors->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            failure == ECompressionFailure::InvalidSettings,
            settingsErrors->Val() > 0);
        UNIT_ASSERT_VALUES_EQUAL(1, writtenBlobs);
        UNIT_ASSERT_VALUES_EQUAL(deferred ? 1 : 0, addConfirmedRequests);
        UNIT_ASSERT_VALUES_EQUAL(deferred ? 1 : 0, unconfirmedBlobs);
        UNIT_ASSERT_VALUES_EQUAL(1, indexedBlobs);

        const auto diskCounters = TakePartCounters(partition);
        const auto& metrics = diskCounters->Cumulative;
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            metrics.CompressionAcceptedElapsedTimeUs.Value);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            metrics.CompressionRejectedElapsedTimeUs.Value);
    }

    Y_UNIT_TEST(ShouldWritePlainBlobWhenCompressionSettingsAreInvalid)
    {
        for (const bool deferred: {false, true}) {
            DoShouldWritePlainBlobOnCompressionFailure(
                deferred,
                ECompressionFailure::InvalidSettings);
        }
    }

    Y_UNIT_TEST(ShouldWritePlainBlobWhenCodecFails)
    {
        for (const bool deferred: {false, true}) {
            DoShouldWritePlainBlobOnCompressionFailure(
                deferred,
                ECompressionFailure::CodecError);
        }
    }

    Y_UNIT_TEST(ShouldWritePlainBlobWhenCompressionMetadataIsInvalid)
    {
        for (const bool deferred: {false, true}) {
            DoShouldWritePlainBlobOnCompressionFailure(
                deferred,
                ECompressionFailure::InvalidMetadata);
        }
    }

    void DoShouldCompressCompactionBlobs(
        bool compressionEnabled,
        ui64 minSavingsPercent = 0,
        NCloud::NProto::EStorageMediaKind mediaKind =
            NCloud::NProto::STORAGE_MEDIA_DEFAULT,
        const TString& poolKind = {})
    {
        constexpr ui32 dataChannelOffset = 3;
        constexpr ui32 blocksPerChunk = 4;
        constexpr ui32 blockCount = 2 * blocksPerChunk + 1;
        constexpr ui32 chunkSize = blocksPerChunk * DefaultBlockSize;
        const auto range = TBlockRange32::WithLength(0, blockCount);
        const bool expectCompression = compressionEnabled &&
                                       minSavingsPercent < 100 &&
                                       (poolKind.empty() || poolKind == "rot");

        NProto::TStorageServiceConfig config;
        config.SetVerifyBlobCompressionMetadata(true);
        config.SetFlushBlobSizeThreshold(1_MB);
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(1_GB);
        config.SetMergedBlobsCompressionEnabled(compressionEnabled);
        config.SetMergedBlobsCompressionMinSavingsPercent(minSavingsPercent);
        config.SetMergedBlobsCompressionChunkSize(chunkSize);
        config.SetCheckBlockChecksumsInBlobsUponRead(true);
        config.SetHDDMaxBlobsPerRange(100);
        config.SetSSDMaxBlobsPerRange(100);
        if (!poolKind.empty()) {
            config.SetHDDMergedChannelPoolKind(poolKind);
            config.SetHybridMergedChannelPoolKind(poolKind);
            config.SetSSDMergedChannelPoolKind(poolKind);
            // This pool has a known erasure but no configured media kind.
            if (poolKind == "unmapped") {
                auto* mapping = config.AddPoolKindToErasureSpeciesMapping();
                mapping->SetPoolKind(poolKind);
                mapping->SetErasureSpecies("block-4-2");
            }
            config.SetMinHugeBlobPartSizeSSD(DefaultBlockSize);
            config.SetMinHugeBlobPartSizeHDD(1_MB);
            // Huge blobs stay in this slot, so only HDD destinations benefit.
            config.AddHugeBlobSlotSizes(1_MB);
        }
        TPartitionWithRuntime partitionWithRuntime(config, {}, mediaKind);
        auto& partition = partitionWithRuntime.Partition;
        auto& runtime = *partitionWithRuntime.Runtime;

        for (ui32 i = 0; i < blockCount; ++i) {
            partition.WriteBlocks(i, i + 1);
        }
        partition.Flush();
        partition.WriteBlocks(0, 100);
        partition.Flush();

        TVector<NKikimr::TLogoBlobID> writtenBlobs;
        TPartialBlobId compactedBlobId;
        TBlobCompressionMetadata compressionMetadata =
            TNotCompressedBlobMarker{};
        ui32 compactionResults = 0;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case NKikimr::TEvBlobStorage::EvPut: {
                        const auto* msg =
                            event->Get<NKikimr::TEvBlobStorage::TEvPut>();
                        if (msg->Id.Channel() >= dataChannelOffset) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                msg->Id.BlobSize(),
                                msg->Buffer.size());
                            writtenBlobs.push_back(msg->Id);
                        }
                        break;
                    }
                    case TEvPartitionPrivate::EvAddBlobsRequest: {
                        const auto* msg = event->Get<
                            TEvPartitionPrivate::TEvAddBlobsRequest>();
                        if (msg->Mode == ADD_COMPACTION_RESULT) {
                            UNIT_ASSERT(msg->MixedBlobs.empty());
                            UNIT_ASSERT_VALUES_EQUAL(
                                1,
                                msg->MergedBlobs.size());
                            const auto& blob = msg->MergedBlobs.front();
                            compactedBlobId = blob.BlobId;
                            compressionMetadata = blob.CompressionMetadata;
                            ++compactionResults;
                        }
                        break;
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        const auto statsBefore = partition.StatPartition()->Record.GetStats();
        partition.Compaction();
        const auto statsAfter = partition.StatPartition()->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(
            blockCount,
            statsAfter.GetSysWriteCounters().GetBlocksCount() -
                statsBefore.GetSysWriteCounters().GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            blockCount,
            statsAfter.GetRealSysWriteCounters().GetBlocksCount() -
                statsBefore.GetRealSysWriteCounters().GetBlocksCount());

        UNIT_ASSERT_VALUES_EQUAL(1, compactionResults);
        UNIT_ASSERT_VALUES_EQUAL(1, writtenBlobs.size());
        const auto diskCounters = TakePartCounters(partition);
        const auto& metrics = diskCounters->Cumulative;
        UNIT_ASSERT_VALUES_EQUAL(
            expectCompression,
            metrics.CompressionAcceptedElapsedTimeUs.Value > 0);
        UNIT_ASSERT_VALUES_EQUAL(
            compressionEnabled && poolKind != "unmapped" && !expectCompression,
            metrics.CompressionRejectedElapsedTimeUs.Value > 0);
        UNIT_ASSERT(
            writtenBlobs.front() == MakeBlobId(TestTabletId, compactedBlobId));
        UNIT_ASSERT_VALUES_EQUAL_C(
            expectCompression,
            std::holds_alternative<NProto::TBlobCompressionInfo>(
                compressionMetadata),
            "disk media=" << static_cast<ui32>(mediaKind)
                          << " pool=" << poolKind);
        if (expectCompression) {
            const auto& info =
                std::get<NProto::TBlobCompressionInfo>(compressionMetadata);
            UNIT_ASSERT(
                compactedBlobId.BlobSize() < blockCount * DefaultBlockSize);
            UNIT_ASSERT(
                NCloud::NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE ==
                info.GetCodec());
            UNIT_ASSERT_VALUES_EQUAL(
                chunkSize,
                info.GetRegularChunks().GetMaxUncompressedChunkSize());
            UNIT_ASSERT(info.HasRegularChunks());
            UNIT_ASSERT_VALUES_EQUAL(3, info.CompressedChunkSizesSize());
            ui32 totalSize = 0;
            for (const auto size: info.GetCompressedChunkSizes()) {
                UNIT_ASSERT_GT(size, 0);
                totalSize += size;
                UNIT_ASSERT_LE(totalSize, compactedBlobId.BlobSize());
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL(
                blockCount * DefaultBlockSize,
                compactedBlobId.BlobSize());
        }

        for (const bool reboot: {false, true}) {
            if (reboot) {
                partition.RebootTablet();
                partition.WaitReady();
                // Read the persisted blob again through compaction.
                partition.WriteBlocks(0, 100);
                partition.Flush();
                writtenBlobs.clear();
                compactionResults = 0;
                partition.Compaction();
                UNIT_ASSERT_VALUES_EQUAL(1, compactionResults);
                UNIT_ASSERT_VALUES_EQUAL(1, writtenBlobs.size());
                UNIT_ASSERT_VALUES_EQUAL(
                    expectCompression,
                    std::holds_alternative<NProto::TBlobCompressionInfo>(
                        compressionMetadata));
                partition.Cleanup();
            }
            const auto response = partition.ReadBlocks(range);
            for (ui32 i = 0; i < blockCount; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, i == 0 ? 100 : i + 1),
                    response->Record.GetBlocks().GetBuffers(i));
            }
        }
    }

    Y_UNIT_TEST(ShouldCompressCompactionBlobs)
    {
        DoShouldCompressCompactionBlobs(false);
        DoShouldCompressCompactionBlobs(true);
        DoShouldCompressCompactionBlobs(true, 100);
    }

    Y_UNIT_TEST(ShouldUseDestinationChannelMediaForCompactionCompression)
    {
        for (const auto mediaKind:
             {NCloud::NProto::STORAGE_MEDIA_HDD,
              NCloud::NProto::STORAGE_MEDIA_HYBRID,
              NCloud::NProto::STORAGE_MEDIA_SSD})
        {
            for (const TString& poolKind:
                 {TString("rot"), TString("ssd"), TString("unmapped")})
            {
                DoShouldCompressCompactionBlobs(true, 0, mediaKind, poolKind);
            }
        }
    }

    void DoShouldCompactToPlainBlobOnCompressionFailure(
        ECompressionFailure failure)
    {
        const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();

        constexpr TStringBuf originalCodec = "partition-test-original-lz4";
        NBlockCodecs::RegisterAlias(originalCodec, "lz4-fast14-safe");
        Y_DEFER
        {
            NBlockCodecs::RegisterAlias("lz4-fast14-safe", originalCodec);
        };
        if (failure != ECompressionFailure::InvalidSettings) {
            NBlockCodecs::RegisterCodec(MakeHolder<TFaultyCompressionCodec>(
                failure == ECompressionFailure::CodecError));
        }

        for (const bool splitCompactionTx: {false, true}) {
            NProto::TStorageServiceConfig config;
            config.SetVerifyBlobCompressionMetadata(true);
            config.SetFlushBlobSizeThreshold(1_MB);
            config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(1_GB);
            config.SetMergedBlobsCompressionEnabled(true);
            config.SetBlobCompressionRate(1);
            config.SetMergedBlobsCompressionChunkSize(
                failure == ECompressionFailure::InvalidSettings
                    ? Max<ui64>()
                    : 3 * DefaultBlockSize);
            config.SetCheckBlockChecksumsInBlobsUponRead(true);
            config.SetHDDMaxBlobsPerRange(100);
            config.SetSSDMaxBlobsPerRange(100);
            config.SetBlobPatchingEnabled(false);
            config.SetSplitCompactionTxEnabled(splitCompactionTx);
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            InitCriticalEventsCounter(counters);
            TPartitionWithRuntime env(config);
            auto& partition = env.Partition;
            const auto range = TBlockRange32::WithLength(0, 9);
            for (const ui32 i: xrange(range)) {
                partition.WriteBlocks(i, i + 1);
            }
            partition.Flush();
            partition.WriteBlocks(0, 100);
            partition.Flush();

            auto settingsErrors = counters->GetCounter(
                GetCriticalEventForInvalidBlobCompressionSettings(),
                true);
            auto compressionErrors = counters->GetCounter(
                GetCriticalEventForBlobCompressionError(),
                true);
            auto metadataErrors = counters->GetCounter(
                GetCriticalEventForInvalidBlobCompressionMetadata(),
                true);
            ui32 writes = 0;
            ui32 indexedBlobs = 0;
            env.Runtime->SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    switch (event->GetTypeRewrite()) {
                        case TEvPartitionCommonPrivate::EvWriteBlobRequest: {
                            const auto* msg =
                                event->Get<TEvPartitionCommonPrivate::
                                               TEvWriteBlobRequest>();
                            UNIT_ASSERT(std::holds_alternative<TGuardedSgList>(
                                msg->Data));
                            UNIT_ASSERT_VALUES_EQUAL(
                                range.Size() * DefaultBlockSize,
                                msg->BlobId.BlobSize());
                            UNIT_ASSERT_VALUES_EQUAL(
                                failure == ECompressionFailure::InvalidSettings,
                                msg->CompressedSizeEstimationCandidate);
                            ++writes;
                            break;
                        }
                        case TEvPartitionPrivate::EvAddBlobsRequest: {
                            const auto* msg = event->Get<
                                TEvPartitionPrivate::TEvAddBlobsRequest>();
                            if (msg->Mode != ADD_COMPACTION_RESULT) {
                                break;
                            }
                            UNIT_ASSERT(msg->MixedBlobs.empty());
                            for (const auto& blob: msg->MergedBlobs) {
                                UNIT_ASSERT(std::holds_alternative<
                                            TNotCompressedBlobMarker>(
                                    blob.CompressionMetadata));
                                UNIT_ASSERT_VALUES_EQUAL(
                                    range.Size() * DefaultBlockSize,
                                    blob.BlobId.BlobSize());
                                UNIT_ASSERT_VALUES_EQUAL(
                                    range.Size(),
                                    blob.Checksums.size());
                                for (const ui32 i: xrange(range)) {
                                    const TString block(
                                        DefaultBlockSize,
                                        i == 0 ? 100 : i + 1);
                                    UNIT_ASSERT_VALUES_EQUAL(
                                        ComputeDefaultDigest(
                                            {block.data(), block.size()}),
                                        blob.Checksums[i]);
                                }
                                ++indexedBlobs;
                            }
                            break;
                        }
                    }
                    return TTestActorRuntime::DefaultObserverFunc(event);
                });

            partition.Compaction();
            for (const bool reboot: {false, true}) {
                if (reboot) {
                    partition.RebootTablet();
                    partition.WaitReady();
                }
                const auto response = partition.ReadBlocks(range);
                UNIT_ASSERT_VALUES_EQUAL(
                    range.Size(),
                    response->Record.GetBlocks().BuffersSize());
                for (const ui32 i: xrange(range)) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        TString(DefaultBlockSize, i == 0 ? 100 : i + 1),
                        response->Record.GetBlocks().GetBuffers(i));
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(
                failure == ECompressionFailure::CodecError ? 1 : 0,
                compressionErrors->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                failure == ECompressionFailure::InvalidMetadata ? 1 : 0,
                metadataErrors->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                failure == ECompressionFailure::InvalidSettings,
                settingsErrors->Val() > 0);
            UNIT_ASSERT_VALUES_EQUAL(1, writes);
            UNIT_ASSERT_VALUES_EQUAL(1, indexedBlobs);
        }
    }

    Y_UNIT_TEST(ShouldCompactToPlainBlobWhenCompressionSettingsAreInvalid)
    {
        DoShouldCompactToPlainBlobOnCompressionFailure(
            ECompressionFailure::InvalidSettings);
    }

    Y_UNIT_TEST(ShouldCompactToPlainBlobWhenCodecFails)
    {
        DoShouldCompactToPlainBlobOnCompressionFailure(
            ECompressionFailure::CodecError);
    }

    Y_UNIT_TEST(ShouldCompactToPlainBlobWhenCompressionMetadataIsInvalid)
    {
        DoShouldCompactToPlainBlobOnCompressionFailure(
            ECompressionFailure::InvalidMetadata);
    }

    Y_UNIT_TEST(ShouldReadSingleBlocksFromCompressedChunks)
    {
        constexpr ui32 blocksPerChunk = 4;
        constexpr ui32 blockCount = 2 * blocksPerChunk + 1;
        constexpr ui32 chunkSize = blocksPerChunk * DefaultBlockSize;

        NProto::TStorageServiceConfig config;
        config.SetVerifyBlobCompressionMetadata(true);
        config.SetFlushBlobSizeThreshold(1_MB);
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(1_GB);
        config.SetMergedBlobsCompressionEnabled(true);
        config.SetMergedBlobsCompressionChunkSize(chunkSize);
        config.SetCheckBlockChecksumsInBlobsUponRead(true);
        config.SetHDDMaxBlobsPerRange(100);
        config.SetSSDMaxBlobsPerRange(100);
        TPartitionWithRuntime partitionWithRuntime(config);
        auto& partition = partitionWithRuntime.Partition;
        auto& runtime = *partitionWithRuntime.Runtime;

        for (ui32 i = 0; i < blockCount; ++i) {
            partition.WriteBlocks(i, 'a' + i);
            if (i + 1 == blocksPerChunk) {
                partition.Flush();
            }
        }
        partition.Flush();

        TPartialBlobId compactedBlobId;
        NProto::TBlobCompressionInfo compressionMetadata;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvAddBlobsRequest)
                {
                    const auto* msg =
                        event->Get<TEvPartitionPrivate::TEvAddBlobsRequest>();
                    if (msg->Mode == ADD_COMPACTION_RESULT) {
                        UNIT_ASSERT_VALUES_EQUAL(1, msg->MergedBlobs.size());
                        const auto& blob = msg->MergedBlobs.front();
                        UNIT_ASSERT(std::holds_alternative<
                                    NProto::TBlobCompressionInfo>(
                            blob.CompressionMetadata));
                        compactedBlobId = blob.BlobId;
                        compressionMetadata =
                            std::get<NProto::TBlobCompressionInfo>(
                                blob.CompressionMetadata);
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });
        partition.Compaction();

        UNIT_ASSERT(compactedBlobId);
        UNIT_ASSERT_VALUES_EQUAL(
            chunkSize,
            compressionMetadata.GetRegularChunks()
                .GetMaxUncompressedChunkSize());
        UNIT_ASSERT(compressionMetadata.HasRegularChunks());
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            compressionMetadata.CompressedChunkSizesSize());
        const auto blobId = MakeBlobId(TestTabletId, compactedBlobId);
        TVector<ui32> chunkOffsets = {0};
        for (const auto size: compressionMetadata.GetCompressedChunkSizes()) {
            UNIT_ASSERT_GT(size, 0);
            chunkOffsets.push_back(chunkOffsets.back() + size);
            UNIT_ASSERT_LE(chunkOffsets.back(), blobId.BlobSize());
        }
        UNIT_ASSERT_VALUES_EQUAL(blobId.BlobSize(), chunkOffsets.back());

        const auto counters = TakePartCounters(partition);
        const auto& metrics = counters->Cumulative;
        UNIT_ASSERT_GT(metrics.CompressionAcceptedElapsedTimeUs.Value, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            metrics.CompressionRejectedElapsedTimeUs.Value);
        UNIT_ASSERT_VALUES_EQUAL(0, metrics.DecompressionElapsedTimeUs.Value);

        ui32 expectedChunk = 0;
        ui32 blobReads = 0;
        ui64 expectedRequestBytes = 0;
        runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvBlobStorage::EvGet) {
                    const auto* msg =
                        event->Get<NKikimr::TEvBlobStorage::TEvGet>();
                    for (ui32 i = 0; i < msg->QuerySize; ++i) {
                        const auto& query = msg->Queries[i];
                        if (query.Id == blobId) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                chunkOffsets[expectedChunk],
                                query.Shift);
                            UNIT_ASSERT_VALUES_EQUAL(
                                chunkOffsets[expectedChunk + 1] -
                                    chunkOffsets[expectedChunk],
                                query.Size);
                            expectedRequestBytes += query.Size;
                            ++blobReads;
                        }
                    }
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        for (const bool reboot: {false, true}) {
            if (reboot) {
                partition.RebootTablet();
                partition.WaitReady();
            }
            // Read every position within each chunk, including its boundaries
            // and the single block in the partial final chunk.
            expectedRequestBytes = 0;
            for (ui32 i = 0; i < blockCount; ++i) {
                expectedChunk = i / blocksPerChunk;
                const TString expected(DefaultBlockSize, 'a' + i);
                blobReads = 0;
                const auto response = partition.ReadBlocks(i);
                UNIT_ASSERT_VALUES_EQUAL(
                    1,
                    response->Record.GetBlocks().BuffersSize());
                UNIT_ASSERT_VALUES_EQUAL(
                    expected,
                    response->Record.GetBlocks().GetBuffers(0));
                UNIT_ASSERT_VALUES_EQUAL(1, blobReads);

                TString buffer(DefaultBlockSize, '?');
                blobReads = 0;
                partition.ReadBlocksLocal(i, TStringBuf(buffer));
                UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
                UNIT_ASSERT_VALUES_EQUAL(1, blobReads);
            }
            const auto readCounters = TakePartCounters(partition);
            const auto& reads = readCounters->Cumulative;
            UNIT_ASSERT_VALUES_EQUAL(
                expectedRequestBytes,
                readCounters->RequestCounters.ReadBlob.RequestBytes);
            UNIT_ASSERT_GT(reads.DecompressionElapsedTimeUs.Value, 0);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                reads.CompressionAcceptedElapsedTimeUs.Value);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                reads.CompressionRejectedElapsedTimeUs.Value);
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
