#include "tablet.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
#include <cloud/filestore/libs/storage/testlib/compressed_blobs.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>
#include <cloud/storage/core/libs/features/features_config.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>
#include <util/random/fast.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// One raw chunk: a valid layout for a blob which is written uncompressed.
NCloud::NProto::TBlobCompressionInfo MakeCompressionInfo(ui32 blobSize)
{
    NCloud::NProto::TBlobCompressionInfo info;
    info.SetCodec(NCloud::NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE);
    info.AddCompressedChunkSizes(0);
    auto* chunks = info.MutableRegularChunks();
    chunks->SetMaxUncompressedChunkSize(blobSize);
    chunks->SetLastUncompressedChunkSize(blobSize);
    return info;
}

// Sets the compression info for the blob which the first Compaction adds.
void SetCompressionInfoOnCompaction(TTestEnv& env, TPartialBlobId& blobId)
{
    env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
        using TRequest = TEvIndexTabletPrivate::TEvAddBlobRequest;
        if (event->GetTypeRewrite() == TEvIndexTabletPrivate::EvAddBlobRequest
                && !blobId)
        {
            auto* msg = event->Get<TRequest>();
            if (msg->Mode == EAddBlobMode::Compaction) {
                Y_ABORT_UNLESS(msg->MixedBlobs.size() == 1);
                blobId = msg->MixedBlobs[0].BlobId;
                msg->MixedBlobs[0].CompressionInfo =
                    std::make_unique<NCloud::NProto::TBlobCompressionInfo>(
                        MakeCompressionInfo(blobId.BlobSize()));
            }
        }

        return TTestActorRuntime::DefaultObserverFunc(event);
    });
}

void CheckCompressionInfo(
    TIndexTabletClient& tablet,
    ui32 rangeId,
    ui32 expectedBlobsCount,
    const TPartialBlobId& compressedBlobId,
    const NCloud::NProto::TBlobCompressionInfo& compressionInfo)
{
    const auto expected = compressionInfo.ShortDebugString();

    // the in-memory index first, then the index loaded from localdb
    for (const bool reboot: {false, true}) {
        if (reboot) {
            tablet.RebootTablet();
            tablet.RecoverSession();
        }

        auto response = tablet.DumpCompactionRange(rangeId);
        UNIT_ASSERT_VALUES_EQUAL(expectedBlobsCount, response->Blobs.size());

        ui32 compressedBlobsCount = 0;
        for (const auto& blob: response->Blobs) {
            if (blob.BlobId == compressedBlobId) {
                UNIT_ASSERT(blob.CompressionInfo);
                UNIT_ASSERT_VALUES_EQUAL(
                    expected,
                    blob.CompressionInfo->ShortDebugString());
                ++compressedBlobsCount;
            } else {
                UNIT_ASSERT(!blob.CompressionInfo);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(1, compressedBlobsCount);
    }
}

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ChunkSize = 16_KB;

NProto::TStorageConfig MakeCompressionConfig()
{
    NProto::TStorageConfig config;
    config.SetBlobCompressionEnabled(true);
    return config;
}

i64 GetCounter(TTestEnv& env, const TString& sensor)
{
    TTestRegistryVisitor visitor;
    env.GetRegistry()->Visit(TInstant::Zero(), visitor);

    for (const auto& entry: visitor.GetEntries()) {
        if (entry.Matches({{"sensor", sensor}, {"filesystem", "test"}})) {
            return entry.Value;
        }
    }

    UNIT_FAIL("counter " << sensor << " is not found");
    return 0;
}

void CheckData(
    TIndexTabletClient& tablet,
    ui64 handle,
    const TString& data,
    ui64 offset,
    ui64 len)
{
    const auto response = tablet.ReadData(handle, offset, len);
    UNIT_ASSERT_C(
        data.substr(offset, len) == response->Record.GetBuffer(),
        "offset " << offset << ", len " << len);
}

TMixedBlobMeta GetSingleBlob(TIndexTabletClient& tablet, ui32 rangeId)
{
    auto response = tablet.DumpCompactionRange(rangeId);
    UNIT_ASSERT_VALUES_EQUAL(1, response->Blobs.size());
    return std::move(response->Blobs[0]);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Compression)
{
    Y_UNIT_TEST(ShouldKeepBlobCompressionInfoInIndex)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        TPartialBlobId compressedBlobId;
        SetCompressionInfoOnCompaction(env, compressedBlobId);

        tablet.WriteData(handle, 0, 16_KB, 'a');
        tablet.Flush();
        tablet.Compaction(rangeId);
        UNIT_ASSERT(compressedBlobId);
        const auto info = MakeCompressionInfo(compressedBlobId.BlobSize());

        tablet.WriteData(handle, 16_KB, 8_KB, 'b');
        tablet.Flush();

        CheckCompressionInfo(tablet, rangeId, 2, compressedBlobId, info);

        // Cleanup rewrites the blocklist of the compressed blob
        handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 4_KB, 4_KB, 'c');
        tablet.Cleanup(rangeId);

        CheckCompressionInfo(tablet, rangeId, 2, compressedBlobId, info);

        // FlushBytes rewrites the blocklist of the compressed blob and adds a
        // raw blob
        handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 8_KB + 100, 10, 'd');
        tablet.FlushBytes();

        CheckCompressionInfo(tablet, rangeId, 3, compressedBlobId, info);

        // Compaction replaces all blobs with a raw one
        tablet.Flush();
        tablet.Compaction(rangeId);

        {
            auto response = tablet.DumpCompactionRange(rangeId);
            UNIT_ASSERT_VALUES_EQUAL(1, response->Blobs.size());
            UNIT_ASSERT_VALUES_UNEQUAL(
                compressedBlobId,
                response->Blobs[0].BlobId);
            UNIT_ASSERT(!response->Blobs[0].CompressionInfo);
        }

        TString expected(24_KB, 'a');
        memset(expected.begin() + 4_KB, 'c', 4_KB);
        memset(expected.begin() + 8_KB + 100, 'd', 10);
        memset(expected.begin() + 16_KB, 'b', 8_KB);

        handle = CreateHandle(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(
            expected,
            tablet.ReadData(handle, 0, 24_KB)->Record.GetBuffer());
    }

    Y_UNIT_TEST(ShouldKeepBlobCompressionInfoOnCheckpointDeletion)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        TPartialBlobId compressedBlobId;
        SetCompressionInfoOnCompaction(env, compressedBlobId);

        tablet.WriteData(handle, 0, 16_KB, 'a');
        tablet.Flush();
        tablet.Compaction(rangeId);
        UNIT_ASSERT(compressedBlobId);
        const auto info = MakeCompressionInfo(compressedBlobId.BlobSize());

        tablet.CreateCheckpoint("checkpoint");

        // the overwritten block stays in the compressed blob for the checkpoint
        tablet.WriteData(handle, 0, 4_KB, 'b');
        tablet.Cleanup(rangeId);

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetStorageStats(tablet).GetCheckpointBlobsCount());
        CheckCompressionInfo(tablet, rangeId, 1, compressedBlobId, info);

        tablet.DestroyCheckpoint("checkpoint");

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetCheckpointBlobsCount());
        CheckCompressionInfo(tablet, rangeId, 1, compressedBlobId, info);
    }

    Y_UNIT_TEST(ShouldCutChunksOnNodeBoundaries)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id1 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        const auto id2 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        UNIT_ASSERT_LT(id1, id2);
        const ui32 rangeId = GetMixedRangeIndex(id1, 0);
        UNIT_ASSERT_VALUES_EQUAL(rangeId, GetMixedRangeIndex(id2, 0));

        const auto handle1 = CreateHandle(tablet, id1);
        const auto handle2 = CreateHandle(tablet, id2);

        const auto data = MakeCompressibleData(40_KB);
        tablet.WriteData(handle1, 0, 12_KB, data.data());
        tablet.WriteData(handle2, 0, 40_KB, data.data());
        tablet.Flush();
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(blob.CompressionInfo);
        UNIT_ASSERT_LT(blob.BlobId.BlobSize(), 52_KB);

        const auto& sizes = blob.CompressionInfo->GetExplicitChunks()
            .GetUncompressedChunkSizes();
        UNIT_ASSERT_VALUES_EQUAL(4, sizes.size());
        // the first node
        UNIT_ASSERT_VALUES_EQUAL(12_KB, sizes[0]);
        // the second node
        UNIT_ASSERT_VALUES_EQUAL(ChunkSize, sizes[1]);
        UNIT_ASSERT_VALUES_EQUAL(ChunkSize, sizes[2]);
        UNIT_ASSERT_VALUES_EQUAL(8_KB, sizes[3]);

        CheckData(tablet, handle1, data, 0, 12_KB);
        CheckData(tablet, handle2, data, 0, 40_KB);
        CheckData(tablet, handle2, data, 12_KB, 8_KB);
    }

    Y_UNIT_TEST(ShouldCountCompressedBytes)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        const auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(blob.CompressionInfo);

        UNIT_ASSERT_VALUES_EQUAL(
            256_KB,
            GetCounter(env, "UncompressedBytesWritten"));
        UNIT_ASSERT_VALUES_EQUAL(
            blob.BlobId.BlobSize(),
            GetCounter(env, "CompressedBytesWritten"));
        // the chunk which is stored raw does not shrink at all
        UNIT_ASSERT_VALUES_EQUAL(
            blob.BlobId.BlobSize(),
            GetCounter(env, "CompressedBytesCalculated"));
    }

    Y_UNIT_TEST(ShouldNotCompressIncompressibleBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        TString data(256_KB, 0);
        TReallyFastRng32 rng(42);
        for (auto& c: data) {
            c = rng.Uniform(256);
        }
        // one chunk out of 16 compresses, it does not save enough
        memset(data.begin(), 'a', ChunkSize);

        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(!blob.CompressionInfo);
        UNIT_ASSERT_VALUES_EQUAL(256_KB, blob.BlobId.BlobSize());

        UNIT_ASSERT_VALUES_EQUAL(
            256_KB,
            GetCounter(env, "UncompressedBytesWritten"));
        UNIT_ASSERT_VALUES_EQUAL(
            256_KB,
            GetCounter(env, "CompressedBytesWritten"));
        // without the threshold the blob would keep its compressed chunk
        const i64 calculated =
            GetCounter(env, "CompressedBytesCalculated");
        UNIT_ASSERT_GT(calculated, static_cast<i64>(240_KB));
        UNIT_ASSERT_LT(calculated, static_cast<i64>(241_KB));

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldCalculateCompressedBytesWithoutThreshold)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        TString data(256_KB, 0);
        TReallyFastRng32 rng(42);
        for (auto& c: data) {
            c = rng.Uniform(256);
        }
        // every chunk saves about 6%
        for (ui64 offset = 0; offset < data.size(); offset += ChunkSize) {
            memset(data.begin() + offset, 'a', 1_KB);
        }

        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(!blob.CompressionInfo);
        UNIT_ASSERT_VALUES_EQUAL(256_KB, blob.BlobId.BlobSize());

        UNIT_ASSERT_VALUES_EQUAL(
            256_KB,
            GetCounter(env, "UncompressedBytesWritten"));
        UNIT_ASSERT_VALUES_EQUAL(
            256_KB,
            GetCounter(env, "CompressedBytesWritten"));
        const i64 calculated =
            GetCounter(env, "CompressedBytesCalculated");
        UNIT_ASSERT_GT(calculated, static_cast<i64>(240_KB));
        UNIT_ASSERT_LT(calculated, static_cast<i64>(242_KB));

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldNotCountZeroBytesIfCompressionIsEnabled)
    {
        for (const ui32 rate: {0, 1, 2}) {
            auto config = MakeCompressionConfig();
            config.SetBlobCompressionRate(rate);
            TTestEnv env({}, std::move(config));

            ui32 nodeIdx = env.AddDynamicNode();
            ui64 tabletId = env.BootIndexTablet(nodeIdx);

            TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
            tablet.InitSession("client", "session");

            const auto id =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
            auto handle = CreateHandle(tablet, id);
            const ui32 rangeId = GetMixedRangeIndex(id, 0);

            TString data(256_KB, 'a');
            memset(data.begin() + 32_KB, 0, 16_KB);
            tablet.WriteData(handle, 0, data.size(), data.data());
            tablet.Compaction(rangeId);

            UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);
            UNIT_ASSERT_VALUES_EQUAL(
                256_KB,
                GetCounter(env, "UncompressedBytesWritten"));
            // TODO(#8547): add zero bytes measurements
            UNIT_ASSERT_VALUES_EQUAL_C(
                0,
                GetCounter(env, "ZeroBytesWritten"),
                "rate " << rate);
        }
    }

    Y_UNIT_TEST(ShouldMeasureCompressionWithoutCompressingBlobs)
    {
        // the measured bytes are the bytes which the compression stores
        i64 storedBytes = 0;

        for (const bool enabled: {true, false}) {
            NProto::TStorageConfig config;
            config.SetBlobCompressionEnabled(enabled);
            config.SetBlobCompressionRate(1);
            TTestEnv env({}, std::move(config));

            ui32 nodeIdx = env.AddDynamicNode();
            ui64 tabletId = env.BootIndexTablet(nodeIdx);

            TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
            tablet.InitSession("client", "session");

            const auto id =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
            auto handle = CreateHandle(tablet, id);
            const ui32 rangeId = GetMixedRangeIndex(id, 0);

            TString data(256_KB, 'a');
            memset(data.begin() + 32_KB, 0, 16_KB);
            tablet.WriteData(handle, 0, data.size(), data.data());
            tablet.Compaction(rangeId);

            const auto blob = GetSingleBlob(tablet, rangeId);
            UNIT_ASSERT_VALUES_EQUAL(enabled, !!blob.CompressionInfo);

            if (enabled) {
                storedBytes = blob.BlobId.BlobSize();
                UNIT_ASSERT_LT(storedBytes, static_cast<i64>(256_KB));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(256_KB, blob.BlobId.BlobSize());
                UNIT_ASSERT_VALUES_EQUAL(
                    16_KB,
                    GetCounter(env, "ZeroBytesWritten"));
            }

            UNIT_ASSERT_VALUES_EQUAL(
                256_KB,
                GetCounter(env, "UncompressedBytesWritten"));
            UNIT_ASSERT_VALUES_EQUAL_C(
                storedBytes,
                GetCounter(env, "CompressedBytesWritten"),
                "enabled " << enabled);

            CheckData(tablet, handle, data, 0, 256_KB);
        }
    }

    Y_UNIT_TEST(ShouldNotCompressSmallBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        const auto data = MakeCompressibleData(12_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Flush();
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(!blob.CompressionInfo);
        UNIT_ASSERT_VALUES_EQUAL(12_KB, blob.BlobId.BlobSize());

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetCounter(env, "UncompressedBytesWritten"));

        CheckData(tablet, handle, data, 0, 12_KB);
    }

    Y_UNIT_TEST(ShouldWriteRawBlobsIfCompressionCodecIsUnknown)
    {
        auto config = MakeCompressionConfig();
        config.SetBlobCompressionCodec("unknown");
        TTestEnv env({}, std::move(config));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        const auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(!blob.CompressionInfo);
        UNIT_ASSERT_VALUES_EQUAL(256_KB, blob.BlobId.BlobSize());

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldReadCompressedBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        {
            const auto blob = GetSingleBlob(tablet, rangeId);
            UNIT_ASSERT(blob.CompressionInfo);
            UNIT_ASSERT_LT(blob.BlobId.BlobSize(), 256_KB);

            const auto& sizes = blob.CompressionInfo->GetCompressedChunkSizes();
            UNIT_ASSERT_VALUES_EQUAL(256_KB / ChunkSize, sizes.size());
            UNIT_ASSERT_GT(sizes[0], 0);
            // the chunk which does not compress is stored raw
            UNIT_ASSERT_VALUES_EQUAL(0, sizes[64_KB / ChunkSize]);
        }

        CheckData(tablet, handle, data, 0, 256_KB);
        CheckData(tablet, handle, data, 0, 4_KB);
        CheckData(tablet, handle, data, 252_KB, 4_KB);
        // the end of a compressed chunk and the beginning of a raw one
        CheckData(tablet, handle, data, 60_KB, 8_KB);
        CheckData(tablet, handle, data, 64_KB, 16_KB);
        CheckData(tablet, handle, data, 100_KB + 123, 30_KB);

        // the blocks around the fresh ones are read from the middle of chunks
        tablet.WriteData(handle, 32_KB, 4_KB, 'x');
        memset(data.begin() + 32_KB, 'x', 4_KB);
        tablet.WriteData(handle, 100_KB, 4_KB, 'y');
        memset(data.begin() + 100_KB, 'y', 4_KB);

        CheckData(tablet, handle, data, 0, 256_KB);
        CheckData(tablet, handle, data, 96_KB, 16_KB);

        tablet.RebootTablet();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldDescribeCompressedBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        const auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto blob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(blob.CompressionInfo);

        // a raw blob over a part of the compressed one
        tablet.WriteData(handle, 16_KB, 8_KB, 'z');
        tablet.Flush();

        const auto response = tablet.DescribeData(handle, 0, 256_KB);
        const auto& pieces = response->Record.GetBlobPieces();
        UNIT_ASSERT_VALUES_EQUAL(2, pieces.size());

        ui32 compressedPieces = 0;
        for (const auto& piece: pieces) {
            if (piece.HasCompressionInfo()) {
                UNIT_ASSERT_VALUES_EQUAL(
                    blob.CompressionInfo->ShortDebugString(),
                    piece.GetCompressionInfo().ShortDebugString());
                // the offsets are offsets in the uncompressed blob
                UNIT_ASSERT_VALUES_EQUAL(2, piece.RangesSize());
                UNIT_ASSERT_VALUES_EQUAL(0, piece.GetRanges(0).GetBlobOffset());
                UNIT_ASSERT_VALUES_EQUAL(16_KB, piece.GetRanges(0).GetLength());
                UNIT_ASSERT_VALUES_EQUAL(
                    24_KB,
                    piece.GetRanges(1).GetBlobOffset());
                UNIT_ASSERT_VALUES_EQUAL(
                    232_KB,
                    piece.GetRanges(1).GetLength());
                ++compressedPieces;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(1, compressedPieces);
    }

    Y_UNIT_TEST(ShouldCompactCompressedBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        tablet.WriteData(handle, 16_KB, 8_KB, 'z');
        memset(data.begin() + 16_KB, 'z', 8_KB);
        tablet.Flush();

        const auto setCompressionEnabled = [&] (bool enabled) {
            NProto::TStorageConfig patch;
            patch.SetBlobCompressionEnabled(enabled);
            tablet.ChangeStorageConfig(std::move(patch));
            tablet.RebootTablet();
            tablet.RecoverSession();
            handle = CreateHandle(tablet, id);
        };

        // the live blocks of the compressed blob go to a raw one
        setCompressionEnabled(false);
        tablet.Compaction(rangeId);

        {
            const auto blob = GetSingleBlob(tablet, rangeId);
            UNIT_ASSERT(!blob.CompressionInfo);
            UNIT_ASSERT_VALUES_EQUAL(256_KB, blob.BlobId.BlobSize());
        }

        CheckData(tablet, handle, data, 0, 256_KB);

        setCompressionEnabled(true);
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldCompactIntoCompressedAndRawBlobs)
    {
        auto config = MakeCompressionConfig();
        config.SetMaxBlobSize(64_KB);
        TTestEnv env({}, std::move(config));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto data = MakeCompressibleData(256_KB);
        // the second blob of four does not compress
        TReallyFastRng32 rng(42);
        for (ui64 i = 64_KB; i < 128_KB; ++i) {
            data.begin()[i] = rng.Uniform(256);
        }

        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        {
            auto response = tablet.DumpCompactionRange(rangeId);
            UNIT_ASSERT_VALUES_EQUAL(4, response->Blobs.size());

            ui32 rawBlobsCount = 0;
            for (const auto& blob: response->Blobs) {
                if (blob.CompressionInfo) {
                    UNIT_ASSERT_LT(blob.BlobId.BlobSize(), 64_KB);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(64_KB, blob.BlobId.BlobSize());
                    ++rawBlobsCount;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(1, rawBlobsCount);
        }

        CheckData(tablet, handle, data, 0, 256_KB);

        tablet.RebootTablet();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldUseCompressionConfigOfCompactionStart)
    {
        TTestEnv env;

        NCloud::NProto::TFeaturesConfig featuresConfig;
        auto* feature = featuresConfig.AddFeatures();
        feature->SetName("BlobCompressionEnabled");
        feature->MutableWhitelist()->AddCloudIds("test_cloud");
        env.GetStorageConfig()->SetFeaturesConfig(
            NFeatures::TFeaturesConfig(featuresConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        const auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());

        TAutoPtr<IEventHandle> readBlobResponse;
        bool intercept = true;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite()
                    == TEvIndexTabletPrivate::EvReadBlobResponse
                    && intercept)
            {
                intercept = false;
                readBlobResponse = event.Release();
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        tablet.SendCompactionRequest(rangeId);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(readBlobResponse);

        // the compression is not enabled for the other cloud
        tablet.UpdateConfig({.CloudId = "other_cloud"});

        env.GetRuntime().Send(readBlobResponse.Release(), nodeIdx);
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            tablet.RecvCompactionResponse()->GetStatus());

        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);
        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldFlushBytesOverCompressedBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        // the base blocks are requested from the blob out of order
        tablet.WriteData(handle, 200_KB + 100, 10, 'x');
        memset(data.begin() + 200_KB + 100, 'x', 10);
        tablet.WriteData(handle, 8_KB + 5, 20, 'y');
        memset(data.begin() + 8_KB + 5, 'y', 20);
        tablet.WriteData(handle, 70_KB, 30, 'w');
        memset(data.begin() + 70_KB, 'w', 30);

        tablet.FlushBytes();

        {
            const auto stats = GetStorageStats(tablet);
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesCount());
        }

        CheckData(tablet, handle, data, 0, 256_KB);

        tablet.RebootTablet();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldFlushBytesOverCompressedAndRawBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto compressedBlob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(compressedBlob.CompressionInfo);

        // a raw blob over a part of the compressed one
        tablet.WriteData(handle, 16_KB, 8_KB, 'z');
        memset(data.begin() + 16_KB, 'z', 8_KB);
        tablet.Flush();

        // the base blocks are read from both blobs
        tablet.WriteData(handle, 16_KB + 100, 10, 'x');
        memset(data.begin() + 16_KB + 100, 'x', 10);
        tablet.WriteData(handle, 24_KB + 5, 20, 'y');
        memset(data.begin() + 24_KB + 5, 'y', 20);
        tablet.WriteData(handle, 70_KB, 30, 'w');
        memset(data.begin() + 70_KB, 'w', 30);

        tablet.FlushBytes();

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetFreshBytesCount());

        CheckData(tablet, handle, data, 0, 256_KB);

        // the blob which FlushBytes adds is raw
        CheckCompressionInfo(
            tablet,
            rangeId,
            3,
            compressedBlob.BlobId,
            *compressedBlob.CompressionInfo);
        handle = CreateHandle(tablet, id);

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldCleanupCompressedBlobs)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);

        const auto compressedBlob = GetSingleBlob(tablet, rangeId);
        UNIT_ASSERT(compressedBlob.CompressionInfo);

        // a part of a compressed chunk, a part of the raw chunk and a whole
        // chunk
        tablet.WriteData(handle, 20_KB, 8_KB, 'x');
        memset(data.begin() + 20_KB, 'x', 8_KB);
        tablet.WriteData(handle, 72_KB, 4_KB, 'y');
        memset(data.begin() + 72_KB, 'y', 4_KB);
        tablet.WriteData(handle, 128_KB, ChunkSize, 'z');
        memset(data.begin() + 128_KB, 'z', ChunkSize);
        tablet.Flush();

        tablet.Cleanup(rangeId);

        {
            const auto stats = GetStorageStats(tablet);
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(7, stats.GetGarbageBlocksCount());
        }

        CheckData(tablet, handle, data, 0, 256_KB);
        // the live blocks of the chunks which lost a part of their blocks
        CheckData(tablet, handle, data, 16_KB, 4_KB);
        CheckData(tablet, handle, data, 76_KB, 4_KB);

        CheckCompressionInfo(
            tablet,
            rangeId,
            2,
            compressedBlob.BlobId,
            *compressedBlob.CompressionInfo);
        handle = CreateHandle(tablet, id);

        CheckData(tablet, handle, data, 0, 256_KB);

        // the blob without live blocks is deleted
        tablet.SetNodeAttr(TSetNodeAttrArgs(id).SetSize(0));
        tablet.Cleanup(rangeId);

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetMixedBlobsCount());
    }

    Y_UNIT_TEST(ShouldFailToReadCorruptedChunk)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto errors = counters->GetCounter(
            "AppCriticalEvents/BlobDecompressionError",
            true);

        const auto spoiler = SpoilCompactionBlobContent(env);

        const auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        tablet.SendReadDataRequest(handle, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            tablet.RecvReadDataResponse()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(1, errors->Val());

        // the other chunks do not depend on the corrupted one
        CheckData(tablet, handle, data, ChunkSize, 256_KB - ChunkSize);
        UNIT_ASSERT_VALUES_EQUAL(1, errors->Val());

        tablet.SendCompactionRequest(rangeId);
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            tablet.RecvCompactionResponse()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(2, errors->Val());
    }

    Y_UNIT_TEST(ShouldFailToReadBlobWithInvalidCompressionInfo)
    {
        TTestEnv env({}, MakeCompressionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto errors = counters->GetCounter(
            "AppCriticalEvents/BlobDecompressionError",
            true);

        const auto spoiler = SpoilCompactionBlobCompressionInfo(env);

        const auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        tablet.SendReadDataRequest(handle, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            tablet.RecvReadDataResponse()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(1, errors->Val());
    }
}

}   // namespace NCloud::NFileStore::NStorage
