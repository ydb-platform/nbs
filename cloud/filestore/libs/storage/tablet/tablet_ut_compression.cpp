#include "tablet.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
#include <cloud/filestore/libs/storage/testlib/compaction_compressor.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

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
    const TPartialBlobId& compressedBlobId)
{
    const auto expected =
        MakeCompressionInfo(compressedBlobId.BlobSize()).ShortDebugString();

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

constexpr ui32 ChunkSize = TCompactionCompressor::ChunkSize;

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

        tablet.WriteData(handle, 16_KB, 8_KB, 'b');
        tablet.Flush();

        CheckCompressionInfo(tablet, rangeId, 2, compressedBlobId);

        // Cleanup rewrites the blocklist of the compressed blob
        handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 4_KB, 4_KB, 'c');
        tablet.Cleanup(rangeId);

        CheckCompressionInfo(tablet, rangeId, 2, compressedBlobId);

        // FlushBytes rewrites the blocklist of the compressed blob and adds a
        // raw blob
        handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 8_KB + 100, 10, 'd');
        tablet.FlushBytes();

        CheckCompressionInfo(tablet, rangeId, 3, compressedBlobId);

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

        tablet.CreateCheckpoint("checkpoint");

        // the overwritten block stays in the compressed blob for the checkpoint
        tablet.WriteData(handle, 0, 4_KB, 'b');
        tablet.Cleanup(rangeId);

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetStorageStats(tablet).GetCheckpointBlobsCount());
        CheckCompressionInfo(tablet, rangeId, 1, compressedBlobId);

        tablet.DestroyCheckpoint("checkpoint");

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetCheckpointBlobsCount());
        CheckCompressionInfo(tablet, rangeId, 1, compressedBlobId);
    }

    Y_UNIT_TEST(ShouldReadCompressedBlobs)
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

        TCompactionCompressor compressor(env);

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
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        TCompactionCompressor compressor(env);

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
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        TCompactionCompressor compressor(env);

        auto data = MakeCompressibleData(256_KB);
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        tablet.WriteData(handle, 16_KB, 8_KB, 'z');
        memset(data.begin() + 16_KB, 'z', 8_KB);
        tablet.Flush();

        // the live blocks of the compressed blob go to a raw one
        compressor.Enabled = false;
        tablet.Compaction(rangeId);

        {
            const auto blob = GetSingleBlob(tablet, rangeId);
            UNIT_ASSERT(!blob.CompressionInfo);
            UNIT_ASSERT_VALUES_EQUAL(256_KB, blob.BlobId.BlobSize());
        }

        CheckData(tablet, handle, data, 0, 256_KB);

        compressor.Enabled = true;
        tablet.Compaction(rangeId);
        UNIT_ASSERT(GetSingleBlob(tablet, rangeId).CompressionInfo);

        CheckData(tablet, handle, data, 0, 256_KB);
    }

    Y_UNIT_TEST(ShouldFlushBytesOverCompressedBlobs)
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

        TCompactionCompressor compressor(env);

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

    Y_UNIT_TEST(ShouldFailToReadCorruptedChunk)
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

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto errors = counters->GetCounter(
            "AppCriticalEvents/BlobDecompressionError",
            true);

        TCompactionCompressor compressor(env);
        compressor.Spoil = [] (TString& content, auto&) {
            // the header of the first chunk
            memset(content.begin(), 0xFF, 8);
        };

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

        compressor.Enabled = false;
        tablet.SendCompactionRequest(rangeId);
        UNIT_ASSERT_VALUES_EQUAL(
            E_IO,
            tablet.RecvCompactionResponse()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(2, errors->Val());
    }

    Y_UNIT_TEST(ShouldFailToReadBlobWithInvalidCompressionInfo)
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

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto errors = counters->GetCounter(
            "AppCriticalEvents/BlobDecompressionError",
            true);

        TCompactionCompressor compressor(env);
        compressor.Spoil = [] (TString&, auto& info) {
            // the chunks do not add up to the blob size any more
            info.MutableCompressedChunkSizes()->RemoveLast();
        };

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
