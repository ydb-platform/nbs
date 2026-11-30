#include "tablet.h"

#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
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
}

}   // namespace NCloud::NFileStore::NStorage
