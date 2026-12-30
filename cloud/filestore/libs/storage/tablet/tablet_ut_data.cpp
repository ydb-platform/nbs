#include "tablet_schema.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/tablet/model/block.h>
#include <cloud/filestore/libs/storage/tablet/model/operation.h>
#include <cloud/filestore/libs/storage/tablet/model/profile_log_events.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/api/hive_proxy.h>
#include <cloud/storage/core/libs/features/features_config.h>

#include <library/cpp/iterator/enumerate.h>
#include <library/cpp/testing/unittest/registar.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/base/logoblob.h>
#include <contrib/ydb/core/base/tablet_pipe.h>
#include <contrib/ydb/core/testlib/basics/storage.h>

#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString GenerateValidateData(ui32 size, ui32 seed = 0)
{
    TString data(size, 0);
    for (ui32 i = 0; i < size; ++i) {
        data[i] = 'A' + ((i + seed) % ('Z' - 'A' + 1));
    }
    return data;
}

////////////////////////////////////////////////////////////////////////////////

class TTestProfileLog
    : public IProfileLog
{
public:
    TMap<ui32, TVector<TRecord>> Requests;

    void Start() override
    {}

    void Stop() override
    {}

    void Write(TRecord record) override
    {
        UNIT_ASSERT(record.Request.HasRequestType());
        Requests[record.Request.GetRequestType()].push_back(std::move(record));
    }

    void RegisterCounters(NMonitoring::TDynamicCounters& root) override
    {
        Y_UNUSED(root);
    }

    const auto* GetRecords(EFileStoreSystemRequest requestType) const
    {
        return Requests.FindPtr(static_cast<ui32>(requestType));
    }
};

}   // namespace

using namespace NKikimr;
using namespace NMonitoring;

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Data)
{
    using namespace NActors;

    using namespace NCloud::NStorage;

    TABLET_TEST(ShouldStoreFreshBytes)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, 4_KB, '0');
        tablet.WriteData(handle, 100, 10, 'a');

        TString expected;
        expected.ReserveAndResize(4_KB);
        memset(expected.begin(), '0', 4_KB);
        memset(expected.begin() + 100, 'a', 10);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.Flush();

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.WriteData(handle, 105, 10, 'b');
        memset(expected.begin() + 105, 'b', 10);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldLoadFreshBytesOnStartup)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, 4_KB, '0');
        tablet.WriteData(handle, 100, 10, 'a');
        tablet.WriteData(handle, 110, 10, 'c');
        tablet.WriteData(handle, 105, 10, 'b');

        TString expected;
        expected.ReserveAndResize(4_KB);
        memset(expected.begin(), '0', 4_KB);
        memset(expected.begin() + 100, 'a', 10);
        memset(expected.begin() + 110, 'c', 10);
        memset(expected.begin() + 105, 'b', 10);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.RebootTablet();
        tablet.RecoverSession();

        handle = CreateHandle(tablet, id);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }
    }

    TABLET_TEST(ShouldFlushFreshBytes)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // writing fresh block, then bytes
        tablet.WriteData(handle, 0, 4_KB, '0');
        tablet.WriteData(handle, 100, 10, 'a');
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 10);
        }

        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        TString expected;
        expected.ReserveAndResize(4_KB);
        memset(expected.begin(), '0', 4_KB);
        memset(expected.begin() + 100, 'a', 10);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        // Flushed blob will contain only garbage blocks and won't be added at all
        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        // writing fresh bytes, then block
        tablet.WriteData(handle, 100, 10, 'b');
        tablet.WriteData(handle, 0, 4_KB, '1');
        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        memset(expected.begin(), '1', 4_KB);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.Flush();

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        // writing fresh bytes on top of a blob
        tablet.WriteData(handle, 100, 10, 'c');
        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            // could've been 1 if FlushBytes collected all overwritten blobs,
            // but it collects only those blobs that own the most recent block
            // versions (unlike Compaction which collects everything)
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        memset(expected.begin() + 100, 'c', 10);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);

        // TODO test with intersecting fresh byte ranges
    }

    TABLET_TEST(ShouldFlushFreshBytesByLargeOffset)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // writing fresh bytes
        tablet.WriteData(handle, 13_GB + 1, 10, 'a');
        tablet.WriteData(handle, 13_GB + 5, 10, 'b');
        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        {
            TString expected = TString(1, 0) + TString(4, 'a') + TString(10, 'b');
            auto response = tablet.ReadData(handle, 13_GB, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }
    }

    TABLET_TEST(ShouldFlushFreshBytesWithPartialBlobIntersection)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const auto small = tabletConfig.BlockSize;
        const auto large = 3 * tabletConfig.BlockSize;

        // blob
        tablet.WriteData(handle, 0, large, '0');
        tablet.Flush();

        tablet.WriteData(handle, small, 10, 'a');
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 10);
        }

        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
        }

        TString expected;
        expected.ReserveAndResize(large);
        memset(expected.begin(), '0', large);
        memset(expected.begin() + small, 'a', 10);

        {
            auto response = tablet.ReadData(handle, 0, large);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldFlushFreshBytesByItemCountThreshold)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetFlushBytesItemCountThreshold(1000);
        storageConfig.SetFlushBytesByItemCountEnabled(true);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // Write 2 bytes 999 times
        for (int i = 1; i <= 999; i++) {
            tablet.WriteData(handle, i * 2, 2, 'a');
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1998, stats.GetFreshBytesCount());
            UNIT_ASSERT_VALUES_EQUAL(999, stats.GetFreshBytesItemCount());
        }

        // Write 1000th byte pair - FlushBytes should be triggered
        tablet.WriteData(handle, 2000, 2, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesItemCount());
        }
    }

    TABLET_TEST(ShouldNotTrimFreshBytesIfFlushBytesWriteBlobFails)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        tablet.InitSession("client", "session");

        auto nodeId = CreateNode(
            tablet,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, nodeId);

        // Make the file one full block long and fill it with visible base data.
        // Depending on config this may remain a fresh block or become a mixed
        // blob.
        tablet.WriteData(handle, 0, block, '0');

        // Fresh byte overlay that FlushBytes will try to merge into a full
        // block and write as a mixed blob.
        tablet.WriteData(handle, 100, 10, 'a');

        TString expected(block, '0');
        memset(&expected[100], 'a', 10);

        ui64 mixedBlobsCountBefore = 0;
        ui64 mixedBlocksCountBefore = 0;
        ui64 garbageBlocksCountBefore = 0;
        ui64 freshBlocksCountBefore = 0;

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();

            mixedBlobsCountBefore = stats.GetMixedBlobsCount();
            mixedBlocksCountBefore = stats.GetMixedBlocksCount();
            garbageBlocksCountBefore = stats.GetGarbageBlocksCount();
            freshBlocksCountBefore = stats.GetFreshBlocksCount();

            UNIT_ASSERT_VALUES_EQUAL(10, stats.GetFreshBytesCount());
        }

        ui32 rejectedPutResults = 0;
        ui32 droppedFailedWriteBlobCompleted = 0;

        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, auto& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut: {
                        auto* msg = event->template Get<TEvBlobStorage::TEvPut>();

                        // FlushBytes writes its destination blob through async
                        // blob
                        if (msg->HandleClass != NKikimrBlobStorage::AsyncBlob ||
                            msg->Id.TabletID() != tabletId ||
                            msg->Id.BlobSize() != block)
                        {
                            break;
                        }

                        auto response = std::make_unique<TEvBlobStorage::TEvPutResult>(
                            NKikimrProto::ERROR,
                            msg->Id,
                            NKikimr::TStorageStatusFlags(),
                            NKikimr::GroupIDFromBlobStorageProxyID(event->Recipient),
                            0.0f);

                        response->ErrorReason =
                            "injected FlushBytes TEvPut failure";

                        runtime.Schedule(new IEventHandle(
                            event->Sender,      // recipient: TWriteBlobActor
                            event->Recipient,   // sender: BS proxy
                            response.release(),
                            0,
                            event->Cookie
                        ), TDuration::Zero(), nodeIdx);

                        ++rejectedPutResults;

                        // Consume the original TEvPut. BlobStorage never sees it.
                        return true;
                    }

                    case TEvIndexTabletPrivate::EvWriteBlobCompleted: {
                        auto* msg = event->template Get<
                            TEvIndexTabletPrivate::TEvWriteBlobCompleted>();

                        // A failed TEvPutResult also makes TWriteBlobActor
                        // send a failed TEvWriteBlobCompleted to the tablet.
                        // The generic WriteBlobCompleted handler treats that
                        // as fatal and suicides the tablet.
                        //
                        // By dropping this notification, we emulate the case
                        // where it was reordered with TEvWriteBlobResponse,
                        // which reached the tablet before it suicided.
                        if (FAILED(msg->GetStatus())) {
                            ++droppedFailedWriteBlobCompleted;
                            return true;
                        }

                        break;
                    }
                }

                return false;
            });

        auto flushBytesResponse = tablet.AssertFlushBytesFailed();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, flushBytesResponse->GetStatus());

        UNIT_ASSERT(rejectedPutResults);

        // Let TEvFlushBytesCompleted(error) be processed by the tablet.
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT(droppedFailedWriteBlobCompleted);
        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);

        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& actual = response->Record.GetBuffer();

            // Data loss. On the buggy code this range becomes
            // "0000000000" because the fresh-byte overlay was trimmed even
            // though the destination TEvPut failed.
            UNIT_ASSERT_VALUES_EQUAL(TString(10, 'a'), actual.substr(100, 10));
            UNIT_ASSERT_VALUES_EQUAL(expected, actual);
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();

            // Failed FlushBytes must not publish a new metadata-visible blob.
            UNIT_ASSERT_VALUES_EQUAL(
                mixedBlobsCountBefore,
                stats.GetMixedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(
                mixedBlocksCountBefore,
                stats.GetMixedBlocksCount());

            UNIT_ASSERT_VALUES_EQUAL(
                garbageBlocksCountBefore,
                stats.GetGarbageBlocksCount());

            UNIT_ASSERT_VALUES_EQUAL(
                freshBlocksCountBefore,
                stats.GetFreshBlocksCount());

            // On buggy code this becomes 0 because failed FlushBytes still
            // trims the source fresh bytes.
            UNIT_ASSERT_VALUES_EQUAL(10, stats.GetFreshBytesCount());
        }

        tablet.FlushBytes();

        // Check again, just in case.
        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& actual = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, actual);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldNotTrimFreshBytesIfFlushBytesReadBlobFails)
    {
        const auto block = tabletConfig.BlockSize;
        const auto rangeSize = 3 * block;

        TTestEnv env(testEnvConfig);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        tablet.InitSession("client", "session");

        auto nodeId = CreateNode(
            tablet,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, nodeId);

        // Force base data into a real blob. Later FlushBytes will need to read
        // this blob before applying the fresh-byte overlay.
        tablet.WriteData(handle, 0, rangeSize, '0');
        tablet.Flush();

        // Fresh-byte overlay on top of the middle block.
        tablet.WriteData(handle, block + 100, 10, 'a');

        TString expected(rangeSize, '0');
        memset(expected.begin() + block + 100, 'a', 10);

        ui64 mixedBlobsCountBefore = 0;
        ui64 mixedBlocksCountBefore = 0;
        ui64 garbageBlocksCountBefore = 0;
        ui64 freshBlocksCountBefore = 0;

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();

            mixedBlobsCountBefore = stats.GetMixedBlobsCount();
            mixedBlocksCountBefore = stats.GetMixedBlocksCount();
            garbageBlocksCountBefore = stats.GetGarbageBlocksCount();
            freshBlocksCountBefore = stats.GetFreshBlocksCount();

            UNIT_ASSERT_VALUES_EQUAL(1, mixedBlobsCountBefore);
            UNIT_ASSERT_VALUES_EQUAL(3, mixedBlocksCountBefore);
            UNIT_ASSERT_VALUES_EQUAL(0, garbageBlocksCountBefore);
            UNIT_ASSERT_VALUES_EQUAL(0, freshBlocksCountBefore);
            UNIT_ASSERT_VALUES_EQUAL(10, stats.GetFreshBytesCount());
        }

        ui32 rewrittenGetResults = 0;

        env.GetRuntime().SetEventFilter(
            [&] (auto&, auto& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvGetResult: {
                        auto* msg = event->template Get<
                            TEvBlobStorage::TEvGetResult>();

                        // Rewrite the real BlobStorage response into a failed read.
                        // TReadBlobActor checks this top-level Status before it
                        // consumes msg->Responses[i].Buffer.
                        msg->Status = NKikimrProto::ERROR;
                        msg->ErrorReason =
                            "injected FlushBytes TEvGetResult failure";

                        ++rewrittenGetResults;
                        break;
                    }
                }

                return false;
            });

        auto flushBytesResponse = tablet.AssertFlushBytesFailed();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, flushBytesResponse->GetStatus());

        UNIT_ASSERT(rewrittenGetResults);

        // Let TEvReadBlobCompleted and TEvFlushBytesCompleted(error) be processed.
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);

        {
            auto response = tablet.ReadData(handle, 0, rangeSize);
            const auto& actual = response->Record.GetBuffer();

            // Data loss. On buggy code this becomes "0000000000",
            // because the fresh byte overlay was trimmed after failed FlushBytes.
            UNIT_ASSERT_VALUES_EQUAL(
                TString(10, 'a'),
                actual.substr(block + 100, 10));

            UNIT_ASSERT_VALUES_EQUAL(expected, actual);
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();

            UNIT_ASSERT_VALUES_EQUAL(
                mixedBlobsCountBefore,
                stats.GetMixedBlobsCount());

            UNIT_ASSERT_VALUES_EQUAL(
                mixedBlocksCountBefore,
                stats.GetMixedBlocksCount());

            UNIT_ASSERT_VALUES_EQUAL(
                garbageBlocksCountBefore,
                stats.GetGarbageBlocksCount());

            UNIT_ASSERT_VALUES_EQUAL(
                freshBlocksCountBefore,
                stats.GetFreshBlocksCount());

            // Buggy code trims these bytes even though FlushBytes failed at
            // ReadBlob.
            UNIT_ASSERT_VALUES_EQUAL(10, stats.GetFreshBytesCount());
        }

        tablet.FlushBytes();

        // Check again, just in case.
        {
            auto response = tablet.ReadData(handle, 0, rangeSize);
            const auto& actual = response->Record.GetBuffer();

            UNIT_ASSERT_VALUES_EQUAL(expected, actual);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldUpdateTimestampsUponFreshWrite)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        // single-block writes should go to fresh blocks for all block sizes
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 oldTime = 1;
        const auto resetTimes = TSetNodeAttrArgs(id)
            .SetMTime(oldTime)
            .SetCTime(oldTime);

        // in-place overwrite: both mtime and ctime change
        tablet.SetNodeAttr(TSetNodeAttrArgs(id).SetSize(block));
        tablet.SetNodeAttr(resetTimes);
        tablet.WriteData(handle, 0, block, 'a');

        auto response = tablet.GetStorageStats();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(1, stats.GetFreshBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());

        auto attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(block, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);

        // the file grows: both mtime and ctime change
        tablet.SetNodeAttr(resetTimes);
        tablet.WriteData(handle, block, block, 'b');

        attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(2 * block, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);
    }

    TABLET_TEST(ShouldUpdateTimestampsUponBlobWrite)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const auto size = 4 * block;
        const ui64 oldTime = 1;
        const auto resetTimes = TSetNodeAttrArgs(id)
            .SetMTime(oldTime)
            .SetCTime(oldTime);

        // in-place overwrite: both mtime and ctime change
        tablet.SetNodeAttr(TSetNodeAttrArgs(id).SetSize(size));
        tablet.SetNodeAttr(resetTimes);
        tablet.WriteData(handle, 0, size, 'a');

        auto response = tablet.GetStorageStats();
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());

        auto attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(size, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);

        // the file grows: both mtime and ctime change
        tablet.SetNodeAttr(resetTimes);
        tablet.WriteData(handle, size, size, 'b');

        attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(2 * size, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);
    }

    TABLET_TEST(ShouldUpdateTimestampsUponAddData)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto addData = [&](ui64 offset)
        {
            auto gbi =
                tablet.GenerateBlobIds(id, handle, offset, block)->Record;
            UNIT_ASSERT_VALUES_EQUAL(1, gbi.BlobsSize());
            const auto blobId =
                LogoBlobIDFromLogoBlobID(gbi.GetBlobs(0).GetBlobId());

            auto evPut = std::make_unique<TEvBlobStorage::TEvPut>(
                blobId,
                TString(block, 'a'),
                TInstant::Max(),
                NKikimrBlobStorage::UserData);
            const auto proxy =
                MakeBlobStorageProxyID(gbi.GetBlobs(0).GetBSGroupId());
            env.GetRuntime().Send(CreateEventForBSProxy(
                env.GetRuntime().AllocateEdgeActor(proxy.NodeId()),
                proxy,
                evPut.release(),
                blobId.Cookie()));

            tablet.AddData(
                id,
                handle,
                offset,
                block,
                TVector<NKikimr::TLogoBlobID>({blobId}),
                gbi.GetCommitId());
        };

        const ui64 oldTime = 1;
        const auto resetTimes = TSetNodeAttrArgs(id)
            .SetMTime(oldTime)
            .SetCTime(oldTime);

        // in-place overwrite: both mtime and ctime change
        tablet.SetNodeAttr(TSetNodeAttrArgs(id).SetSize(block));
        tablet.SetNodeAttr(resetTimes);
        addData(0);

        auto attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(block, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);

        // the file grows: both mtime and ctime change
        tablet.SetNodeAttr(resetTimes);
        addData(block);

        attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(2 * block, attrs.GetSize());
        UNIT_ASSERT_GT(attrs.GetMTime(), oldTime);
        UNIT_ASSERT_GT(attrs.GetCTime(), oldTime);
    }

    TABLET_TEST(ShouldAcceptLargeUnalignedWrites)
    {
        const auto rangeSize = 4 * tabletConfig.BlockSize;
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, rangeSize, '0');            // merged
        tablet.WriteData(handle, 2 * block, block, '1');        // fresh
        tablet.WriteData(handle, 1_KB, 1_KB + 2 * block, 'a');  // large unaligned write

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), block + 1_KB);
        }

        TString expected;
        expected.ReserveAndResize(rangeSize);
        memset(expected.begin(), '0', rangeSize);
        memset(expected.begin() + 2 * block, '1', block);
        memset(expected.begin() + 1_KB, 'a', 1_KB + 2 * block);

        {
            auto response = tablet.ReadData(handle, 0, rangeSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.Flush();

        {
            auto response = tablet.ReadData(handle, 0, rangeSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.FlushBytes();

        {
            auto response = tablet.ReadData(handle, 0, rangeSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldStoreFreshBlocks)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');

        {
            auto response = tablet.ReadData(handle, 0, tabletConfig.BlockSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, tabletConfig.BlockSize, 'a');
        }

        tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'b');

        {
            auto response = tablet.ReadData(handle, 0, tabletConfig.BlockSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, tabletConfig.BlockSize, 'b');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldWriteBlobOnFlush)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1_GB);  // no direct blob writes

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');
        tablet.WriteData(
            handle,
            tabletConfig.BlockSize,
            tabletConfig.BlockSize,
            'b');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
        }

        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        {
            auto response = tablet.ReadData(handle, 0, tabletConfig.BlockSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, tabletConfig.BlockSize, 'a');
        }

        {
            auto response = tablet.ReadData(
                handle,
                tabletConfig.BlockSize,
                tabletConfig.BlockSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, tabletConfig.BlockSize, 'b');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldWriteBlobForLargeWrite)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        const auto sz = 256_KB;

        tablet.WriteData(handle, 0, sz, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlocksCount(),
                sz / tabletConfig.BlockSize);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        {
            auto response = tablet.ReadData(handle, 0, sz);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, sz, 'a');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldRemoveDeletionMarkersOnCleanup)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1_GB);  // no direct blob writes

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, block, block, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 2);
        }

        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 2);
        }

        tablet.WriteData(handle, 0, block, 'b');
        tablet.WriteData(handle, block, block, 'b');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 4);
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Cleanup(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
        }

        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'b');
        }

        {
            auto response = tablet.ReadData(handle, block, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'b');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldUpdateCompactionMapUponCleanup)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, 4 * block, 'a');

        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 1);
        }

        tablet.WriteData(handle, 0_KB, 4 * block, 'b');
        tablet.Flush();

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 8);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 1);
        }

        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 12);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 1);
        }

        // cleanup could start before compaction, then if
        // there are no live blobs left after applying markers
        // it should also update compaction range map
        tablet.Cleanup(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 0);
        }
    }

    TABLET_TEST(ShouldHandleMultipleBlobsInRangeAndUpdateCompactionMap)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        const auto sz = tabletConfig.BlockSize * 8;

        tablet.WriteData(handle, 0, sz, 'a');
        tablet.WriteData(handle, sz, sz, 'b');
        tablet.WriteData(handle, 2 * sz, sz, 'c');
        tablet.WriteData(handle, 3 * sz, sz, 'd');
        tablet.WriteData(handle, 4 * sz, sz, 'e');

        // needed for small block sizes
        tablet.Flush();

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlobsCount(),
                ceil(5. * sz / 4_MB));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 1);
        }

        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);

        // cleanup could start before compaction, then if
        // there are no live blobs left after applying markers
        // it should also update compaction range map
        tablet.Cleanup(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 0);
        }
    }

    TABLET_TEST(ShouldRewriteBlobsOnCompaction)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        tablet.WriteData(handle, block, block, 'b');
        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'a');
        }

        {
            auto response = tablet.ReadData(handle, block, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'b');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldHandleErasedRangeDuringCompaction)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');
        tablet.Flush();

        const ui32 rangeId = GetMixedRangeIndex(id, 0);

        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
        }
    }

    TABLET_TEST(ShouldAddGarbageBlobsForRewrittenBlobs)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetFlushThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();
        tablet.GenerateCommitId();
        tablet.CollectGarbage();

        ui32 rangeId = GetMixedRangeIndex(id, 0);

        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.Cleanup(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), block);
        }

        id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();
        tablet.GenerateCommitId();
        tablet.CollectGarbage();

        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            // still 1 block - Compaction doesn't move unneeded blocks to its
            // dst blobs
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), block);
        }

        id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block * 3 / 4, 'a');

        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
            // GarbageQueueSize remains the same since FlushBytes doesn't
            // generate any new blobs after UnlinkNode (leads to Truncate to
            // zero size)
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), block);
        }

        tablet.CollectGarbage();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 0);
        }
    }

    TABLET_TEST(ShouldCollectGarbage)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        tablet.WriteData(handle, 0, block, 'b');
        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 2 * block);   // new: 2, garbage: 0
        }

        tablet.GenerateCommitId();
        tablet.CollectGarbage();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 0);   // new: 0, garbage: 0
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetGarbageQueueSize(),
                1 * block + 2 * block
            );  // new: 1 (x block), garbage: 2 (x block)
        }

        tablet.GenerateCommitId();
        tablet.CollectGarbage();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 0);   // new: 0, garbage: 0
        }

        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'b');
        }

        tablet.WriteData(handle, 0, block, 'c');
        tablet.Flush();
        tablet.Compaction(rangeId);

        tablet.CollectGarbage();

        {
            // default collect garbage should not consider the result of the last compaction
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 1 * block);   // new: 1, garbage: 0
        }

        // create a new node to trigger the generation of a new commitId
        id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        handle = CreateHandle(tablet, id);

        tablet.CollectGarbage();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 0);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldFlushAfterEmptyFlush)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto response = tablet.FlushBytes();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_FALSE,
            response->Error.GetCode(),
            response->Error.GetMessage());

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 1, block, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), block - 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
        }

        response = tablet.FlushBytes();
        UNIT_ASSERT(response->Error.GetCode() == S_OK);
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
        }
    }

    TABLET_TEST(ShouldReadEmptyFile)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        auto buffer = ReadData(tablet, handle, block);
        UNIT_ASSERT_VALUES_EQUAL(buffer.size(), 0);

        buffer = ReadData(tablet, handle, block, block);
        UNIT_ASSERT_VALUES_EQUAL(buffer.size(), 0);
    }

    TABLET_TEST(ShouldUpdateFileSizeOnWrite)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.BlockCount = GetDefaultMaxFileBlocks() * 2;
        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const auto huge = env.GetStorageConfig()->GetWriteBlobThreshold()
            + block;

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, 1, '1');
        UNIT_ASSERT_VALUES_EQUAL(GetNodeAttrs(tablet, id).GetSize(), 1);

        tablet.WriteData(handle, 1, 1023, '2');
        UNIT_ASSERT_VALUES_EQUAL(GetNodeAttrs(tablet, id).GetSize(), 1024);

        tablet.WriteData(handle, 0, huge, '3');
        UNIT_ASSERT_VALUES_EQUAL(GetNodeAttrs(tablet, id).GetSize(), huge);

        tablet.WriteData(handle, 1_KB, 1_KB, '4');
        UNIT_ASSERT_VALUES_EQUAL(GetNodeAttrs(tablet, id).GetSize(), huge);

        tablet.WriteData(
            handle,
            (GetDefaultMaxFileBlocks() - 1) * block,
            block,
            '5');
        UNIT_ASSERT_VALUES_EQUAL(
            GetNodeAttrs(tablet, id).GetSize(),
            GetDefaultMaxFileBlocks() * block);

        tablet.AssertWriteDataFailed(
            handle,
            GetDefaultMaxFileBlocks() * block,
            1_KB,
            '6');
        UNIT_ASSERT_VALUES_EQUAL(
            GetNodeAttrs(tablet, id).GetSize(),
            GetDefaultMaxFileBlocks() * block);
    }

    TABLET_TEST(ShouldTrackUsedBlocks)
    {
        constexpr ui64 maxBlocks = 256;
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.BlockCount = maxBlocks;

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const auto huge = env.GetStorageConfig()->GetWriteBlobThreshold()
            + block;

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, 1, '1');
        UNIT_ASSERT_VALUES_EQUAL(
            GetStorageStats(tablet).GetUsedBlocksCount(),
            1u);

        tablet.WriteData(handle, 1, 1023, '2');
        UNIT_ASSERT_VALUES_EQUAL(
            GetStorageStats(tablet).GetUsedBlocksCount(),
            1u);

        tablet.WriteData(handle, 0, huge, '3');
        UNIT_ASSERT_VALUES_EQUAL(
            GetStorageStats(tablet).GetUsedBlocksCount(),
            huge / block);

        tablet.WriteData(handle, 0, maxBlocks * block, '4');
        UNIT_ASSERT_VALUES_EQUAL(
            GetStorageStats(tablet).GetUsedBlocksCount(),
            maxBlocks);

        auto response = tablet.AssertWriteDataFailed(
            handle,
            maxBlocks * block,
            block,
            '5');
        auto error = response->GetError();
        UNIT_ASSERT_VALUES_EQUAL(
            STATUS_FROM_CODE(error.GetCode()),
            static_cast<ui32>(NProto::E_FS_NOSPC));

        tablet.UnlinkNode(RootNodeId, "test1", false);
        UNIT_ASSERT_VALUES_EQUAL(
            GetStorageStats(tablet).GetUsedBlocksCount(),
            maxBlocks);

        tablet.DestroyHandle(handle);
        UNIT_ASSERT_VALUES_EQUAL(
            GetStorageStats(tablet).GetUsedBlocksCount(),
            0u);
    }

    TABLET_TEST(ShouldUpSizeFiles)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 1_KB, 1_KB, '1');
        UNIT_ASSERT_VALUES_EQUAL(GetNodeAttrs(tablet, id).GetSize(), 2_KB);

        auto buffer = ReadData(tablet, handle, 4 * block, 0);
        UNIT_ASSERT_VALUES_EQUAL(buffer.size(), 2_KB);
        auto expected = TString(1_KB, 0) + TString(1_KB, '1');
        UNIT_ASSERT_VALUES_EQUAL(buffer, expected);

        tablet.WriteData(handle, block + 1_KB, 1_KB, '2');
        UNIT_ASSERT_VALUES_EQUAL(
            GetNodeAttrs(tablet, id).GetSize(),
            block + 2_KB);

        buffer = ReadData(tablet, handle, block, block);
        UNIT_ASSERT_VALUES_EQUAL(buffer.size(), 2_KB);
        expected = TString(1_KB, 0) + TString(1_KB, '2');
        UNIT_ASSERT_VALUES_EQUAL(buffer, expected);
    }

    TABLET_TEST(ShouldReadFromBlobsAndBlocksAtTheSameTime)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();
        tablet.WriteData(handle, block, block, 'b');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        TString expected;
        expected.ReserveAndResize(2 * block);
        memset(expected.begin(), 'a', block);
        memset(expected.begin() + block, 'b', block);

        {
            auto response = tablet.ReadData(handle, 0, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_16K(ShouldAutomaticallyRunCompaction)
    {
        const auto block = tabletConfig.BlockSize;
        const auto threshold = 8 * DefaultBlockSize / block;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(threshold);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // blob 0
        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        // blob 1
        tablet.WriteData(handle, block, block, 'b');
        tablet.Flush();

        // blob 2
        tablet.WriteData(handle, 0, 2 * block, 'c');

        // blob 3
        tablet.WriteData(handle, 0, 2 * block, 'd');

        // blob 4
        tablet.WriteData(handle, 0, 2 * block, 'e');

        // blob 5
        tablet.WriteData(handle, 0, 2 * block, 'f');

        // blob 6
        tablet.WriteData(handle, 0, 2 * block, 'g');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 7);
        }

        // blob 7
        tablet.WriteData(handle, 2 * block, 2 * block, 'h');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        {
            auto response = tablet.ReadData(handle, 0, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 2 * block, 'g');
        }

        {
            auto response = tablet.ReadData(handle, 2 * block, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 2 * block, 'h');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_4K_ONLY(ShouldAutomaticallyRunCompactionDueToCompactionThresholdAverage)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetCompactionThresholdAverage(2);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // allocating 4 compaction ranges
        TSetNodeAttrArgs args(id);
        args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        args.SetSize(1_MB);
        tablet.SetNodeAttr(args);

        // 3 blobs in 3 different ranges
        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 256_KB, block, 'a');
        tablet.WriteData(handle, 512_KB, block, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1_MB / block, stats.GetUsedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetUsedCompactionRanges());
            // GroupSize (64) * ranges needed for our file (1_MB / 256_KB)
            UNIT_ASSERT_VALUES_EQUAL(256, stats.GetAllocatedCompactionRanges());
        }

        // 3 more blobs in 3 different ranges
        tablet.WriteData(handle, block, block, 'b');
        tablet.WriteData(handle, 256_KB + block, block, 'b');
        tablet.WriteData(handle, 512_KB + block, block, 'b');

        // average CompactionScore per used range became 2 => Compaction
        // should've been triggered for one of the ranges and should've
        // decreased its blob count from 2 to 1 => we should have 5 blobs
        // now
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(5, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(6, stats.GetMixedBlocksCount());
        }

        TString expected(1_MB, 0);
        memset(expected.begin(), 'a', block);
        memset(expected.begin() + block, 'b', block);
        memset(expected.begin() + 256_KB, 'a', block);
        memset(expected.begin() + 256_KB + block, 'b', block);
        memset(expected.begin() + 512_KB, 'a', block);
        memset(expected.begin() + 512_KB + block, 'b', block);

        {
            auto response = tablet.ReadData(handle, 0, 1_MB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_4K_ONLY(ShouldAutomaticallyRunCompactionDueToGarbageCompactionThresholdAverage)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(20);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // allocating 4 compaction ranges
        TSetNodeAttrArgs args(id);
        args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        args.SetSize(1_MB);
        tablet.SetNodeAttr(args);

        // 768_KB in 3 different ranges
        tablet.WriteData(handle, 0, 256_KB, 'a');
        tablet.WriteData(handle, 256_KB, 256_KB, 'a');
        tablet.WriteData(handle, 512_KB, 256_KB, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(768_KB / block, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1_MB / block, stats.GetUsedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetUsedCompactionRanges());
            // GroupSize (64) * ranges needed for our file (1_MB / 256_KB)
            UNIT_ASSERT_VALUES_EQUAL(256, stats.GetAllocatedCompactionRanges());
        }

        // Write 228_KB in the first range and 232_KB in the second range
        tablet.WriteData(handle, 0, 76_KB, 'b');
        tablet.WriteData(handle, 76_KB, 76_KB, 'b');
        tablet.WriteData(handle, 152_KB, 76_KB, 'b');
        tablet.WriteData(handle, 256_KB, 116_KB, 'b');
        tablet.WriteData(handle, 260_KB, 116_KB, 'b');

        // Cleanup the deletion markers and mark the blocks as garbage
        tablet.Cleanup(GetMixedRangeIndex(id, 0));
        tablet.Cleanup(GetMixedRangeIndex(id, BlockGroupSize));
        tablet.Cleanup(GetMixedRangeIndex(id, BlockGroupSize * 2));

        // Garbage fraction is 1228_KB / 1024_KB < 1.2 => Compaction
        // shouldn't have been triggered
        {
            auto response = tablet.GetStorageStats(3);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(8, stats.GetMixedBlobsCount());
            // now we have 1228_KB of data
            UNIT_ASSERT_VALUES_EQUAL(
                1228_KB / block,
                stats.GetMixedBlocksCount());
            // 115 garbage blocks
            UNIT_ASSERT_VALUES_EQUAL(115, stats.GetGarbageBlocksCount());
            // 1228_KB new (written by user)
            UNIT_ASSERT_VALUES_EQUAL(1228_KB, stats.GetGarbageQueueSize());

            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetUsedCompactionRanges());
            UNIT_ASSERT_VALUES_EQUAL(
                256,
                stats.GetAllocatedCompactionRanges());
            UNIT_ASSERT_VALUES_EQUAL(3, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944064 b=4 d=0 g=57",
                CompactionRangeToString(stats.GetCompactionRangeStats(0)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944065 b=3 d=0 g=58",
                CompactionRangeToString(stats.GetCompactionRangeStats(1)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944066 b=1 d=0 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(2)));
        }

        // Write 4_KB more data in the third range
        tablet.WriteData(handle, 512_KB, 4_KB, 'b');
        tablet.Cleanup(GetMixedRangeIndex(id, BlockGroupSize * 2));

        // Garbage fraction became 1232_KB / 1024_KB > 1.2 => Compaction
        // should've been triggered for the range with the highest amount
        // of garbage blocks [256, 512_KB), the number of blobs in this range
        // should've been decreased from 3 to 1, and the number of bytes
        // from 356_KB to 256_KB
        {
            auto response = tablet.GetStorageStats(3);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(7, stats.GetMixedBlobsCount());
            // now we have 1000_KB of data
            UNIT_ASSERT_VALUES_EQUAL(
                1000_KB / block,
                stats.GetMixedBlocksCount());
            // 57 garbage blocks in the first range and 1 in the third
            UNIT_ASSERT_VALUES_EQUAL(58, stats.GetGarbageBlocksCount());
            // 1228_KB previous
            // 4_KB new (written by user)
            // 256_KB new (rewritten by Compaction)
            // 488_KB garbage (marked after Compaction)
            UNIT_ASSERT_VALUES_EQUAL(1976_KB, stats.GetGarbageQueueSize());

            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetUsedCompactionRanges());
            UNIT_ASSERT_VALUES_EQUAL(
                256,
                stats.GetAllocatedCompactionRanges());
            // only two ranges are returned since other one is marked with the
            // 'compacted' flag and thus skipped during top ranges gathering
            UNIT_ASSERT_VALUES_EQUAL(2, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944064 b=4 d=0 g=57",
                CompactionRangeToString(stats.GetCompactionRangeStats(0)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944066 b=2 d=0 g=1",
                CompactionRangeToString(stats.GetCompactionRangeStats(1)));
        }

        // Writing more data to trigger garbage-based compaction once again
        // Need to write 232_KB of data in total

        // [0, 256_KB) will contain 64_KB more garbage
        tablet.WriteData(handle, 0, 64_KB, 'c');

        // [256_KB, 512_KB) will contain more blobs
        const ui64 bytesInSecondRange = 168_KB;
        for (ui64 off = 0; off < bytesInSecondRange; off += 4_KB) {
            tablet.WriteData(handle, 256_KB + off, 4_KB, 'c');
        }

        tablet.Cleanup(GetMixedRangeIndex(id, 0));
        tablet.Cleanup(GetMixedRangeIndex(id, BlockGroupSize));

        // Garbage fraction became 1232_KB / 1024_KB > 1.2 => Compaction
        // should've been triggered for the range [0, 256_KB) and should've
        // decreased its blob count to 1
        // Byte count in that range should've been decreased to 256_KB
        {
            auto response = tablet.GetStorageStats(3);
            const auto& stats = response->Record.GetStats();
            // a lot of blobs are stored in the range [256_KB, 512_KB)
            UNIT_ASSERT_VALUES_EQUAL(46, stats.GetMixedBlobsCount());
            // now we have 768_KB + bytesInSecondRange + 8_KB of data
            UNIT_ASSERT_VALUES_EQUAL(
                (768_KB + bytesInSecondRange + 4_KB) / block,
                stats.GetMixedBlocksCount());
            // 42 garbage blocks in the second range and 1 in the third
            UNIT_ASSERT_VALUES_EQUAL(43, stats.GetGarbageBlocksCount());
            // calculating GarbageQueueSize and comparing it to some expected
            // value once again isn't really needed for this test

            UNIT_ASSERT_VALUES_EQUAL(3, stats.GetUsedCompactionRanges());
            UNIT_ASSERT_VALUES_EQUAL(
                256,
                stats.GetAllocatedCompactionRanges());

            UNIT_ASSERT_VALUES_EQUAL(3, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944065 b=43 d=0 g=42",
                CompactionRangeToString(stats.GetCompactionRangeStats(0)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944066 b=2 d=0 g=1",
                CompactionRangeToString(stats.GetCompactionRangeStats(1)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944064 b=1 d=0 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(2)));
        }

        TString expected(1_MB, 0);
        memset(expected.begin(), 'a', 768_KB);
        memset(expected.begin(), 'b', 228_KB);
        memset(expected.begin() + 256_KB, 'b', 120_KB);
        memset(expected.begin() + 512_KB, 'b', 4_KB);
        memset(expected.begin(), 'c', 64_KB);
        memset(expected.begin() + 256_KB, 'c', bytesInSecondRange);

        {
            auto response = tablet.ReadData(handle, 0, 1_MB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldAutomaticallyRunCleanup)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(8);
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // deletion 0
        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        // deletion 1
        tablet.WriteData(handle, block, block, 'b');

        // deletion 2
        tablet.WriteData(handle, 0, 2 * block, 'c');

        // deletion 3
        tablet.WriteData(handle, 0, 2 * block, 'd');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 6);
        }

        // deletion 4
        tablet.WriteData(handle, 2 * block, 2 * block, 'e');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
        }

        {
            auto response = tablet.ReadData(handle, 0, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 2 * block, 'd');
        }

        {
            auto response = tablet.ReadData(handle, 2 * block, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 2 * block, 'e');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_4K_ONLY(ShouldAutomaticallyRunCleanupDueToCleanupThresholdAverage)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCleanupEnabled(true);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetCleanupThresholdAverage(3);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // allocating 4 compaction ranges
        TSetNodeAttrArgs args(id);
        args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        args.SetSize(1_MB);
        tablet.SetNodeAttr(args);

        tablet.WriteData(handle, 0, 2 * block, 'a');
        tablet.WriteData(handle, 256_KB, 3 * block, 'b');
        tablet.WriteData(handle, 512_KB, 3 * block, 'c');
        tablet.WriteData(handle, 768_KB, 3 * block, 'd');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 11);
        }

        // Cleanup should've been triggered when the number of deletion markers
        // hits 12 (an average of 3 markers per range)
        tablet.WriteData(handle, 2 * block, 2 * block, 'e');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 5);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 9);
        }

        {
            auto response = tablet.ReadData(handle, 0, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 2 * block, 'a');
        }

        {
            auto response = tablet.ReadData(handle, 2 * block, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 2 * block, 'e');
        }

        {
            auto response = tablet.ReadData(handle, 256_KB, 3 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 3 * block, 'b');
        }

        {
            auto response = tablet.ReadData(handle, 512_KB, 3 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 3 * block, 'c');
        }

        {
            auto response = tablet.ReadData(handle, 768_KB, 3 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, 3 * block, 'd');
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldAutomaticallyRunCollectGarbage)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(2 * block);
        storageConfig.SetCollectGarbageThreshold(6 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // flushed blob
        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, block, block, 'b');
        tablet.Flush();

        // directly written blob
        tablet.WriteData(handle, 0, 3 * block, 'c');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            // 20_KB of new blobs
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 5 * block);
        }

        // triggering automatic garbage collection
        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            // last flushed blob remains since Flush acquires a collect
            // barrier
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), block);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldCorrectlyHandleConcurrentCompactionAndMergedBlobWrite)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        TAutoPtr<IEventHandle> readBlob;
        bool intercept = true;

        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                if (intercept) {
                    switch (event->GetTypeRewrite()) {
                        case TEvIndexTabletPrivate::EvReadBlobRequest: {
                            if (!readBlob) {
                                readBlob = event.Release();
                                return TTestActorRuntime::EEventAction::DROP;
                            }
                        }
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.SendCompactionRequest(rangeId);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(readBlob);

        tablet.WriteData(handle, 0, block, 'b');

        // writing some other data elsewhere to increment commit id
        tablet.WriteData(handle, 1_MB, block, 'c');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 3);
        }

        env.GetRuntime().Send(readBlob.Release(), 1 /* node index */);

        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 2);
        }

        intercept = false;

        TString expected;
        expected.ReserveAndResize(block);
        memset(expected.begin(), 'b', block);

        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldReadFromFreshAndBlobsCorrectly)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(1_GB);
        storageConfig.SetFlushThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        const auto freshBlockCount = 2;

        TString expected;
        expected.ReserveAndResize(block * freshBlockCount);

        for (ui32 i = 0; i < freshBlockCount; ++i) {
            for (ui32 j = 0; j < i + 1; ++j) {
                tablet.WriteData(handle, block * i, block, 'a' + j);
                memset(expected.begin() + block * i, 'a' + j, block);
            }
        }

        {
            auto response = tablet.ReadData(handle, 0, block * freshBlockCount);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.Flush();

        {
            auto response = tablet.ReadData(handle, 0, block * freshBlockCount);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.WriteData(handle, 0, block, 'e');
        memset(expected.begin(), 'e', block);

        {
            auto response = tablet.ReadData(handle, 0, block * freshBlockCount);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.Flush();

        {
            auto response = tablet.ReadData(handle, 0, block * freshBlockCount);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldNotWriteToYellowGroups)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetWriteBlobThreshold(4 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.ChannelCount = 4;
        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // writing some data so that our Compaction/Flush/FlushBytes requests
        // don't turn into no-ops

        tablet.WriteData(handle, 0, 4 * block, 'a'); // merged blob
        tablet.WriteData(handle, 0, block, 'a');     // fresh
        tablet.WriteData(handle, 4 * block + 100, block * 3 / 4, 'a'); // fresh bytes

        ui64 reassignedTabletId = 0;
        TVector<ui32> channels;

        // intercepting EvPutResult and setting yellow flag

        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    using namespace NKikimr;

                    case TEvBlobStorage::EvPutResult: {
                        auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                        const auto validFlag = NKikimrBlobStorage::StatusIsValid;
                        const auto yellowFlag = NKikimrBlobStorage::StatusDiskSpaceLightYellowMove |
                            NKikimrBlobStorage::StatusDiskSpaceYellowStop;
                        const_cast<TStorageStatusFlags&>(msg->StatusFlags).Merge(
                            ui32(validFlag) | ui32(yellowFlag));

                        break;
                    }

                    case TEvHiveProxy::EvReassignTabletRequest: {
                        auto* msg = event->Get<TEvHiveProxy::TEvReassignTabletRequest>();
                        reassignedTabletId = msg->TabletId;
                        channels = msg->Channels;

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // checking that the request upon which we receive yellow flag
        // actually succeeds

        tablet.SendWriteDataRequest(handle, 0, 4 * block, 'b');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        TString expected;
        expected.ReserveAndResize(4 * block);
        memset(expected.begin(), 'b', 4 * block);

        // checking that we can read what we have just written

        {
            auto response = tablet.ReadData(handle, 0, 4 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        // checking that a reassign request has been sent

        UNIT_ASSERT_VALUES_EQUAL(tabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(1, channels.size());
        UNIT_ASSERT_VALUES_EQUAL(3, channels.front());

        reassignedTabletId = 0;
        channels.clear();

        // checking that all requests that attempt to write data will fail

        tablet.SendWriteDataRequest(handle, 0, 4 * block, 'c');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_FS_OUT_OF_SPACE, response->GetStatus());
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.SendCompactionRequest(rangeId);
        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_FS_OUT_OF_SPACE, response->GetStatus());
        }

        tablet.SendFlushRequest();
        {
            auto response = tablet.RecvFlushResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_FS_OUT_OF_SPACE, response->GetStatus());
        }

        tablet.SendFlushBytesRequest();
        {
            auto response = tablet.RecvFlushBytesResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_FS_OUT_OF_SPACE, response->GetStatus());
        }

        // checking that our data can be read

        {
            auto response = tablet.ReadData(handle, 0, 4 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        // checking that another reassign request has not been sent

        UNIT_ASSERT_VALUES_EQUAL(0, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(0, channels.size());

        // checking that another reassign request is sent after 1min delay

        env.GetRuntime().AdvanceCurrentTime(TDuration::Minutes(1));

        tablet.SendWriteDataRequest(handle, 0, 4 * block, 'c');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_FS_OUT_OF_SPACE, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(tabletId, reassignedTabletId);
        UNIT_ASSERT_VALUES_EQUAL(1, channels.size());
        UNIT_ASSERT_VALUES_EQUAL(3, channels.front());

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        TTestRegistryVisitor visitor;
        // clang-format off
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"sensor", "ReassignCount"}, {"filesystem", "test"}}, 2},
            {{{"sensor", "WritableChannelCount"}, {"filesystem", "test"}}, 3},
            {{{"sensor", "UnwritableChannelCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "ChannelsToMoveCount"}, {"filesystem", "test"}}, 1},
            // failed compaction should not leak the mixed range
            {{{"sensor", "MixedIndexLoadedRanges"}, {"filesystem", "test"}}, 0},
        });
        // clang-format on

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldNotWriteBeyondMaxUsedDataChannelCount)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetWriteBlobThreshold(4 * block);
        storageConfig.SetMaxUsedDataChannelCount(3);

        TTestEnv env(testEnvConfig, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.ChannelCount = 10;
        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        TVector<ui32> channels;

        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                using namespace NKikimr;

                case TEvBlobStorage::EvPut: {
                    auto* msg = event->template Get<TEvBlobStorage::TEvPut>();
                    if (msg->Id.Channel() > 2) {
                        channels.push_back(msg->Id.Channel());
                    }

                    break;
                }
            }

            return false;
        });

        for (ui32 i = 0; i < 10; ++i) {
            tablet.WriteData(handle, 0, 4 * block, 'a');
        }

        UNIT_ASSERT_VALUES_EQUAL(10, channels.size());

        for (const ui32 c: channels) {
            UNIT_ASSERT_LT(c, 6);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldProperlyReadBlobsWithHoles)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 2 * block, block, 'b');

        tablet.Flush();

        TString expected;
        expected.ReserveAndResize(3 * block);
        memset(expected.begin(), 'a', block);
        memset(expected.begin() + block, 0, block);
        memset(expected.begin() + 2 * block, 'b', block);

        {
            auto response = tablet.ReadData(handle, 0, 3 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldNotDeleteBlobsMarkedAsGarbageByUncommittedTransactions)
    {
        using namespace NKikimr;

        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // forcing hard gc to make sure that our next gc is soft
        TVector<TPartialBlobId> blobIds;

        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut: {
                        auto* msg = event->Get<TEvBlobStorage::TEvPut>();
                        if (msg->Id.Channel() >= TIndexTabletSchema::DataChannel) {
                            blobIds.push_back(TPartialBlobId(
                                msg->Id.Generation(),
                                msg->Id.Step(),
                                msg->Id.Channel(),
                                msg->Id.BlobSize(),
                                msg->Id.Cookie(),
                                msg->Id.PartId()));
                        }

                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // blob1
        tablet.WriteData(handle, 0, block, 'a');

        UNIT_ASSERT_VALUES_EQUAL(1, blobIds.size());

        // setting keep flags
        tablet.CollectGarbage();

        // blob2 (making sure that our next CollectGarbage call does something)
        tablet.WriteData(handle, 0, block, 'b');

        bool evPutObserved = false;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut: {
                        auto* msg = event->Get<TEvBlobStorage::TEvPut>();
                        // Cerr << "EvPut (Cleanup): " << msg->Id << Endl;
                        Y_UNUSED(msg);
                        evPutObserved = true;

                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // blob1 should be added to GarbageQueue
        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.SendCleanupRequest(rangeId);

        env.GetRuntime().DispatchEvents(
            TDispatchOptions(), TDuration::Seconds(1));

        UNIT_ASSERT(evPutObserved);

        bool collectGarbageResultObserved = false;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut: {
                        auto* msg = event->Get<TEvBlobStorage::TEvPut>();
                        // Cerr << "EvPut (Collect): " << msg->Id << Endl;
                        Y_UNUSED(msg);

                        return TTestActorRuntime::EEventAction::DROP;
                    }

                    case TEvBlobStorage::EvCollectGarbage: {
                        auto* msg = event->Get<TEvBlobStorage::TEvCollectGarbage>();
                        if (msg->DoNotKeep) {
                            UNIT_ASSERT_VALUES_EQUAL(0, msg->DoNotKeep->size());
                        }
                        collectGarbageResultObserved = true;

                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // CollectGarbage should not delete blob1
        tablet.SendCollectGarbageRequest();

        env.GetRuntime().DispatchEvents(
            TDispatchOptions(), TDuration::Seconds(1));

        UNIT_ASSERT(collectGarbageResultObserved);

        // Effectively aborting Cleanup transaction
        tablet.RebootTablet();
        tablet.RecoverSession();

        env.GetRuntime().SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

        TString expected;
        expected.ReserveAndResize(block);
        memset(expected.begin(), 'b', block);

        // Ensuring that our index is initialized
        {
            auto response = tablet.ReadData(handle, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        // Running garbage compaction - it should succeed reading blob1
        tablet.Compaction(rangeId);
    }

    TABLET_TEST(ShouldLimitDeleteGarbageBlobsPerTx)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteGarbageBlobsPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCollectGarbageThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 0, block, 'a');

        tablet.CollectGarbage();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetGarbageQueueSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTxDeleteGarbageRwCompleted(), 3);
        }
    }

    void DoTestSoftBackpressureWriteThrottling(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool softBackpressureEnabled)
    {
        const ui32 block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetThrottlingEnabled(true);
        storageConfig.SetMultipleStageRequestThrottlingEnabled(true);
        if (softBackpressureEnabled) {
            storageConfig.SetSoftBackpressureEnabled(true);
        }
        storageConfig.SetFlushThresholdForBackpressureSoft(block);
        storageConfig.SetFlushThresholdForBackpressure(3 * block);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TFileSystemConfig config = tabletConfig;
        config.PerformanceProfile.ThrottlingEnabled = true;
        config.PerformanceProfile.MaxReadIops = 20;
        config.PerformanceProfile.MaxWriteIops = 20;
        config.PerformanceProfile.MaxReadBandwidth = block * 4;
        config.PerformanceProfile.MaxWriteBandwidth = block * 4;
        config.PerformanceProfile.MaxPostponedWeight = 1; // reject delayed writes
        config.PerformanceProfile.MaxWriteCostMultiplier = 5;
        config.PerformanceProfile.MaxPostponedTime =
            TDuration::Seconds(25).MilliSeconds();
        config.PerformanceProfile.MaxPostponedCount = 64;
        config.PerformanceProfile.BurstPercentage = 100;
        config.PerformanceProfile.DefaultPostponedRequestWeight = 1_KB;
        tablet.UpdateConfig(config);

        auto id = CreateNode(
            tablet,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.SendWriteDataRequest(handle, 0, block, 'a');
        tablet.AssertWriteDataQuickResponse(S_OK);

        tablet.SendWriteDataRequest(handle, block, block, 'b');
        tablet.AssertWriteDataQuickResponse(S_OK);

        // quota: 4 blocks,
        // we added 2 blocks
        // with backpressure our multiplier will increase to 3 and won't fit
        tablet.SendWriteDataRequest(handle, 2 * block, block, 'c');
        tablet.AssertWriteDataQuickResponse(
            softBackpressureEnabled ? E_FS_THROTTLED : S_OK);

        // in case we were throttled, disable throttling and write the new block
        if (softBackpressureEnabled) {
            auto request = tablet.CreateWriteDataRequest(
                handle,
                2 * block,
                block,
                'c');
            request->Record.MutableHeaders()->SetThrottlingDisabled(true);
            tablet.SendRequest(std::move(request));
            tablet.AssertWriteDataQuickResponse(S_OK);
        }

        // check that in both cases we reject next write
        tablet.SendWriteDataRequest(handle, 3 * block, block, 'd');
        tablet.AssertWriteDataQuickResponse(E_REJECTED);

        tablet.DestroyHandle(handle);
    }

    void DoTestSoftBackpressureThrottlingDefaults(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        bool throttlingEnabled,
        ui32 expectedError,
        bool enableSoftBackpressureViaFeaturesConfig)
    {
        const ui32 block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetThrottlingEnabled(throttlingEnabled);
        storageConfig.SetMultipleStageRequestThrottlingEnabled(true);
        if (!enableSoftBackpressureViaFeaturesConfig) {
            storageConfig.SetSoftBackpressureEnabled(true);
        }
        storageConfig.SetSoftBackpressureMaxWriteBandwidth(1);
        storageConfig.SetSoftBackpressureMaxWriteIops(1);
        storageConfig.SetFlushThresholdForBackpressureSoft(block);
        storageConfig.SetFlushThresholdForBackpressure(3 * block);

        TTestEnv env(testEnvConfig, storageConfig);

        if (enableSoftBackpressureViaFeaturesConfig) {
            NCloud::NProto::TFeaturesConfig featuresConfigProto;
            auto* feature = featuresConfigProto.AddFeatures();
            feature->SetName("SoftBackpressureEnabled");
            feature->MutableWhitelist()->AddCloudIds("test_cloud");
            env.GetStorageConfig()->SetFeaturesConfig(
                NFeatures::TFeaturesConfig(featuresConfigProto));
        }

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig,
            !enableSoftBackpressureViaFeaturesConfig);
        tablet.InitSession("client", "session");

        TFileSystemConfig config = tabletConfig;
        config.PerformanceProfile.ThrottlingEnabled = throttlingEnabled;
        config.PerformanceProfile.MaxReadIops = 1'000;
        config.PerformanceProfile.MaxWriteIops = 1'000;
        config.PerformanceProfile.MaxReadBandwidth = 64_MB;
        config.PerformanceProfile.MaxWriteBandwidth = 64_MB;
        config.PerformanceProfile.MaxPostponedWeight = 1; // reject delayed writes
        config.PerformanceProfile.MaxWriteCostMultiplier = 5;
        config.PerformanceProfile.MaxPostponedTime =
            TDuration::Seconds(25).MilliSeconds();
        config.PerformanceProfile.MaxPostponedCount = 64;
        config.PerformanceProfile.BurstPercentage = 300;
        config.PerformanceProfile.DefaultPostponedRequestWeight = 1_KB;
        tablet.UpdateConfig(config);

        auto id = CreateNode(
            tablet,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.SendWriteDataRequest(handle, 0, block, 'a');
        tablet.AssertWriteDataQuickResponse(S_OK);

        tablet.SendWriteDataRequest(handle, block, block, 'b');
        tablet.AssertWriteDataQuickResponse(S_OK);

        // soft limit: 1 block, hard limit: 3 blocks,
        // we added 2 blocks
        // with backpressure our multiplier will increase to 3
        tablet.SendWriteDataRequest(handle, 2 * block, block, 'c');
        tablet.AssertWriteDataQuickResponse(expectedError);

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_16K(ShouldNotThrottleWritesDueToSoftBackpressureIfDisabled)
    {
        DoTestSoftBackpressureWriteThrottling(
            tabletConfig,
            testEnvConfig,
            false);
    }

    TABLET_TEST_16K(ShouldThrottleWritesDueToSoftBackpressureIfEnabled)
    {
        DoTestSoftBackpressureWriteThrottling(
            tabletConfig,
            testEnvConfig,
            true);
    }

    TABLET_TEST_16K(ShouldThrottleWritesDueToSoftBackpressureIfThrottlingDisabled)
    {
        DoTestSoftBackpressureThrottlingDefaults(
            tabletConfig,
            testEnvConfig,
            false,
            E_FS_THROTTLED,
            false);
    }

    TABLET_TEST_16K(ShouldNotApplySoftBackpressureDefaultsToEnabledThrottling)
    {
        DoTestSoftBackpressureThrottlingDefaults(
            tabletConfig,
            testEnvConfig,
            true,
            S_OK,
            false);
    }

    TABLET_TEST_16K(ShouldRebuildSoftBackpressureThrottlingAfterUpdateConfig)
    {
        DoTestSoftBackpressureThrottlingDefaults(
            tabletConfig,
            testEnvConfig,
            false,
            E_FS_THROTTLED,
            true);
    }

    TABLET_TEST_16K(
        ShouldPreserveSoftBackpressureAccountingUntilPostponedQueueIsDrained)
    {
        const ui32 block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetThrottlingEnabled(true);
        storageConfig.SetMultipleStageRequestThrottlingEnabled(true);
        storageConfig.SetSoftBackpressureEnabled(true);
        storageConfig.SetWriteBlobThreshold(1_GB);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetFlushThresholdForBackpressureSoft(block);
        storageConfig.SetFlushThresholdForBackpressure(4 * block);
        storageConfig.SetSoftBackpressureMaxWriteBandwidth(1);
        storageConfig.SetSoftBackpressureMaxWriteIops(1);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TFileSystemConfig config = tabletConfig;
        config.PerformanceProfile.ThrottlingEnabled = false;
        config.PerformanceProfile.MaxReadIops = 1'000;
        config.PerformanceProfile.MaxWriteIops = 1'000;
        config.PerformanceProfile.MaxReadBandwidth = 64_MB;
        config.PerformanceProfile.MaxWriteBandwidth = 64_MB;
        config.PerformanceProfile.MaxPostponedWeight = block;
        config.PerformanceProfile.MaxWriteCostMultiplier = 5;
        config.PerformanceProfile.MaxPostponedTime =
            TDuration::Seconds(25).MilliSeconds();
        config.PerformanceProfile.MaxPostponedCount = 64;
        config.PerformanceProfile.BurstPercentage = 100;
        config.PerformanceProfile.DefaultPostponedRequestWeight = 1_KB;
        tablet.UpdateConfig(config);

        auto id = CreateNode(
            tablet,
            TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto writeDataThrottlingDisabled = [&](
            ui64 offset,
            ui32 len,
            char fill)
        {
            auto request = tablet.CreateWriteDataRequest(
                handle,
                offset,
                len,
                fill);
            request->Record.MutableHeaders()->SetThrottlingDisabled(true);
            tablet.SendRequest(std::move(request));
        };

        writeDataThrottlingDisabled(0, block, 'a');
        tablet.AssertWriteDataQuickResponse(S_OK);
        writeDataThrottlingDisabled(block, block, 'b');
        tablet.AssertWriteDataQuickResponse(S_OK);

        tablet.SendWriteDataRequest(handle, 2 * block, block, 'c');
        // postponed write fills the soft-mode queue budget
        tablet.AssertWriteDataNoResponse();

        tablet.Flush();

        tablet.SendWriteDataRequest(handle, 3 * block, block, 'd');
        // flushing backpressure must not reset queued weight
        tablet.AssertWriteDataQuickResponse(E_FS_THROTTLED);

        tablet.AdvanceTime(TDuration::Hours(1));
        // the original postponed write still completes
        tablet.AssertWriteDataResponse(S_OK);

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_16K(ShouldRejectWritesDueToBackpressure)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(2 * block);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetFlushThresholdForBackpressure(2 * block);
        storageConfig.SetCompactionThresholdForBackpressure(
            8 * DefaultBlockSize / block);
        storageConfig.SetCleanupThresholdForBackpressure(20);
        storageConfig.SetFlushBytesThresholdForBackpressure(block / 2);
        storageConfig.SetFlushBytesItemCountThresholdForBackpressure(10);
        storageConfig.SetCollectGarbageThresholdForBackpressure(64 * block);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto checkIsWriteAllowed = [&](bool expected)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "IsWriteAllowed"}, {"filesystem", "test"}},
                 expected},
            });
        };

        auto checkFlushBackpressureValues = [&](i64 value, i64 threshold)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "FlushBackpressureValue"},
                  {"filesystem", "test"}},
                 value},
                {{{"sensor", "FlushBackpressureThreshold"},
                  {"filesystem", "test"}},
                 threshold},
            });
        };

        auto checkCompactionBackpressureValues = [&](i64 value, i64 threshold)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "CompactionBackpressureValue"},
                  {"filesystem", "test"}},
                 value},
                {{{"sensor", "CompactionBackpressureThreshold"},
                  {"filesystem", "test"}},
                 threshold},
            });
        };

        auto checkCleanupBackpressureValues = [&](i64 value, i64 threshold)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "CleanupBackpressureValue"},
                  {"filesystem", "test"}},
                 value},
                {{{"sensor", "CleanupBackpressureThreshold"},
                  {"filesystem", "test"}},
                 threshold},
            });
        };

        auto checkFlushBytesBackpressureValues = [&](i64 value, i64 threshold)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "FlushBytesBackpressureValue"},
                  {"filesystem", "test"}},
                 value},
                {{{"sensor", "FlushBytesBackpressureThreshold"},
                  {"filesystem", "test"}},
                 threshold},
            });
        };

        auto checkFlushBytesItemCountBackpressureValues =
            [&](i64 value, i64 threshold)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "FlushBytesItemCountBackpressureValue"},
                  {"filesystem", "test"}},
                 value},
                {{{"sensor", "FlushBytesItemCountBackpressureThreshold"},
                  {"filesystem", "test"}},
                 threshold},
            });
        };

        auto checkCollectGarbageBackpressureValues =
            [&](i64 value, i64 threshold)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "CollectGarbageBackpressureValue"},
                  {"filesystem", "test"}},
                 value},
                {{{"sensor", "CollectGarbageBackpressureThreshold"},
                  {"filesystem", "test"}},
                 threshold},
            });
        };

        checkIsWriteAllowed(true);
        checkFlushBackpressureValues(0, 2 * block);

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, block, '0'); // 1 fresh block, 1 marker
        tablet.WriteData(handle, 0, block, '0'); // 2 fresh blocks, 2 markers

        // backpressure due to FlushThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 0, block, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

            checkIsWriteAllowed(false);
            checkFlushBackpressureValues(2 * block, 2 * block);
        }

        tablet.Flush();

        // no backpressure after Flush
        tablet.WriteData(handle, 0, block, '0'); // 1 blob, 1 fresh block, 3 markers
        tablet.WriteData(handle, 0, 2 * block, '0'); // 2 blobs, 1 fresh block, 5 markers
        tablet.WriteData(handle, 0, 2 * block, '0'); // 3 blobs, 1 fresh block, 7 markers
        tablet.WriteData(handle, 2 * block, 2 * block, '0'); // 4 blobs, 1 fresh block, 9 markers
        tablet.WriteData(handle, 4 * block, 2 * block, '0'); // 5 blobs, 1 fresh block, 11 markers
        tablet.WriteData(handle, 6 * block, 2 * block, '0'); // 6 blobs, 1 fresh block, 13 markers
        tablet.WriteData(handle, 8 * block, 2 * block, '0'); // 7 blobs, 1 fresh block, 15 markers
        tablet.WriteData(handle, 10 * block, 2 * block, '0'); // 8 blobs, 1 fresh block, 17 markers

        // backpressure due to CompactionScoreThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 0, 2 * block, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

            checkCompactionBackpressureValues(8, 8);
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);
        tablet.CollectGarbage();

        // no backpressure after Compaction
        tablet.WriteData(handle, 0, 2 * block, '0'); // 2 blobs, 1 fresh block, 19 markers

        tablet.WriteData(handle, 0, block, '0'); // 2 blobs, 2 fresh blocks, 20 markers
        tablet.Flush(); // 3 blobs, 10 markers
        tablet.Compaction(rangeId); // 1 blob, 10 markers
        tablet.CollectGarbage();

        // backpressure due to CleanupScoreThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 0, block, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

            checkCleanupBackpressureValues(20, 20);
        }

        tablet.Cleanup(rangeId); // 1 blob
        tablet.CollectGarbage();

        // no backpressure after Cleanup
        tablet.WriteData(handle, 0, block / 4, '0'); // 1 blob, block / 4 fresh bytes
        tablet.WriteData(handle, 0, block / 4, '0'); // 1 blob, block / 2 fresh bytes

        // backpressure due to FlushBytesThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 0, block / 4, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

            checkFlushBytesBackpressureValues(block / 2, block / 2);
        }

        tablet.FlushBytes(); // 2 blobs
        tablet.CollectGarbage();

        for (ui32 i = 0; i < 10; i++) {
            tablet.WriteData(handle, i * 2, 1, '0');
        }

        // backpressure due to FlushBytesItemCountThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 100, 1, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

            checkFlushBytesItemCountBackpressureValues(10, 10);
        }

        tablet.FlushBytes();
        tablet.CollectGarbage();

        // no backpressure after FlushBytes
        tablet.WriteData(handle, 0, block / 4, '0'); // 2 blobs, block / 4 fresh bytes

        TString expected;
        expected.ReserveAndResize(2 * block);
        memset(expected.begin(), '0', 2 * block);

        {
            auto response = tablet.ReadData(handle, 0, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.Cleanup(rangeId); // cleaning up our index
        tablet.CollectGarbage(); // and flushing our garbage queue
        const ui64 requestSize =
            storageConfig.GetCollectGarbageThresholdForBackpressure();
        tablet.WriteData(handle, 0, requestSize, '0'); // large blob
        tablet.Cleanup(rangeId); // preventing Cleanup backpressure

        // backpressure due to CollectGarbageThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 100, 1, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());

            checkIsWriteAllowed(false);
            const ui64 garbageSize = 13 * block;
            const ui64 newDataSize = requestSize;
            checkCollectGarbageBackpressureValues(
                garbageSize + newDataSize,
                storageConfig.GetCollectGarbageThresholdForBackpressure());
        }

        tablet.CollectGarbage();
        // no backpressure after CollectGarbage
        checkIsWriteAllowed(true);
        tablet.SendWriteDataRequest(handle, 100, 1, '0');

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldRecoverAfterFreshBlocksRelatedBackpressure)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1_GB);
        storageConfig.SetFlushThreshold(2 * block);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetFlushThresholdForBackpressure(2 * block);
        storageConfig.SetCompactionThresholdForBackpressure(999);
        storageConfig.SetCleanupThresholdForBackpressure(999);
        storageConfig.SetFlushBytesThresholdForBackpressure(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, block, '0'); // 1 fresh block
        tablet.WriteData(handle, 0, 1, '0'); // 1 fresh byte

        TAutoPtr<IEventHandle> completion;

        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvFlushBytesCompleted: {
                        completion = event.Release();
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        tablet.FlushBytes();

        tablet.WriteData(handle, block, block, '0'); // 2 fresh blocks

        // backpressure due to FlushThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, block, block, '1');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        bool flushObserved = false;

        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvFlushCompleted: {
                        flushObserved = true;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        env.GetRuntime().Send(completion.Release(), 1 /* node index */);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(flushObserved);

        // no backpressure after Flush
        tablet.WriteData(handle, block, block, '0');

        TString expected;
        expected.ReserveAndResize(2 * block);
        memset(expected.begin(), '0', 2 * block);

        {
            auto response = tablet.ReadData(handle, 0, 2 * block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldSuicideAfterBackpressureErrors)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(2 * block);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetFlushThresholdForBackpressure(2 * block);
        storageConfig.SetCompactionThresholdForBackpressure(999'999);
        storageConfig.SetCleanupThresholdForBackpressure(999'999);
        storageConfig.SetFlushBytesThresholdForBackpressure(1_GB);
        storageConfig.SetFlushThresholdForBackpressure(block);
        storageConfig.SetMaxBackpressureErrorsBeforeSuicide(999999);
        storageConfig.SetMaxBackpressurePeriodBeforeSuicide(60'000); // 1m

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, block, '0'); // 1 fresh block, 1 marker

        // backpressure due to FlushThresholdForBackpressure
        tablet.SendWriteDataRequest(handle, 0, block, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        // this filter is rather coarse so we need to enable it as late as
        // possible - as close to the poison pill "trigger point" as possible
        bool poisonPillObserved = false;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvents::TSystem::Poison: {
                    poisonPillObserved = true;
                }
            }

            return false;
        });

        // backpressure due to FlushThresholdForBackpressure
        // should not cause tablet reboot since the backpressure period hasn't
        // passed yet
        tablet.SendWriteDataRequest(handle, 0, block, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(!poisonPillObserved);

        env.GetRuntime().AdvanceCurrentTime(TDuration::Minutes(1));

        // backpressure due to FlushThresholdForBackpressure
        // should cause tablet reboot
        tablet.SendWriteDataRequest(handle, 0, block, '0');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(poisonPillObserved);
    }

    TABLET_TEST(FlushBytesShouldReenqueueAfterAttemptToEnqueueItDuringFlush)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1_GB);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushThreshold(2 * block);
        storageConfig.SetFlushBytesThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        TAutoPtr<IEventHandle> flush;
        TAutoPtr<IEventHandle> flushBytesCompletion;

        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event)
        {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvFlushRequest: {
                    UNIT_ASSERT(!flush);
                    flush = event.Release();
                    return true;
                }

                case TEvIndexTabletPrivate::EvFlushBytesCompleted: {
                    UNIT_ASSERT(!flushBytesCompletion);
                    flushBytesCompletion = event.Release();
                    return true;
                }
            }

            return false;
        });

        // triggering Flush
        tablet.WriteData(handle, 0, 2 * block, '0'); // 2 fresh blocks
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
        // Flush caught
        UNIT_ASSERT(flush);

        // triggering FlushBytes
        // FlushBytes shouldn't get triggered since Flush is already enqueued
        tablet.WriteData(handle, 0, block / 2, '0'); // fresh bytes
        tablet.WriteData(handle, 0, block / 2, '0'); // fresh bytes
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        // releasing Flush
        env.GetRuntime().Send(flush.Release(), 1 /* node index */);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        // FlushBytes should get enqueued and should successfully run and finish
        UNIT_ASSERT(flushBytesCompletion);
    }

    TABLET_TEST(ShouldReadUnAligned)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        TVector<char> buffer(2 * block);
        for (ui64 i = 0; i < 2 * block; ++i) {
            buffer[i] = i % 10;
        }

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, buffer.size(), buffer.data());

        {
            // [0, block - 1)
            TStringBuf expected(buffer.data(), block - 1);

            auto response = tablet.ReadData(handle, 0, block - 1);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        {
            // [0, block + 1)
            TStringBuf expected(buffer.data(), block + 1);

            auto response = tablet.ReadData(handle, 0, block + 1);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        {
            // [1, block)
            TStringBuf expected(buffer.data() + 1, block - 1);

            auto response = tablet.ReadData(handle, 1, block - 1);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        {
            // [1, block + 2)
            TStringBuf expected(buffer.data() + 1, block + 1);

            auto response = tablet.ReadData(handle, 1, block + 1);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        {
            // [1, block / 4 + 1)
            TStringBuf expected(buffer.data() + 1, block / 4);

            auto response = tablet.ReadData(handle, 1, block / 4);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        {
            // [block + block / 2, block + block) trim by file end
            TStringBuf expected(buffer.data() + block * 3 / 2, block / 2);

            auto response = tablet.ReadData(handle, block * 3 / 2, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected.size(), buffer.size());
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }
    }

    TABLET_TEST(ShouldWriteFreshBlocksForUnalignedDataAtTheEnd)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto response = tablet.FlushBytes();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_FALSE,
            response->Error.GetCode(),
            response->Error.GetMessage());

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block * 3 / 4, 'a');
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 1);
        }

        tablet.WriteData(handle, 0, block * 7 / 4, 'b');
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 3);
        }

        tablet.WriteData(handle, 100, block * 3 / 4, 'a');
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), block * 3 / 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 3);
        }
    }

    TABLET_TEST(ShouldCollectTracesForWriteRequests)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        auto request = tablet.CreateWriteDataRequest(handle, 0, block, 'a');
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()
            ->SetIsTraced(true);

        tablet.SendRequest(std::move(request));
        auto response = tablet.AssertWriteDataResponse(S_OK);
        CheckForkJoin(
            response->Record.GetHeaders().GetTrace().GetLWTrace().GetTrace(),
            false);

        request = tablet.CreateWriteDataRequest(handle, 0, 1_MB, 'b');
        request->Record.MutableHeaders()->MutableInternal()->MutableTrace()
            ->SetIsTraced(true);

        tablet.SendRequest(std::move(request));
        response = tablet.AssertWriteDataResponse(S_OK);
        CheckForkJoin(
            response->Record.GetHeaders().GetTrace().GetLWTrace().GetTrace(),
            true);
    }

    TABLET_TEST(ShouldDoForcedCompaction)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TVector<ui32> ranges;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvCompactionRequest: {
                        auto* msg = event->Get<TEvIndexTabletPrivate::TEvCompactionRequest>();
                        ranges.push_back(msg->RangeId);
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        tablet.ForcedRangeOperation(
            ::xrange(0, 10, 1),
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(ranges.front(), 0);
        UNIT_ASSERT_VALUES_EQUAL(ranges.back(), 9);

        tablet.ForcedRangeOperation(
            TVector<ui32>{},
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 10);
    }

    TABLET_TEST(ShouldRespondToForcedRangeOperationWithEmptyRanges)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto response = tablet.ForcedOperation(
            NProtoPrivate::TForcedOperationRequest::E_COMPACTION);
        UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetRangeCount());

        const auto& operationId = response->Record.GetOperationId();
        UNIT_ASSERT(!operationId.empty());

        auto request =
            std::make_unique<TEvIndexTablet::TEvForcedOperationStatusRequest>();
        request->Record.SetOperationId(operationId);
        tablet.SendRequest(std::move(request));

        auto status = tablet.RecvForcedOperationStatusResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, status->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(0, status->Record.GetRangeCount());
        UNIT_ASSERT_VALUES_EQUAL(0, status->Record.GetProcessedRangeCount());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(
                NProtoPrivate::TForcedOperationStatusResponse::E_COMPLETED),
            static_cast<int>(status->Record.GetOperationStatus()));
    }

    TABLET_TEST(ShouldReturnForcedOperationCompletionError)
    {
        TTestEnv env(testEnvConfig);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const auto error = MakeError(E_FAIL, "forced compaction failed");
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvIndexTabletPrivate::EvCompactionRequest)
                {
                    const auto* msg = event->Get<
                        TEvIndexTabletPrivate::TEvCompactionRequest>();
                    auto response = std::make_unique<
                        TEvIndexTabletPrivate::TEvCompactionResponse>(
                        msg->RangeId == 0 ? NProto::TError{} : error);
                    env.GetRuntime().Send(
                        new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0, // flags
                            event->Cookie),
                        nodeIdx);
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto request = tablet.CreateForcedRangeOperationRequest(
            TVector<ui32>{0, 1, 2},
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        const auto operationId = request->OperationId;
        tablet.SendRequest(std::move(request));
        auto response = tablet.RecvForcedRangeOperationResponse();
        UNIT_ASSERT_VALUES_EQUAL(error.GetCode(), response->GetStatus());

        auto statusRequest =
            std::make_unique<TEvIndexTablet::TEvForcedOperationStatusRequest>();
        statusRequest->Record.SetOperationId(operationId);
        tablet.SendRequest(std::move(statusRequest));
        auto status = tablet.RecvForcedOperationStatusResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, status->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            error.GetMessage(),
            status->Record.GetOperationError().GetMessage());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(
                NProtoPrivate::TForcedOperationStatusResponse::E_FAILED),
            static_cast<int>(status->Record.GetOperationStatus()));
        UNIT_ASSERT_VALUES_EQUAL(3, status->Record.GetRangeCount());
        UNIT_ASSERT_VALUES_EQUAL(1, status->Record.GetProcessedRangeCount());
    }

    TABLET_TEST(ShouldRetryForcedCompaction)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TVector<ui32> ranges;
        bool dropped = false;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvCompactionRequest: {
                        auto* msg = event->Get<TEvIndexTabletPrivate::TEvCompactionRequest>();
                        ranges.push_back(msg->RangeId);

                        if (!dropped) {
                            dropped = true;
                            auto response = std::make_unique<TEvIndexTabletPrivate::TEvCompactionResponse>(
                                MakeError(E_TRY_AGAIN));

                            env.GetRuntime().Send(new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                response.release(),
                                0, // flags
                                event->Cookie),
                                1);

                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        tablet.ForcedRangeOperation(
            ::xrange(0, 2, 1),
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(ranges[0], 0);
        UNIT_ASSERT_VALUES_EQUAL(ranges[1], 0);
        UNIT_ASSERT_VALUES_EQUAL(ranges[2], 1);
    }

    TABLET_TEST(ShouldRejectForcedCompactionDuringCompactionMapLoading)
    {
        TTestEnv env(testEnvConfig);

        TAutoPtr<IEventHandle> loadChunk;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                if (!loadChunk &&
                    event->GetTypeRewrite() ==
                        TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest)
                {
                    loadChunk = event.Release();
                    return true;
                }

                return false;
            });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        UNIT_ASSERT(loadChunk);

        tablet.SendForcedOperationRequest(
            NProtoPrivate::TForcedOperationRequest::E_COMPACTION);
        auto response = tablet.RecvForcedOperationResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
    }

    TABLET_TEST(ShouldEnqueuePendingForcedCompaction)
    {
        using TStatus = NProtoPrivate::TForcedOperationStatusResponse;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        bool dropped = false;
        TVector<ui32> ranges;
        TAutoPtr<IEventHandle> request;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvCompactionRequest: {
                        auto* msg = event->Get<TEvIndexTabletPrivate::TEvCompactionRequest>();
                        ranges.push_back(msg->RangeId);
                        if (!dropped) {
                            dropped = true;
                            request = event.Release();
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        auto runningRequest = tablet.CreateForcedRangeOperationRequest(
            ::xrange(0, 1, 1),
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        const auto runningOperationId = runningRequest->OperationId;
        tablet.SendRequest(std::move(runningRequest));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(request);

        auto runningStatusRequest =
            std::make_unique<TEvIndexTablet::TEvForcedOperationStatusRequest>();
        runningStatusRequest->Record.SetOperationId(runningOperationId);
        tablet.SendRequest(std::move(runningStatusRequest));
        auto runningStatus = tablet.RecvForcedOperationStatusResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(TStatus::E_RUNNING),
            static_cast<int>(runningStatus->Record.GetOperationStatus()));

        auto pendingRequest = tablet.CreateForcedRangeOperationRequest(
            ::xrange(1, 2, 1),
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        const auto operationId = pendingRequest->OperationId;
        tablet.SendRequest(std::move(pendingRequest));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        auto statusRequest =
            std::make_unique<TEvIndexTablet::TEvForcedOperationStatusRequest>();
        statusRequest->Record.SetOperationId(operationId);
        tablet.SendRequest(std::move(statusRequest));

        auto status = tablet.RecvForcedOperationStatusResponse();
        UNIT_ASSERT_C(SUCCEEDED(status->GetStatus()), status->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(TStatus::E_PENDING),
            static_cast<int>(status->Record.GetOperationStatus()));

        env.GetRuntime().Send(request.Release(), 1 /* node index */);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 2);
        auto completedStatusRequest =
            std::make_unique<TEvIndexTablet::TEvForcedOperationStatusRequest>();
        completedStatusRequest->Record.SetOperationId(operationId);
        tablet.SendRequest(std::move(completedStatusRequest));
        auto completedStatus = tablet.RecvForcedOperationStatusResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(TStatus::E_COMPLETED),
            static_cast<int>(completedStatus->Record.GetOperationStatus()));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            completedStatus->Record.GetProcessedRangeCount());
    }

    TABLET_TEST(ShouldForceCompactAndCleanup)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TVector<ui32> compactionRanges;
        TVector<ui32> cleanupRanges;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvCompactionRequest: {
                        auto* msg = event->Get<
                            TEvIndexTabletPrivate::TEvCompactionRequest>();
                        compactionRanges.push_back(msg->RangeId);
                        break;
                    }
                    case TEvIndexTabletPrivate::EvCleanupRequest: {
                        auto* msg = event->Get<
                            TEvIndexTabletPrivate::TEvCleanupRequest>();
                        cleanupRanges.push_back(msg->RangeId);
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.ForcedRangeOperation(
            ::xrange(0, 10, 1),
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        UNIT_ASSERT_VALUES_EQUAL(compactionRanges.size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(compactionRanges.front(), 0);
        UNIT_ASSERT_VALUES_EQUAL(compactionRanges.back(), 9);

        tablet.ForcedRangeOperation(
            ::xrange(5, 15, 1),
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Cleanup);
        UNIT_ASSERT_VALUES_EQUAL(cleanupRanges.size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(cleanupRanges.front(), 5);
        UNIT_ASSERT_VALUES_EQUAL(cleanupRanges.back(), 14);
    }

    TABLET_TEST(ForcedCleanupShouldRemoveStaleData)
    {
        const auto block = tabletConfig.BlockSize;
        const auto rangesCount = 13;
        const auto dataSize = BlockGroupSize * block * rangesCount;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        ui32 cleanupCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvCleanupRequest: {
                        ++cleanupCount;
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        TVector<ui32> rangesSubjectToCleanup;
        for (ui32 i = 0; i < rangesCount * BlockGroupSize; ++i) {
            rangesSubjectToCleanup.push_back(GetMixedRangeIndex(id, i));
        }
        UNIT_ASSERT_VALUES_EQUAL(
            THashSet<ui32>(
                rangesSubjectToCleanup.begin(),
                rangesSubjectToCleanup.end())
                .size(),
            rangesCount);

        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, dataSize, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), rangesCount);
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlocksCount(),
                rangesCount * BlockGroupSize);
        }

        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.DestroyHandle(handle);

        ui32 id2 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        UNIT_ASSERT_VALUES_EQUAL(
            GetMixedRangeIndex(id, 0),
            GetMixedRangeIndex(id2, 0));

        handle = CreateHandle(tablet, id2);
        tablet.WriteData(handle, 0, dataSize, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlobsCount(),
                rangesCount * 2);
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlobsCount(),
                rangesCount * 2);
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlocksCount(),
                rangesCount * 2 * BlockGroupSize);
        }

        tablet.ForcedRangeOperation(
            rangesSubjectToCleanup,
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Cleanup);

        UNIT_ASSERT_VALUES_EQUAL(cleanupCount, rangesCount * BlockGroupSize);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), rangesCount);
            UNIT_ASSERT_VALUES_EQUAL(
                stats.GetMixedBlocksCount(),
                rangesCount * BlockGroupSize);
        }
    }

    TABLET_TEST(ShouldForceCompactRangeAndRemoveStaleNodesData)
    {
        const auto block = tabletConfig.BlockSize;
        const auto dataSize = 32 * block;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        bool changed = false;
        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    using TAddBlob = TEvIndexTabletPrivate::TEvAddBlobRequest;
                    case TEvIndexTabletPrivate::EvAddBlobRequest: {
                        if (!changed) {
                            auto* msg = event->Get<TAddBlob>();
                            msg->WriteRanges[0].MaxOffset = 1;
                            changed = true;
                        }
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        // Should remove data for non existing nodes
        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, dataSize, 'a');

        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.DestroyHandle(handle);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        tablet.ForcedRangeOperation(
            TVector<ui32>{rangeId},
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
        }

        // Should not remove data for existing nodes
        id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, dataSize, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        tablet.ForcedRangeOperation(
            TVector<ui32>{rangeId},
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }
    }

    TABLET_TEST(ShouldForceCompactBlobWithBothStaleAndLiveNodesData)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(4 * block);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id1 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        auto id3 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test3"));

        const ui32 rangeId = GetMixedRangeIndex(id1, 0);
        UNIT_ASSERT_VALUES_EQUAL(rangeId, GetMixedRangeIndex(id2, 0));
        UNIT_ASSERT_VALUES_EQUAL(rangeId, GetMixedRangeIndex(id3, 0));

        ui64 handle1 = CreateHandle(tablet, id1);
        ui64 handle2 = CreateHandle(tablet, id2);
        ui64 handle3 = CreateHandle(tablet, id3);

        tablet.WriteData(handle1, 0, block, 'a');
        tablet.WriteData(handle2, 0, 2 * block, 'b');
        tablet.WriteData(handle3, 0, block, 'c');
        tablet.Flush();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 4);
        }

        //
        // Zero size makes the node removal skip the truncation - the blocks
        // of the removed node stay alive in the blob.
        //

        tablet.UnsafeUpdateNode(id2, 0 /* newSize */);
        tablet.DestroyHandle(handle2);
        tablet.UnlinkNode(RootNodeId, "test2", false);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 4);
        }

        tablet.ForcedRangeOperation(
            TVector<ui32>{rangeId},
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 2);
        }

        {
            auto response = tablet.ReadData(handle1, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'a');
        }

        {
            auto response = tablet.ReadData(handle3, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, 'c');
        }
    }

    TABLET_TEST(ShouldDoForcedDeletionOfZeroCompactionRanges)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxZeroCompactionRangesToDeletePerTx(10);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 requests = 0;
        ui32 lastCompactionMapRangeId = 0;
        env.GetRuntime().SetEventFilter(
            [&] (auto& runtime, TAutoPtr<IEventHandle>& event)
        {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate
                    ::EvDeleteZeroCompactionRangesRequest:
                {
                    ++requests;
                    break;
                }
                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkResponse: {
                    lastCompactionMapRangeId = Max(
                        event->Get<
                            TEvIndexTabletPrivate
                            ::TEvLoadCompactionMapChunkResponse>()->LastRangeId,
                        lastCompactionMapRangeId);
                    break;
                }
            }
            return false;
        });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");
        tablet.RebootTablet();

        TVector<NProtoPrivate::TCompactionRangeStats> ranges;
        for (ui32 i = 0; i < 50; ++i) {
            NProtoPrivate::TCompactionRangeStats range;
            range.SetRangeId(i);
            range.SetBlobCount(0);
            range.SetDeletionCount(0);
            ranges.push_back(range);
        }
        for (ui32 i = 100; i < 200; ++i) {
            NProtoPrivate::TCompactionRangeStats range;
            range.SetRangeId(i);
            range.SetBlobCount(0);
            range.SetDeletionCount(0);
            ranges.push_back(range);
        }
        for (ui32 i = 60; i < 80; ++i) {
            NProtoPrivate::TCompactionRangeStats range;
            range.SetRangeId(i);
            range.SetBlobCount(1);
            range.SetDeletionCount(2);
            ranges.push_back(range);
        }
        tablet.WriteCompactionMap(ranges);
        tablet.RebootTablet();

        tablet.ForcedOperation(
            NProtoPrivate::TForcedOperationRequest::E_DELETE_EMPTY_RANGES);

        UNIT_ASSERT_VALUES_EQUAL(requests, 15);
        UNIT_ASSERT_VALUES_EQUAL(lastCompactionMapRangeId, 199);
        tablet.ForcedRangeOperation(
            TVector<ui32>{},
            TEvIndexTabletPrivate
                ::EForcedRangeOperationMode::DeleteZeroCompactionRanges);
        UNIT_ASSERT_VALUES_EQUAL(requests, 15);

        lastCompactionMapRangeId = 0;
        tablet.RebootTablet();
        UNIT_ASSERT_VALUES_EQUAL(lastCompactionMapRangeId, 79);
    }

    std::unique_ptr<TEvIndexTablet::TEvForcedOperationStatusResponse>
    GetForcedOperationStatus(
        TIndexTabletClient & tablet,
        const TString& operationId)
    {
        auto request =
            std::make_unique<TEvIndexTablet::TEvForcedOperationStatusRequest>();
        request->Record.SetOperationId(operationId);

        tablet.SendRequest(std::move(request));
        return tablet.RecvForcedOperationStatusResponse();
    }

    template <typename TOperationResponse>
    struct TForcedTabletOperationTestConfig
    {
        using EOperation =
            NProtoPrivate::TForcedOperationRequest::EForcedOperationType;
        using EMode = TEvIndexTabletPrivate::EForcedTabletOperationMode;
        using TResponse = TOperationResponse;

        EOperation Type;
        EMode Mode;
        ui32 RequestEventType;
    };

    template <typename TOperationResponse>
    void TestForcedTabletOperation(
        const TForcedTabletOperationTestConfig<TOperationResponse>& operation,
        TFileSystemConfig tabletConfig,
        TTestEnvConfig testEnvConfig)
    {
        using EMode =
            typename TForcedTabletOperationTestConfig<TOperationResponse>::EMode;
        using TStatus = NProtoPrivate::TForcedOperationStatusResponse;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        if (operation.Mode != EMode::CollectGarbage) {
            auto id =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
            auto handle = CreateHandle(tablet, id);
            tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');

            if (operation.Mode == EMode::FlushBytes) {
                tablet.WriteData(handle, 100, 10, 'b');
            }
        }

        bool operationRequestObserved = false;
        bool forcedOperationCompleted = false;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                if (event->GetTypeRewrite() == operation.RequestEventType) {
                    operationRequestObserved = true;
                } else if (
                    event->GetTypeRewrite() ==
                    TEvIndexTabletPrivate::EvForcedTabletOperationCompleted)
                {
                    forcedOperationCompleted = true;
                }

                return false;
            });

        auto response = tablet.ForcedOperation(operation.Type);
        const auto operationId = response->Record.GetOperationId();
        UNIT_ASSERT_VALUES_UNEQUAL(TString(), operationId);

        NActors::TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return forcedOperationCompleted;
        };
        env.GetRuntime().DispatchEvents(options);

        UNIT_ASSERT(operationRequestObserved);

        auto status = GetForcedOperationStatus(tablet, operationId);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            status->GetStatus(),
            status->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(TStatus::E_COMPLETED),
            static_cast<int>(status->Record.GetOperationStatus()));

        if (operation.Mode == EMode::Flush) {
            auto stats = tablet.GetStorageStats();
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats->Record.GetStats().GetFreshBlocksCount());
        } else if (operation.Mode == EMode::FlushBytes) {
            auto stats = tablet.GetStorageStats();
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                stats->Record.GetStats().GetFreshBytesCount());
        }
    }

    template <typename TOperationResponse>
    void TestForcedTabletOperationError(
        const TForcedTabletOperationTestConfig<TOperationResponse>& operation,
        TFileSystemConfig tabletConfig,
        TTestEnvConfig testEnvConfig)
    {
        using TResponse = typename TForcedTabletOperationTestConfig<
            TOperationResponse>::TResponse;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const TString errorMessage = "injected forced operation error";
        bool operationRequestObserved = false;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                if (event->GetTypeRewrite() != operation.RequestEventType) {
                    return false;
                }

                operationRequestObserved = true;
                const auto error = MakeError(E_REJECTED, errorMessage);
                const auto sendForcedOperationError = [&](auto response)
                {
                    auto responseHandle =
                        std::make_unique<NActors::IEventHandle>(
                            event->Sender,
                            event->Recipient,
                            response.release(),
                            0,
                            event->Cookie);

                    runtime.Send(responseHandle.release(), nodeIdx);
                };
                sendForcedOperationError(std::make_unique<TResponse>(error));

                return true;
            });

        auto request = std::make_unique<
            TEvIndexTabletPrivate::TEvForcedTabletOperationRequest>(
            operation.Mode,
            CreateGuidAsString());
        tablet.SendRequest(std::move(request));

        auto response = tablet.RecvForcedTabletOperationResponse();
        UNIT_ASSERT(operationRequestObserved);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(errorMessage, response->GetErrorReason());
    }

    static const TForcedTabletOperationTestConfig<
        TEvIndexTabletPrivate::TEvFlushResponse>
        ForcedFlushOperation = {
            NProtoPrivate::TForcedOperationRequest::E_FLUSH,
            TEvIndexTabletPrivate::EForcedTabletOperationMode::Flush,
            TEvIndexTabletPrivate::EvFlushRequest,
        };

    const TForcedTabletOperationTestConfig<
        TEvIndexTabletPrivate::TEvFlushBytesResponse>
        ForcedFlushBytesOperation = {
            NProtoPrivate::TForcedOperationRequest::E_FLUSH_BYTES,
            TEvIndexTabletPrivate::EForcedTabletOperationMode::FlushBytes,
            TEvIndexTabletPrivate::EvFlushBytesRequest,
        };

    const TForcedTabletOperationTestConfig<
        TEvIndexTabletPrivate::TEvCollectGarbageResponse>
        ForcedCollectGarbageOperation = {
            NProtoPrivate::TForcedOperationRequest::E_COLLECT_GARBAGE,
            TEvIndexTabletPrivate::EForcedTabletOperationMode::CollectGarbage,
            TEvIndexTabletPrivate::EvCollectGarbageRequest,
        };

    TABLET_TEST(ShouldDoForcedFlush)
    {
        TestForcedTabletOperation(
            ForcedFlushOperation,
            tabletConfig,
            testEnvConfig);
    }

    TABLET_TEST(ShouldDoForcedFlushBytes)
    {
        TestForcedTabletOperation(
            ForcedFlushBytesOperation,
            tabletConfig,
            testEnvConfig);
    }

    TABLET_TEST(ShouldCompleteForcedFlushBytesWhenEmpty)
    {
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();
        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);
        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.InitSession("client", "session");

        auto request = std::make_unique<
            TEvIndexTabletPrivate::TEvForcedTabletOperationRequest>(
            TEvIndexTabletPrivate::EForcedTabletOperationMode::FlushBytes,
            CreateGuidAsString());
        tablet.SendRequest(std::move(request));
        tablet.AssertForcedTabletOperationQuickResponse(S_OK);
    }

    TABLET_TEST(ShouldDoForcedCollectGarbage)
    {
        TestForcedTabletOperation(
            ForcedCollectGarbageOperation,
            tabletConfig,
            testEnvConfig);
    }

    // So far there is no proper error reporting in public api, so
    // using private api here.
    TABLET_TEST(ShouldReportForcedFlushError)
    {
        TestForcedTabletOperationError(
            ForcedFlushOperation,
            tabletConfig,
            testEnvConfig);
    }

    TABLET_TEST(ShouldReportForcedFlushBytesError)
    {
        TestForcedTabletOperationError(
            ForcedFlushBytesOperation,
            tabletConfig,
            testEnvConfig);
    }

    TABLET_TEST(ShouldReportForcedCollectGarbageError)
    {
        TestForcedTabletOperationError(
            ForcedCollectGarbageOperation,
            tabletConfig,
            testEnvConfig);
    }

    TABLET_TEST(ShouldPreserveIdsOfQueuedForcedOperations)
    {
        using EOperation =
            NProtoPrivate::TForcedOperationRequest::EForcedOperationType;
        using TStatus = NProtoPrivate::TForcedOperationStatusResponse;

        const TVector<EOperation> operations = {
            NProtoPrivate::TForcedOperationRequest::E_FLUSH_BYTES,
            NProtoPrivate::TForcedOperationRequest::E_FLUSH,
            NProtoPrivate::TForcedOperationRequest::E_COMPACTION,
        };

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        NProtoPrivate::TCompactionRangeStats range;
        range.SetRangeId(0);
        range.SetBlobCount(1);
        tablet.WriteCompactionMap(
            TVector<NProtoPrivate::TCompactionRangeStats>{range});
        tablet.RebootTablet();

        bool captureScheduledRequests = true;
        ui32 completedOperations = 0;
        bool captureFlushBytesRequest = true;
        TVector<std::unique_ptr<IEventHandle>> scheduledRequests;
        std::unique_ptr<IEventHandle> flushBytesRequest;

        auto filter = [&](auto& runtime, auto& event)
        {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate ::EvForcedTabletOperationRequest:
                case TEvIndexTabletPrivate ::EvForcedRangeOperationRequest: {
                    if (captureScheduledRequests) {
                        scheduledRequests.emplace_back(event.Release());
                        return true;
                    }
                    break;
                }
                case TEvIndexTabletPrivate::EvFlushBytesRequest: {
                    if (captureFlushBytesRequest) {
                        captureFlushBytesRequest = false;
                        flushBytesRequest.reset(event.Release());
                        return true;
                    }
                    break;
                }
                case TEvIndexTabletPrivate ::EvForcedRangeOperationCompleted:
                case TEvIndexTabletPrivate ::EvForcedTabletOperationCompleted: {
                    ++completedOperations;
                    break;
                }
            }

            return false;
        };
        env.GetRuntime().SetEventFilter(filter);

        // Initialize all operations and capture their operationIds
        for (const auto operation: operations) {
            tablet.SendForcedOperationRequest(operation);
        }

        TVector<TString> operationIds;
        for (ui32 i = 0; i < operations.size(); ++i) {
            auto response = tablet.RecvForcedOperationResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_UNEQUAL(
                TString(),
                response->Record.GetOperationId());
            operationIds.push_back(response->Record.GetOperationId());
        }

        // Wait until all private tablet/range events are sent
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return scheduledRequests.size() == operations.size();
        };
        env.GetRuntime().DispatchEvents(options);

        // Send first request and wait until it is convered into a
        // real operation event (flush_bytes).
        captureScheduledRequests = false;
        env.GetRuntime().Send(scheduledRequests.front().release(), nodeIdx);

        options.CustomFinalCondition = [&]
        {
            return !!flushBytesRequest;
        };
        env.GetRuntime().DispatchEvents(options);

        // Send all other tablet/range op requests. Here is the window between
        // flush_bytes event is sent but the operation is not yet started,
        // hence all the new concrete op events are queued.
        for (ui32 i = 1; i < scheduledRequests.size(); ++i) {
            env.GetRuntime().Send(scheduledRequests[i].release(), nodeIdx);
        }
        // Resend flush_bytes request. After it is handled, the operation
        // is started and new requests are rejected.
        env.GetRuntime().Send(flushBytesRequest.release(), nodeIdx);

        // Wait until all events complete
        options.CustomFinalCondition = [&]
        {
            return completedOperations == operations.size();
        };
        env.GetRuntime().DispatchEvents(options);

        // Ensure that we can check operation status also if it was queued.
        for (const auto& operationId: operationIds) {
            auto status = GetForcedOperationStatus(tablet, operationId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                status->GetStatus(),
                status->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<int>(TStatus::E_COMPLETED),
                static_cast<int>(status->Record.GetOperationStatus()));
        }
    }

    TABLET_TEST(ShouldDumpCompactionRangeBlobs)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, 128_KB, 'a');

        ui32 rangeId = GetMixedRangeIndex(id, 0);

        auto response = tablet.DumpCompactionRange(rangeId);
        UNIT_ASSERT_VALUES_EQUAL(response->Blobs.size(), 1);
    }

    TABLET_TEST(ShouldLoadCompactionMapInBackground)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        TAutoPtr<IEventHandle> loadChunk;
        ui32 loadChunkCount = 0;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    ++loadChunkCount;

                    if (loadChunkCount == 1) {
                        loadChunk = event.Release();
                        return true;
                    }
                }
            }

            return false;
        });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.SendWriteDataRequest(handle, 0, block, 'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        UNIT_ASSERT(loadChunk);
        UNIT_ASSERT_VALUES_EQUAL(1, loadChunkCount);

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.SendCompactionRequest(rangeId);
        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_TRY_AGAIN, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(1, loadChunkCount);

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);
        tablet.SendWriteDataRequest(handle, 0, block, 'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }
        tablet.SendCompactionRequest(rangeId);
        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(2, loadChunkCount);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        // write some more data
        for (ui32 fileNo = 0; fileNo < 3 * NodeGroupSize; ++fileNo) {
            auto id1 = CreateNode(
                tablet,
                TCreateNodeArgs::File(RootNodeId, Sprintf("test%u", fileNo)));
            auto handle1 = CreateHandle(tablet, id1);
            tablet.WriteData(handle1, 0, 2 * BlockGroupSize * block, 'x');
        }

        auto checkCompactionMap = [&] () {
            auto response = tablet.GetStorageStats(10);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(8, stats.GetUsedCompactionRanges());
            UNIT_ASSERT_VALUES_EQUAL(
                1024,
                stats.GetAllocatedCompactionRanges());
            UNIT_ASSERT_VALUES_EQUAL(8, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1656356864 b=16 d=1024 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(0)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1656356865 b=16 d=1024 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(1)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=4283236352 b=16 d=1024 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(2)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=4283236353 b=16 d=1024 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(3)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944064 b=14 d=833 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(4)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=1177944065 b=13 d=832 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(5)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=737148928 b=3 d=192 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(6)));
            UNIT_ASSERT_VALUES_EQUAL(
                "r=737148929 b=3 d=192 g=0",
                CompactionRangeToString(stats.GetCompactionRangeStats(7)));
        };

        checkCompactionMap();

        tablet.RebootTablet();
        tablet.RecoverSession();

        handle = CreateHandle(tablet, id);

        {
            TString expected;
            expected.ReserveAndResize(block);
            memset(expected.begin(), 'a', block);

            auto response = tablet.ReadData(handle, 0, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        UNIT_ASSERT_VALUES_EQUAL(7, loadChunkCount);

        checkCompactionMap();

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldLoadCompactionMapWithLargeRangeIdsInBackground)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TVector<NProtoPrivate::TCompactionRangeStats> ranges;
        NProtoPrivate::TCompactionRangeStats range;
        range.SetRangeId(111);
        range.SetBlobCount(1);
        range.SetDeletionCount(2);
        ranges.push_back(range);
        range.SetRangeId(2222);
        ranges.push_back(range);
        range.SetRangeId(33333);
        ranges.push_back(range);
        range.SetRangeId(Max<ui32>());
        ranges.push_back(range);
        tablet.WriteCompactionMap(ranges);

        TAutoPtr<IEventHandle> loadChunk;
        ui32 loadChunkCount = 0;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    ++loadChunkCount;
                    break;
                }
            }

            return false;
        });

        tablet.RebootTablet();
        tablet.RecoverSession();

        UNIT_ASSERT_VALUES_EQUAL(2, loadChunkCount);

        auto response = tablet.GetStorageStats(10);
        const auto& stats = response->Record.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(4, stats.GetUsedCompactionRanges());
        UNIT_ASSERT_VALUES_EQUAL(
            1024,
            stats.GetAllocatedCompactionRanges());
        UNIT_ASSERT_VALUES_EQUAL(4, stats.CompactionRangeStatsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "r=111 b=1 d=2 g=0",
            CompactionRangeToString(stats.GetCompactionRangeStats(0)));
        UNIT_ASSERT_VALUES_EQUAL(
            "r=2222 b=1 d=2 g=0",
            CompactionRangeToString(stats.GetCompactionRangeStats(1)));
        UNIT_ASSERT_VALUES_EQUAL(
            "r=33333 b=1 d=2 g=0",
            CompactionRangeToString(stats.GetCompactionRangeStats(2)));
        UNIT_ASSERT_VALUES_EQUAL(
            "r=4294967295 b=1 d=2 g=0",
            CompactionRangeToString(stats.GetCompactionRangeStats(3)));
    }

    TABLET_TEST(
        ShouldRejectOverlappingWriteWithUnconfirmedDataDuringCompactionMapLoading)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // Persist one unconfirmed write range so it is recovered after reboot.
        const ui64 commitId =
            tablet.GenerateBlobIds(id, handle, 0, block)->Record.GetCommitId();
        Y_UNUSED(commitId);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto stats = GetStorageStats(tablet);
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetUnconfirmedDataCount());
        }

        bool intercepted = false;
        TAutoPtr<IEventHandle> loadChunk;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkRequest: {
                        if (!intercepted) {
                            intercepted = true;
                            loadChunk = event.Release();
                            return true;
                        }
                    }
                }

                return false;
            });

        tablet.RebootTablet();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);

        UNIT_ASSERT(loadChunk);

        tablet.SendWriteDataRequest(handle, 0, block, 'a', id);
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                "write overlaps with unconfirmed recovery data",
                response->GetErrorReason());
        }

        tablet.SendWriteDataRequest(handle, block, block, 'b', id);
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                "compaction state not loaded yet",
                response->GetErrorReason());
        }
    }

    TABLET_TEST(
        ShouldRejectOverlappingReadWithUnconfirmedDataDuringCompactionMapLoading)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // Persist one unconfirmed write range so it is recovered after reboot.
        const ui64 commitId =
            tablet.GenerateBlobIds(id, handle, 0, block)->Record.GetCommitId();
        Y_UNUSED(commitId);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto stats = GetStorageStats(tablet);
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetUnconfirmedDataCount());
        }

        bool intercepted = false;
        TAutoPtr<IEventHandle> loadChunk;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkRequest: {
                        if (!intercepted) {
                            intercepted = true;
                            loadChunk = event.Release();
                            return true;
                        }
                    }
                }

                return false;
            });

        tablet.RebootTablet();
        tablet.RecoverSession();
        handle = CreateHandle(tablet, id);

        UNIT_ASSERT(loadChunk);

        tablet.SendReadDataRequest(handle, 0, block, id);
        {
            auto response = tablet.RecvReadDataResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_C(
                response->GetErrorReason().find(
                    "read overlaps with unconfirmed recovery data") !=
                    TString::npos,
                response->GetErrorReason());
        }
    }

    TABLET_TEST(ShouldEnqueueAllRangesForCrossBoundaryWriteDuringCompactionLoad)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        TAutoPtr<IEventHandle> loadChunk;
        ui32 loadChunkCount = 0;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkRequest: {
                        ++loadChunkCount;

                        if (loadChunkCount == 1) {
                            loadChunk = event.Release();
                            return true;
                        }
                    }
                }

                return false;
            });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // Verify blocks at BlockGroupSize boundary fall into different ranges
        ui32 rangeId1 = GetMixedRangeIndex(id, BlockGroupSize - 1);
        ui32 rangeId2 = GetMixedRangeIndex(id, BlockGroupSize);
        UNIT_ASSERT_VALUES_UNEQUAL(rangeId1, rangeId2);

        tablet.SendWriteDataRequest(
            handle,
            (BlockGroupSize - 1) * block,
            2 * block,
            'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        UNIT_ASSERT(loadChunk);
        UNIT_ASSERT_VALUES_EQUAL(1, loadChunkCount);

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);

        tablet.SendWriteDataRequest(
            handle,
            (BlockGroupSize - 1) * block,
            2 * block,
            'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // Run compaction to ensure all pending events are processed
        tablet.SendCompactionRequest(rangeId1);
        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(3, loadChunkCount);

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldRejectGenerateBlobIdsForUnloadedRangeDuringCompactionLoad)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        TAutoPtr<IEventHandle> loadChunk;
        ui32 loadChunkCount = 0;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);

                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::
                        EvLoadCompactionMapChunkRequest: {
                        ++loadChunkCount;

                        if (loadChunkCount == 1) {
                            loadChunk = event.Release();
                            return true;
                        }
                    }
                }

                return false;
            });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        UNIT_ASSERT(loadChunk);
        UNIT_ASSERT_VALUES_EQUAL(1, loadChunkCount);

        tablet.SendGenerateBlobIdsRequest(id, handle, 0, block);
        {
            auto response = tablet.RecvGenerateBlobIdsResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                "compaction state not loaded yet",
                response->GetErrorReason());
        }

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);

        tablet.SendGenerateBlobIdsRequest(id, handle, 0, block);
        {
            auto response = tablet.RecvGenerateBlobIdsResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        // Run compaction to ensure all pending events are processed
        tablet.SendCompactionRequest(GetMixedRangeIndex(id, 0));
        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_FALSE,
                response->GetStatus(),
                response->GetErrorReason());
        }

        // The rejected GenerateBlobIds enqueues an out-of-order load of its
        // range on top of the in-order one
        UNIT_ASSERT_VALUES_EQUAL(2, loadChunkCount);

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldNotAllowTruncateDuringCompactionMapLoading)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        bool intercepted = false;
        TAutoPtr<IEventHandle> loadChunk;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    if (!intercepted) {
                        intercepted = true;
                        loadChunk = event.Release();
                        return true;
                    }
                }
            }

            return false;
        });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        // testing file size change - may trigger compaction map update via a
        // truncate call
        TSetNodeAttrArgs args(id);
        args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        args.SetSize(4 * block);
        tablet.SendSetNodeAttrRequest(args);
        {
            auto response = tablet.RecvSetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        // testing some other requests that can potentially trigger compaction
        // map update
        tablet.SendAllocateDataRequest(0, 0, 0, 0);
        {
            auto response = tablet.RecvAllocateDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        tablet.SendDestroyCheckpointRequest("c");
        {
            auto response = tablet.RecvDestroyCheckpointResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        tablet.SendDestroyHandleRequest(0);
        {
            auto response = tablet.RecvDestroyHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        tablet.SendDestroySessionInternalRequest(0);
        {
            auto response = tablet.RecvDestroySessionInternalResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        tablet.SendUnlinkNodeRequest(0, "", false);
        {
            auto response = tablet.RecvUnlinkNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        tablet.SendZeroRangeRequest(0, 0, 0);
        {
            auto response = tablet.RecvZeroRangeResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        // checking that our state wasn't changed
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 0);
        }

        UNIT_ASSERT(loadChunk);

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);

        // compaction map should be loaded now - SetNodeAttr should succeed
        tablet.SendSetNodeAttrRequest(args);
        {
            auto response = tablet.RecvSetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // we have some used blocks now
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedBlocksCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 0);
        }

        intercepted = false;

        tablet.RebootTablet();
        tablet.RecoverSession();

        // truncate to 0 size should not succeed before compaction map gets
        // loaded as well
        args.SetSize(0);
        tablet.SendSetNodeAttrRequest(args);
        {
            auto response = tablet.RecvSetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        // state not changed
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedBlocksCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 0);
        }

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);
        // compaction map loaded - truncate request allowed
        tablet.SendSetNodeAttrRequest(args);
        {
            auto response = tablet.RecvSetNodeAttrResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // we should see some deletion markers now
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletionMarkersCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedBlocksCount(), 0);
            // we have some deletion markers in one of the ranges now
            UNIT_ASSERT_VALUES_EQUAL(stats.GetUsedCompactionRanges(), 1);
        }
    }

    TABLET_TEST(ShouldDeduplicateOutOfOrderCompactionMapChunkLoads)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        TVector<TEvIndexTabletPrivate::TLoadCompactionMapChunkRequest> requests;
        TAutoPtr<IEventHandle> loadChunk;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, TAutoPtr<IEventHandle>& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    using TEv =
                        TEvIndexTabletPrivate::TEvLoadCompactionMapChunkRequest;
                    requests.push_back(*event->Get<TEv>());

                    if (requests.size() == 1) {
                        loadChunk = event.Release();
                        return true;
                    }
                }
            }

            return false;
        });

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        for (ui32 i = 0; i < 10; ++i) {
            tablet.SendWriteDataRequest(handle, 0, block, 'a');
            {
                auto response = tablet.RecvWriteDataResponse();
                UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
            }
        }

        UNIT_ASSERT(loadChunk);
        UNIT_ASSERT_VALUES_EQUAL(1, requests.size());

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);

        // Page faults can reschedule the load transaction. Wait for both the
        // initial chunk and the queued out-of-order chunk before retrying the
        // write, which is rejected while its compaction state is not loaded.
        NActors::TDispatchOptions options;
        options.FinalEvents.emplace_back(
            TEvIndexTabletPrivate::EvLoadCompactionMapChunkResponse,
            2);
        env.GetRuntime().DispatchEvents(options);

        tablet.SendWriteDataRequest(handle, 0, block, 'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(2, requests.size());
    }

    TABLET_TEST_16K(BackgroundOperationsShouldNotGetStuckForeverDuringCompactionMapLoading)
    {
        const auto block = tabletConfig.BlockSize;
        const auto thresholdInBlobs = 8;
        const auto threshold = thresholdInBlobs * DefaultBlockSize / block;

        NProto::TStorageConfig storageConfig;
        // hard to test anything apart from Compaction - it shares
        // EOperationState with Cleanup and FlushBytes
        storageConfig.SetCompactionThreshold(threshold);
        // Flush has a separate EOperationState
        storageConfig.SetFlushThreshold(1);
        storageConfig.SetLoadedCompactionRangesPerTx(2);
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // generating at least one compaction range
        tablet.WriteData(handle, 0, block, 'a');

        TAutoPtr<IEventHandle> loadChunk;
        ui32 loadChunkCount = 0;
        ui32 flushCount = 0;
        ui32 compactionCount = 0;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvFlushRequest: {
                    ++flushCount;
                    break;
                }

                case TEvIndexTabletPrivate::EvCompactionRequest: {
                    ++compactionCount;
                    break;
                }

                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    ++loadChunkCount;

                    // catching the second chunk - first one should be loaded
                    // so that we are able to write (and thus trigger our
                    // background ops)
                    if (loadChunkCount == 2) {
                        loadChunk = event.Release();
                        return true;
                    }
                }
            }

            return false;
        });

        // rebooting to trigger compaction map reloading
        tablet.RebootTablet();
        tablet.RecoverSession();

        handle = CreateHandle(tablet, id);

        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(loadChunk);
        UNIT_ASSERT_VALUES_EQUAL(2, loadChunkCount);

        // this write should succeed - it targets the range that should be
        // loaded at this point of time
        tablet.SendWriteDataRequest(handle, 0, block, 'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // Flush should've been triggered and its operation state should've
        // been reset to Idle
        UNIT_ASSERT_VALUES_EQUAL(1, flushCount);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(EOperationState::Idle),
                static_cast<ui32>(stats.GetFlushState()));
        }

        // this write should succeed - it targets the range that should be
        // loaded at this point of time
        for (ui32 i = 0; i < thresholdInBlobs - 1; ++i) {
            tablet.SendWriteDataRequest(handle, 0, 2 * block, 'a');
            {
                auto response = tablet.RecvWriteDataResponse();
                UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
            }
        }

        // Compaction should've been triggered and its operation state should've
        // been reset to Idle
        UNIT_ASSERT_VALUES_EQUAL(1, compactionCount);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(EOperationState::Idle),
                static_cast<ui32>(stats.GetBlobIndexOpState()));
        }

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(FlushShouldNotGetStuckBecauseOfFlushBytesDuringCompactionMapLoading)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetFlushThreshold(4_KB);
        storageConfig.SetFlushBytesThreshold(1);
        storageConfig.SetLoadedCompactionRangesPerTx(2);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // generating at least one compaction range
        tablet.WriteData(handle, 0, block, 'a');

        TAutoPtr<IEventHandle> loadChunk;
        ui32 loadChunkCount = 0;
        ui32 flushBytesCount = 0;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvFlushBytesRequest: {
                    ++flushBytesCount;
                    break;
                }

                case TEvIndexTabletPrivate::EvLoadCompactionMapChunkRequest: {
                    ++loadChunkCount;

                    // catching the second chunk - first one should be loaded
                    // so that we are able to write (and thus trigger our
                    // background ops)
                    if (loadChunkCount == 2) {
                        loadChunk = event.Release();
                        return true;
                    }
                }
            }

            return false;
        });

        // rebooting to trigger compaction map reloading
        tablet.RebootTablet();
        tablet.RecoverSession();

        handle = CreateHandle(tablet, id);

        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT(loadChunk);
        UNIT_ASSERT_VALUES_EQUAL(2, loadChunkCount);

        // this write should succeed - it targets the range that should be
        // loaded at this point of time
        tablet.SendWriteDataRequest(handle, 0, 1_KB, 'a');
        {
            auto response = tablet.RecvWriteDataResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // FlushBytes should've been triggered and its operation state should've
        // been reset to Idle, Flush state should also be idle after this
        UNIT_ASSERT_VALUES_EQUAL(1, flushBytesCount);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(EOperationState::Idle),
                static_cast<ui32>(stats.GetBlobIndexOpState()));
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(EOperationState::Idle),
                static_cast<ui32>(stats.GetFlushState()));
        }

        env.GetRuntime().Send(loadChunk.Release(), nodeIdx);
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_16K(ShouldDescribeData)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        // blobs
        tablet.WriteData(handle, 2 * block, 512_KB, '0');
        // fresh bytes
        tablet.WriteData(handle, 2_KB, 1_KB, '1');
        tablet.WriteData(handle, 255_KB, 2_KB, '2');
        // fresh blocks
        tablet.WriteData(handle, block, 4 * block, '3');
        tablet.WriteData(handle, 192_KB, 3 * block, '4');
        tablet.WriteData(handle, 193_KB, 1_KB, '5');
        // more blobs
        tablet.WriteData(handle, 3 * block, 128_KB, '6');

        auto response = tablet.DescribeData(handle, 0, 256_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            512_KB + 2 * block,
            response->Record.GetFileSize());

        const auto& freshRanges = response->Record.GetFreshDataRanges();
        UNIT_ASSERT_VALUES_EQUAL(4, freshRanges.size());

        TString expected;
        expected.ReserveAndResize(1_KB);
        memset(expected.begin(), '1', 1_KB);

        UNIT_ASSERT_VALUES_EQUAL(2_KB, freshRanges[0].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[0].GetContent());

        expected.ReserveAndResize(2 * block);
        memset(expected.begin(), '3', 2 * block);

        UNIT_ASSERT_VALUES_EQUAL(block, freshRanges[1].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[1].GetContent());

        expected.ReserveAndResize(3 * block);
        memset(expected.begin(), '4', 3 * block);
        memset(expected.begin() + 1_KB, '5', 1_KB);

        UNIT_ASSERT_VALUES_EQUAL(192_KB, freshRanges[2].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[2].GetContent());

        expected.ReserveAndResize(1_KB);
        memset(expected.begin(), '2', 1_KB);

        UNIT_ASSERT_VALUES_EQUAL(255_KB, freshRanges[3].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[3].GetContent());

        const auto& blobPieces = response->Record.GetBlobPieces();
        /*
        for (const auto& p: blobPieces) {
            Cerr << LogoBlobIDFromLogoBlobID(p.GetBlobId())
                << " " << p.GetBSGroupId() << Endl;

            for (const auto& r: p.GetRanges()) {
                Cerr << r.GetOffset()
                    << " " << r.GetBlobOffset()
                    << " " << r.GetLength() << Endl;
            }
        }
        */
        UNIT_ASSERT_VALUES_EQUAL(2, blobPieces.size());

        const auto blobId0 =
            LogoBlobIDFromLogoBlobID(blobPieces[0].GetBlobId());
        UNIT_ASSERT_VALUES_EQUAL(tabletId, blobId0.TabletID());
        UNIT_ASSERT_VALUES_EQUAL(2, blobId0.Generation());
        UNIT_ASSERT_VALUES_EQUAL(4, blobId0.Step());
        UNIT_ASSERT_VALUES_EQUAL(3, blobId0.Channel());
        UNIT_ASSERT_VALUES_EQUAL(0, blobId0.Cookie());
        UNIT_ASSERT_VALUES_EQUAL(0, blobId0.PartId());
        UNIT_ASSERT_VALUES_EQUAL(0, blobPieces[0].GetBSGroupId());

        UNIT_ASSERT_VALUES_EQUAL(2, blobPieces[0].RangesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            3 * block + 128_KB,
            blobPieces[0].GetRanges(0).GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            block + 128_KB,
            blobPieces[0].GetRanges(0).GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            192_KB - 128_KB - 3 * block,
            blobPieces[0].GetRanges(0).GetLength());
        UNIT_ASSERT_VALUES_EQUAL(
            3 * block + 192_KB,
            blobPieces[0].GetRanges(1).GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            block + 192_KB,
            blobPieces[0].GetRanges(1).GetBlobOffset());
        // blob ranges and fresh byte ranges may intersect - the client should
        // prioritize fresh byte ranges
        // so ideally the length should be 255_KB - 3 * block - 192_KB, but
        // returning 256_KB instead of 255_KB is also valid
        UNIT_ASSERT_VALUES_EQUAL(
            256_KB - 3 * block - 192_KB,
            blobPieces[0].GetRanges(1).GetLength());

        const auto blobId1 =
            LogoBlobIDFromLogoBlobID(blobPieces[1].GetBlobId());
        UNIT_ASSERT_VALUES_EQUAL(tabletId, blobId1.TabletID());
        UNIT_ASSERT_VALUES_EQUAL(2, blobId1.Generation());
        UNIT_ASSERT_VALUES_EQUAL(11, blobId1.Step());
        // 4_KB block leads to 4 blobs, 16_KB block leads to 2 blobs => this
        // blob becomes blob #4 => we start from channel #3, write our 1st blob
        // to it, next blob goes to channel #4, then #5 and the 4th blob goes
        // to the channel #6
        UNIT_ASSERT_VALUES_EQUAL(block == 4_KB ? 6 : 4, blobId1.Channel());
        UNIT_ASSERT_VALUES_EQUAL(0, blobId1.Cookie());
        UNIT_ASSERT_VALUES_EQUAL(0, blobId1.PartId());
        UNIT_ASSERT_VALUES_EQUAL(0, blobPieces[1].GetBSGroupId());

        UNIT_ASSERT_VALUES_EQUAL(1, blobPieces[1].RangesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            3 * block,
            blobPieces[1].GetRanges(0).GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            blobPieces[1].GetRanges(0).GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            128_KB,
            blobPieces[1].GetRanges(0).GetLength());

        // TODO: properly test BSGroupId
    }

    TABLET_TEST_16K(ShouldDescribeDataOnlyInTheRequestedRange)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        // blobs
        tablet.WriteData(handle, 0, 128_KB, '0');               // outside
        tablet.WriteData(handle, 128_KB, 128_KB, '1');          // inside
        tablet.WriteData(handle, 256_KB, 128_KB, '2');          // outside
        tablet.WriteData(handle, 384_KB, 128_KB, '3');          // outside
        // fresh bytes
        tablet.WriteData(handle, 0, 1_KB, '4');                 // outside
        tablet.WriteData(handle, 128_KB, 1_KB, '5');            // inside
        tablet.WriteData(handle, 256_KB, 1_KB, '6');            // outside
        // fresh blocks
        tablet.WriteData(handle, block, block, '7');            // outside
        tablet.WriteData(handle, 128_KB + block, block, '8');   // inside
        tablet.WriteData(handle, 256_KB + block, block, '9');   // outside

        auto response = tablet.DescribeData(handle, 128_KB, 128_KB);
        UNIT_ASSERT_VALUES_EQUAL(512_KB, response->Record.GetFileSize());

        const auto& freshRanges = response->Record.GetFreshDataRanges();
        UNIT_ASSERT_VALUES_EQUAL(2, freshRanges.size());

        TString expected;
        expected.ReserveAndResize(1_KB);
        memset(expected.begin(), '5', 1_KB);

        UNIT_ASSERT_VALUES_EQUAL(128_KB, freshRanges[0].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[0].GetContent());

        expected.ReserveAndResize(block);
        memset(expected.begin(), '8', block);

        UNIT_ASSERT_VALUES_EQUAL(128_KB + block, freshRanges[1].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[1].GetContent());

        const auto& blobPieces = response->Record.GetBlobPieces();
        UNIT_ASSERT_VALUES_EQUAL(1, blobPieces.size());

        const auto blobId0 =
            LogoBlobIDFromLogoBlobID(blobPieces[0].GetBlobId());
        UNIT_ASSERT_VALUES_EQUAL(tabletId, blobId0.TabletID());
        UNIT_ASSERT_VALUES_EQUAL(2, blobId0.Generation());
        UNIT_ASSERT_VALUES_EQUAL(6, blobId0.Step());
        UNIT_ASSERT_VALUES_EQUAL(4, blobId0.Channel());
        UNIT_ASSERT_VALUES_EQUAL(0, blobId0.Cookie());
        UNIT_ASSERT_VALUES_EQUAL(0, blobId0.PartId());
        UNIT_ASSERT_VALUES_EQUAL(0, blobPieces[0].GetBSGroupId());

        UNIT_ASSERT_VALUES_EQUAL(2, blobPieces[0].RangesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            128_KB,
            blobPieces[0].GetRanges(0).GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            blobPieces[0].GetRanges(0).GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            block,
            blobPieces[0].GetRanges(0).GetLength());
        UNIT_ASSERT_VALUES_EQUAL(
            128_KB + 2 * block,
            blobPieces[0].GetRanges(1).GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            2 * block,
            blobPieces[0].GetRanges(1).GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(
            128_KB - 2 * block,
            blobPieces[0].GetRanges(1).GetLength());
    }

    TABLET_TEST_16K(ShouldDescribePureFreshBytes)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        // we need to write at the end of the block since writing at the
        // beginning will allow the tablet to write a whole fresh block
        tablet.WriteData(handle, 128_KB + block - 1_KB, 1_KB, '1');
        // ensuring that we have actually written fresh bytes, not blocks
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 1_KB);
        }

        auto response = tablet.DescribeData(handle, 128_KB, 128_KB);
        UNIT_ASSERT_VALUES_EQUAL(128_KB + block, response->Record.GetFileSize());

        const auto& freshRanges = response->Record.GetFreshDataRanges();
        UNIT_ASSERT_VALUES_EQUAL(1, freshRanges.size());

        TString expected;
        expected.ReserveAndResize(1_KB);
        memset(expected.begin(), '1', 1_KB);

        UNIT_ASSERT_VALUES_EQUAL(
            128_KB + block - 1_KB,
            freshRanges[0].GetOffset());
        UNIT_ASSERT_VALUES_EQUAL(expected, freshRanges[0].GetContent());

        const auto& blobPieces = response->Record.GetBlobPieces();
        UNIT_ASSERT_VALUES_EQUAL(0, blobPieces.size());
    }

    TABLET_TEST(ShouldHandleErrorDuringDescribeData)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 invalidHandle = 111;
        tablet.SendDescribeDataRequest(invalidHandle, 0, 256_KB);
        auto response = tablet.RecvDescribeDataResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            ErrorInvalidHandle(invalidHandle).GetCode(),
            response->GetStatus(),
            response->GetErrorReason());
    }

    TABLET_TEST_16K(ShouldDescribeDataUsingReadAhead)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetReadAheadCacheRangeSize(1_MB);
        storageConfig.SetReadAheadCacheMaxResultsPerNode(32);
        TTestEnv env(testEnvConfig, storageConfig);
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        ui32 mbs = 32;
        for (ui32 i = 0; i < mbs; ++i) {
            tablet.WriteData(handle, i * 1_MB, 1_MB, '0');
        }

        for (ui32 i = 0; i < mbs * 8; ++i) {
            const ui64 len = 128_KB;
            const ui64 offset = i * len;
            auto response = tablet.DescribeData(handle, offset, len);
            UNIT_ASSERT_VALUES_EQUAL(
                1_MB * mbs,
                response->Record.GetFileSize());

            const auto& blobPieces = response->Record.GetBlobPieces();
            for (const auto& p: blobPieces) {
                UNIT_ASSERT_VALUES_EQUAL(1, p.RangesSize());
                UNIT_ASSERT_VALUES_EQUAL(offset, p.GetRanges(0).GetOffset());
                UNIT_ASSERT_VALUES_EQUAL(len, p.GetRanges(0).GetLength());
            }
        }

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        {
            TTestRegistryVisitor visitor;
            // clang-format off
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{
                    {"sensor", "ReadAheadCacheHitCount"},
                    {"filesystem", "test"}
                // first MB not in cache, first 128_KB of each of the next MBs not
                // in cache as well
                }, (mbs - 1) * 7},
                {{
                    {"sensor", "ReadAheadCacheNodeCount"},
                    {"filesystem", "test"}
                }, 1},
            });
            // clang-format on
        }

        // cache invalidation
        tablet.WriteData(handle, 32_MB, 1_MB, '0');

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        {
            TTestRegistryVisitor visitor;
            // clang-format off
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{
                    {"sensor", "ReadAheadCacheNodeCount"},
                    {"filesystem", "test"}
                }, 0},
            });
            // clang-format on
        }
    }

    void DoTestShouldHandleFakeDescribeData(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig,
        ui32 fakeDescribeDataLatencyUs)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetFakeDescribeDataEnabled(true);
        storageConfig.SetFakeDescribeDataLatencyUs(
            fakeDescribeDataLatencyUs);

        TTestEnv env(testEnvConfig, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TDynamicCountersPtr counters = new TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto fakeDescribeDataHappened = counters->GetCounter(
            "AppCriticalEvents/FakeDescribeDataHappened",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, fakeDescribeDataHappened->Val());

        auto response = tablet.DescribeData(0, 0, 256_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            1_GB,
            response->Record.GetFileSize());
        UNIT_ASSERT(response->Record.GetFakeResponse());

        const auto& blobPieces = response->Record.GetBlobPieces();
        UNIT_ASSERT_VALUES_EQUAL(4, blobPieces.size());

        UNIT_ASSERT_VALUES_EQUAL(1, fakeDescribeDataHappened->Val());

        // an unaligned request - RequestBytes should report the requested
        // length, not the block-aligned one
        tablet.DescribeData(0, 1, 100);

        UNIT_ASSERT_VALUES_EQUAL(2, fakeDescribeDataHappened->Val());

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        {
            TTestRegistryVisitor visitor;
            // clang-format off
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{
                    {"sensor", "Count"},
                    {"request", "DescribeData"},
                    {"filesystem", "test"}
                }, 2},
                {{
                    {"sensor", "RequestBytes"},
                    {"request", "DescribeData"},
                    {"filesystem", "test"}
                }, static_cast<i64>(256_KB + 100)},
                // fake responses are not served from the read-ahead cache
                {{
                    {"sensor", "ReadAheadCacheHitCount"},
                    {"filesystem", "test"}
                }, 0},
            });
            // clang-format on
        }
    }

    TABLET_TEST_16K(ShouldHandleFakeDescribeData)
    {
        // Zero is a special value
        DoTestShouldHandleFakeDescribeData(tabletConfig, testEnvConfig, 0);
        DoTestShouldHandleFakeDescribeData(tabletConfig, testEnvConfig, 100);
        DoTestShouldHandleFakeDescribeData(tabletConfig, testEnvConfig, 1000);
    }

    // See #2737 for more details
    TABLET_TEST_16K(ReadAheadCacheShouldNotBeAffectedByConcurrentModifications)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetReadAheadCacheRangeSize(1_MB);
        storageConfig.SetReadAheadCacheMaxResultsPerNode(32);
        TTestEnv env(testEnvConfig, storageConfig);
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        for (ui32 i = 0; i < 2; ++i) {
            tablet.WriteData(handle, i * 1_MB, 1_MB, '0');
        }

        for (ui32 i = 0; i < 7; ++i) {
            const ui64 len = 128_KB;
            const ui64 offset = i * len;
            auto response = tablet.DescribeData(handle, offset, len);
        }
        // The next describe data will trigger ReadAhead cache population

        auto& runtime = env.GetRuntime();
        TAutoPtr<IEventHandle> rwTxPutRequest;

        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPut:
                        if (!rwTxPutRequest) {
                            rwTxPutRequest = std::move(event);
                            return true;
                        }
                }
                return false;
            });

        // Execute stage of RW tx will produce a TEvPut request, which is
        // dropped to postpone the completion of the transaction
        tablet.SendSetNodeAttrRequest(TSetNodeAttrArgs(RootNodeId).SetUid(2));
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return rwTxPutRequest != nullptr;
            }});

        // Now the DescribeData operation is supposed to start a new transaction
        // and hang because it accesses the same data as the previous one. This
        // operation has a potential to populate the node attributes cache
        tablet.SendDescribeDataRequest(handle, 1_MB - 128_KB, 128_KB);

        tablet.AssertSetNodeAttrNoResponse();
        tablet.AssertDescribeDataNoResponse();

        // However, Prepare stages are already completed, and GetNodeAttr has
        // stale data in its structure

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);

        // Now let's start the new transaction that will clear the file by
        // setting its size to 0
        tablet.SendSetNodeAttrRequest(TSetNodeAttrArgs(id).SetSize(0));

        runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(2));

        // Let us complete the initial transaction that will release the lock
        // and let the DescribeData operation to proceed
        runtime.Send(rwTxPutRequest.Release(), nodeIdx);

        // Now the initial SetNodeAttr should complete
        tablet.RecvSetNodeAttrResponse();
        // The DescribeData operation should also complete
        tablet.RecvDescribeDataResponse();
        // The SetNodeAttr operation should also complete
        tablet.RecvSetNodeAttrResponse();

        // The ReadAhead cache should not give faulty results. If the cache is
        // not invalidated, the DescribeData operation will return stale data
        auto response = tablet.DescribeData(handle, 1_MB, 128_KB);

        UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetFileSize());
        UNIT_ASSERT_VALUES_EQUAL(0, response->Record.FreshDataRangesSize());
    }

    void DoTestWriteRequestCancellationOnTabletReboot(
        const TFileSystemConfig& tabletConfig,
        const TTestEnvConfig& testEnvConfig)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.SendRequest(
            tablet.CreateWriteDataRequest(handle, 0, tabletConfig.BlockSize, 'a'));

        bool putSeen = false;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvPutResult: {
                    putSeen = true;
                    return true;
                }
            }

            return false;
        });

        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return putSeen;
        };
        env.GetRuntime().DispatchEvents(options);

        tablet.RebootTablet();

        auto response = tablet.RecvWriteDataResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(
            "tablet is shutting down",
            response->GetErrorReason());
    }

    TABLET_TEST(ShouldCancelWriteRequestsIfTabletIsRebooted)
    {
        DoTestWriteRequestCancellationOnTabletReboot(
            tabletConfig,
            testEnvConfig);
    }

    TABLET_TEST(ShouldCancelReadRequestsIfTabletIsRebooted)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, 1_MB, '0');
        tablet.Flush();

        tablet.SendRequest(
            tablet.CreateReadDataRequest(handle, 0, tabletConfig.BlockSize));

        bool getSeen = false;
        bool failGet = true;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvGetResult: {
                    if (failGet) {
                        getSeen = true;
                        return true;
                    }
                }
            }

            return false;
        });

        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return getSeen;
        };

        env.GetRuntime().DispatchEvents(options);

        failGet = false;
        tablet.RebootTablet();

        auto response = tablet.RecvReadDataResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(
            "tablet is shutting down",
            response->GetErrorReason());
    }

#define CHECK_GENERATED_BLOB(offset, length, expected)                       \
    {                                                                        \
        ui64 currentOffset = offset;                                         \
        TVector<ui64> expectedSizes = expected;                              \
        auto blobs = tablet.GenerateBlobIds(node, handle, offset, length);   \
        auto commitId = blobs->Record.GetCommitId();                         \
        const auto [generation, step] = ParseCommitId(commitId);             \
        UNIT_ASSERT_VALUES_EQUAL(                                            \
            blobs->Record.BlobsSize(),                                       \
            expectedSizes.size());                                           \
        for (size_t i = 0; i < expectedSizes.size(); ++i) {                  \
            auto generatedBlob = blobs->Record.GetBlobs(i);                  \
            auto blob = LogoBlobIDFromLogoBlobID(generatedBlob.GetBlobId()); \
            UNIT_ASSERT_VALUES_EQUAL(blob.BlobSize(), expectedSizes[i]);     \
            UNIT_ASSERT_VALUES_EQUAL(blob.Generation(), generation);         \
            UNIT_ASSERT_VALUES_EQUAL(blob.Step(), step);                     \
            UNIT_ASSERT_VALUES_EQUAL(blob.Cookie(), i);                      \
            UNIT_ASSERT_VALUES_EQUAL(                                        \
                generatedBlob.GetOffset(),                                   \
                currentOffset);                                              \
            currentOffset += expectedSizes[i];                               \
        }                                                                    \
    }

    TABLET_TEST(ShouldGenerateBlobIds)
    {
        auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto node =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, node);

        CHECK_GENERATED_BLOB(0, block, TVector<ui64>{block});
        CHECK_GENERATED_BLOB(block, block, TVector<ui64>{block});
        CHECK_GENERATED_BLOB(3 * block, 2 * block, TVector<ui64>{2 * block});
        CHECK_GENERATED_BLOB(
            BlockGroupSize * block / 2,
            block * BlockGroupSize,
            (TVector<ui64>{
                BlockGroupSize * block / 2,
                BlockGroupSize * block / 2}));
        CHECK_GENERATED_BLOB(
            3 * block * BlockGroupSize,
            3 * block * BlockGroupSize,
            (TVector<ui64>{
                block * BlockGroupSize,
                block * BlockGroupSize,
                block * BlockGroupSize}));
        CHECK_GENERATED_BLOB(
            block,
            2 * block * BlockGroupSize,
            (TVector<ui64>{
                block * (BlockGroupSize - 1),
                block * BlockGroupSize,
                block}));
    }

#undef CHECK_GENERATED_BLOB

    TABLET_TEST(ShouldAcquireLockForCollectGarbageOnGenerateBlobIds)
    {
        auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto moveBarrier = [&tablet, block]
        {
            auto node =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
            ui64 handle = CreateHandle(tablet, node);
            tablet.WriteData(handle, 0, block, 'a');
            tablet.Flush();
            tablet.DestroyHandle(handle);
            tablet.UnlinkNode(RootNodeId, "test", false);
            tablet.CollectGarbage();
        };
        moveBarrier();

        ui64 lastCollectGarbage = 0;
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            lastCollectGarbage = stats.GetLastCollectCommitId();
        }
        UNIT_ASSERT_GT(lastCollectGarbage, 0);

        auto node =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        ui64 handle = CreateHandle(tablet, node);

        auto blobs = tablet.GenerateBlobIds(node, handle, 0, block);
        auto commitId = blobs->Record.GetCommitId();

        moveBarrier();
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_LE(stats.GetLastCollectCommitId(), commitId);
        }

        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(15));

        moveBarrier();
        // After the GenerateBlobIdsReleaseCollectBarrierTimeout has passed, we
        // can observe that the last collect garbage has moved beyond the commit
        // id of the generated blob.
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_GT(stats.GetLastCollectCommitId(), commitId);
        }

        // Now we validate that the barrier is released even if the TX fails
        TVector<NKikimr::TLogoBlobID> blobIds;

        NProto::TError error;
        error.SetCode(E_REJECTED);

        auto filter = [&](auto& runtime, auto& event)
        {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvPutResult: {
                    using TResponse = TEvBlobStorage::TEvPutResult;
                    auto* msg = event->template Get<TResponse>();
                    if (msg->Id.Channel() >= TIndexTabletSchema::DataChannel) {
                        blobIds.push_back(msg->Id);
                    }
                    return false;
                }
                case TEvIndexTabletPrivate::EvWriteBlobResponse: {
                    using TResponse =
                        TEvIndexTabletPrivate::TEvWriteBlobResponse;
                    auto* msg = event->template Get<TResponse>();
                    auto& e = const_cast<NProto::TError&>(msg->Error);
                    e.SetCode(E_REJECTED);
                    return false;
                }
            }

            return false;
        };

        env.GetRuntime().SetEventFilter(filter);

        auto generateResult =
            tablet.GenerateBlobIds(node, handle, 0, block * BlockGroupSize);
        commitId = generateResult->Record.GetCommitId();

        // intercepted blob was successfully written to BlobStorage, yet the
        // following operation is expected to fail
        tablet.AssertWriteDataFailed(handle, 0, block * BlockGroupSize, 'x');

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);

        // because we use handle + 1 instead of handle, it is expected that the
        // handler will fail will fail
        tablet.AssertAddDataFailed(
            node,
            handle + 1,
            0,
            block * BlockGroupSize,
            blobIds,
            commitId);

        moveBarrier();
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            // We expect that upon failre the barrier was released, thus moving
            // the last collect garbage beyond the commit id of the issued blob
            UNIT_ASSERT_GT(stats.GetLastCollectCommitId(), commitId);
        }

        node =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test3"));
        handle = CreateHandle(tablet, node, "", TCreateHandleArgs::RDNLY);


        // now we do the same thing, but expect HandleAddData to execute tx, yet
        // the tx to fail
        generateResult =
            tablet.GenerateBlobIds(node, handle, 0, block * BlockGroupSize);
        commitId = generateResult->Record.GetCommitId();

        tablet.AssertAddDataFailed(
            node,
            handle,
            0,
            block * BlockGroupSize,
            blobIds,
            commitId);

        moveBarrier();
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            // We expect that upon failre the barrier was released, thus moving
            // the last collect garbage beyond the commit id of the issued blob
            UNIT_ASSERT_GT(stats.GetLastCollectCommitId(), commitId);
        }
    }

    TABLET_TEST(ShouldAddData)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        TVector<NKikimr::TLogoBlobID> blobIds;
        bool shouldDropPutResult = true;

        // We can't make direct writes to BlobStorage, so we store the blob ids
        // from an ordinary write and then use them in AddData
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPutResult: {
                        // We intercept all PutResult events in order for tablet
                        // to consider them as written. Nevertheless, these
                        // blobs are already written and we will use them in
                        // AddData
                        auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                        if (msg->Id.Channel() >=
                            TIndexTabletSchema::DataChannel) {
                            blobIds.push_back(msg->Id);
                        }
                        if (shouldDropPutResult) {
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TString data(block * BlockGroupSize * 2, '\0');
        for (size_t i = 0; i < data.size(); ++i) {
            // 77 and 256 are coprimes
            data[i] = static_cast<char>(i % 77);
        }

        tablet.SendWriteDataRequest(handle, 0, data.size(), data.data());
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(blobIds.size(), 2);
        shouldDropPutResult = false;

        // We acquire commitId just so there is something to release on
        // completion
        auto commitId = tablet.GenerateBlobIds(id, handle, 0, block)
                            ->Record.GetCommitId();

        auto id2 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        auto handle2 = CreateHandle(tablet, id2);

        Sort(blobIds.begin(), blobIds.end());

        // Now we try to submit the same blobs for another node
        auto request = tablet.CreateAddDataRequest(
            id2,
            handle2,
            0,
            data.size(),
            blobIds,
            commitId);

        tablet.SendRequest(std::move(request));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(2));

        auto readData = tablet.ReadData(handle2, 0, data.size());

        // After AddData, we should receive AddDataResponse
        auto response = tablet.RecvAddDataResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

        // AddData should correctly update file size
        auto stat = tablet.GetNodeAttr(id2)->Record.GetNode();
        UNIT_ASSERT_VALUES_EQUAL(data.size(), stat.GetSize());

        // Use DescribeData to check that proper blobs were added
        auto describe = tablet.DescribeData(handle2, 0, data.size());
        UNIT_ASSERT_VALUES_EQUAL(describe->Record.BlobPiecesSize(), 2);
        for (auto [i, blobPiece]: Enumerate(describe->Record.GetBlobPieces())) {
            UNIT_ASSERT_VALUES_EQUAL(1, blobPiece.RangesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                i * (block * BlockGroupSize),
                blobPiece.GetRanges(0).GetOffset());
            UNIT_ASSERT_VALUES_EQUAL(0, blobPiece.GetRanges(0).GetBlobOffset());
            UNIT_ASSERT_VALUES_EQUAL(
                block * BlockGroupSize,
                blobPiece.GetRanges(0).GetLength());

            auto blobId = LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId());
            UNIT_ASSERT_VALUES_EQUAL(blobId, blobIds[i]);
        }

        // validate, that no more BlobStorage requests were made
        UNIT_ASSERT_VALUES_EQUAL(blobIds.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(data, readData->Record.GetBuffer());
    }

    TABLET_TEST(ShouldRejectAddDataIfCollectBarrierIsAlreadyReleased)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        TVector<NKikimr::TLogoBlobID> blobIds;

        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPutResult: {
                        auto* msg = event->Get<TEvBlobStorage::TEvPutResult>();
                        if (msg->Id.Channel() >=
                            TIndexTabletSchema::DataChannel) {
                            blobIds.push_back(msg->Id);
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        break;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        TString data(block * BlockGroupSize * 2, 'x');

        tablet.SendWriteDataRequest(handle, 0, data.size(), data.data());
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(blobIds.size(), 2);

        auto commitId = tablet.GenerateBlobIds(id, handle, 0, block)
                            ->Record.GetCommitId();

        // We wait for the collect barrier lease to expire. We expect that the
        // following AddData request will be rejected
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(15));

        auto id2 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        auto handle2 = CreateHandle(tablet, id2);

        Sort(blobIds.begin(), blobIds.end());

        tablet.SendAddDataRequest(
            id2,
            handle2,
            0,
            data.size(),
            blobIds,
            commitId);

        auto response = tablet.RecvAddDataResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
    }

    TABLET_TEST(ShouldAddDataWithUnalignedDataParts)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        TString unalignedHead(1_KB, 'h');
        TString alignedBody(block, 'b');
        TString unalignedTail(2_KB, 't');

        NKikimr::TLogoBlobID blobId;
        ui64 commitId = 0;

        auto writeBlob = [&] () {
            auto gbi = tablet.GenerateBlobIds(id, handle, block, block)->Record;
            UNIT_ASSERT_VALUES_EQUAL(1, gbi.BlobsSize());

            blobId = LogoBlobIDFromLogoBlobID(gbi.GetBlobs(0).GetBlobId());
            commitId = gbi.GetCommitId();
            auto evPut = std::make_unique<TEvBlobStorage::TEvPut>(
                blobId,
                alignedBody,
                TInstant::Max(),
                NKikimrBlobStorage::UserData);
            NKikimr::TActorId proxy =
                MakeBlobStorageProxyID(gbi.GetBlobs(0).GetBSGroupId());
            auto evPutSender = env.GetRuntime().AllocateEdgeActor(proxy.NodeId());
            env.GetRuntime().Send(CreateEventForBSProxy(
                evPutSender,
                proxy,
                evPut.release(),
                blobId.Cookie()));
        };

        writeBlob();

        TVector<NProtoPrivate::TFreshDataRange> unalignedParts;
        {
            NProtoPrivate::TFreshDataRange part;
            part.SetOffset(block - unalignedHead.size());
            part.SetContent(unalignedHead);
            unalignedParts.push_back(part);
            part.SetOffset(block + alignedBody.size());
            part.ClearContent();
            unalignedParts.push_back(part);
        }

        const ui64 offset = block - unalignedHead.size();
        const ui64 len =
            unalignedHead.size() + alignedBody.size() + unalignedTail.size();

        tablet.SendAddDataRequest(
            id,
            handle,
            offset,
            len,
            TVector<NKikimr::TLogoBlobID>({blobId}),
            commitId,
            unalignedParts);

        // one of the parts is empty
        auto response = tablet.RecvAddDataResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetError().GetCode(),
            response->GetErrorReason());

        // setting it
        unalignedParts[1].SetContent(unalignedTail);

        // writing a new blob since prev collect barrier was released after we
        // got the error
        writeBlob();

        // now our request should succeed
        tablet.AddData(
            id,
            handle,
            offset,
            len,
            TVector<NKikimr::TLogoBlobID>({blobId}),
            commitId,
            unalignedParts);

        auto data = tablet.ReadData(handle, offset, len)->Record.GetBuffer();

        // AddData should correctly update file size
        auto stat = tablet.GetNodeAttr(id)->Record.GetNode();
        UNIT_ASSERT_VALUES_EQUAL(
            block + alignedBody.size() + unalignedTail.size(),
            stat.GetSize());
        UNIT_ASSERT_VALUES_EQUAL(
            unalignedHead + alignedBody + unalignedTail,
            data);
    }

    TABLET_TEST(ShouldCollectCountersForBackgroundOps)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetWriteBlobThreshold(2 * block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));
        auto registry = env.GetRegistry();


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        using TLabel = TTestRegistryVisitor::TLabel;
        auto makeLabels = [] (const TString& request, const TString& sensor) {
            return TVector<TLabel>({
                {"sensor", sensor},
                {"request", request},
                {"filesystem", "test"},
            });
        };

        auto makeExpectedLabels = [=] (
            const ui32 compactionOps, const ui32 compactionOpBytes,
            const ui32 cleanupOps, const ui32 cleanupOpBytes,
            const ui32 flushOps, const ui32 flushOpBytes,
            const ui32 flushBytesOps, const ui32 flushBytesOpBytes,
            const ui32 trimBytesOps, const ui32 trimBytesOpBytes,
            const ui32 collectGarbageOps, const ui32 collectGarbageOpBytes)
        {
            return TVector<std::pair<TVector<TLabel>, i64>>({
                {makeLabels("Compaction", "Count"), compactionOps},
                {makeLabels("Compaction", "RequestBytes"), compactionOpBytes},
                {makeLabels("Cleanup", "Count"), cleanupOps},
                {makeLabels("Cleanup", "RequestBytes"), cleanupOpBytes},
                {makeLabels("Flush", "Count"), flushOps},
                {makeLabels("Flush", "RequestBytes"), flushOpBytes},
                {makeLabels("FlushBytes", "Count"), flushBytesOps},
                {makeLabels("FlushBytes", "RequestBytes"), flushBytesOpBytes},
                {makeLabels("TrimBytes", "Count"), trimBytesOps},
                {makeLabels("TrimBytes", "RequestBytes"), trimBytesOpBytes},
                {makeLabels("CollectGarbage", "Count"), collectGarbageOps},
                {makeLabels("CollectGarbage", "RequestBytes"), collectGarbageOpBytes},
            });
        };

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(makeExpectedLabels(
                0, 0,
                0, 0,
                0, 0,
                0, 0,
                0, 0,
                0, 0
            ));
        }

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(makeExpectedLabels(
                0, 0,
                0, 0,
                1, block,
                0, 0,
                0, 0,
                0, 0
            ));
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(makeExpectedLabels(
                1, block,
                0, 0,
                1, block,
                0, 0,
                0, 0,
                0, 0
            ));
        }

        tablet.Cleanup(rangeId);

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(makeExpectedLabels(
                1, block,
                1, block,
                1, block,
                0, 0,
                0, 0,
                0, 0
            ));
        }

        tablet.WriteData(handle, 0, 1_KB, 'a');
        tablet.FlushBytes();

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(makeExpectedLabels(
                1, block,
                1, block,
                1, block,
                1, 1_KB,
                1, 1_KB,
                0, 0
            ));
        }

        tablet.GenerateCommitId();
        tablet.CollectGarbage();

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(makeExpectedLabels(
                1, block,
                1, block,
                1, block,
                1, 1_KB,
                1, 1_KB,
                // 3 x new blobs (flush+compaction+flushbytes results)
                // 2 x garbage blobs (flush+compaction results)
                1, 5 * block
            ));
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldLogBackgroundOpsToProfileLog)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetWriteBlobThreshold(2 * block);

        const auto profileLog = std::make_shared<TTestProfileLog>();
        TTestEnv env(testEnvConfig, std::move(storageConfig), {}, profileLog);
        auto registry = env.GetRegistry();


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block, 'a');
        tablet.Flush();

        const auto* flushRequests =
            profileLog->GetRecords(EFileStoreSystemRequest::Flush);
        UNIT_ASSERT(flushRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, flushRequests->size());
        const auto& flushBlobsInfo = (*flushRequests)[0].Request.GetBlobsInfo();
        UNIT_ASSERT_VALUES_EQUAL(1, flushBlobsInfo.size());
        const auto& flushRanges = flushBlobsInfo[0].GetRanges();
        UNIT_ASSERT_VALUES_EQUAL(1, flushRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(id, flushRanges[0].GetNodeId());

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        const auto* compactionRequests =
            profileLog->GetRecords(EFileStoreSystemRequest::Compaction);
        UNIT_ASSERT(compactionRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, compactionRequests->size());
        const auto& compactionBlobsInfo =
            (*compactionRequests)[0].Request.GetBlobsInfo();
        UNIT_ASSERT_VALUES_EQUAL(1, compactionBlobsInfo.size());
        const auto& compactionRanges = compactionBlobsInfo[0].GetRanges();
        UNIT_ASSERT_VALUES_EQUAL(1, compactionRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(id, compactionRanges[0].GetNodeId());

        tablet.WriteData(handle, 0, block, 'b');

        tablet.Cleanup(rangeId);

        const auto* cleanupRequests =
            profileLog->GetRecords(EFileStoreSystemRequest::Cleanup);
        UNIT_ASSERT(cleanupRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, cleanupRequests->size());
        const auto& cleanupBlobsInfo =
            (*cleanupRequests)[0].Request.GetBlobsInfo();
        UNIT_ASSERT_VALUES_EQUAL(1, cleanupBlobsInfo.size());
        const auto& cleanupRanges = cleanupBlobsInfo[0].GetRanges();
        UNIT_ASSERT_VALUES_EQUAL(1, cleanupRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(id, cleanupRanges[0].GetNodeId());

        tablet.WriteData(handle, 0, 1_KB, 'a');
        tablet.FlushBytes();

        const auto* flushBytesRequests =
            profileLog->GetRecords(EFileStoreSystemRequest::FlushBytes);
        UNIT_ASSERT(flushBytesRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, flushBytesRequests->size());
        const auto& flushBytesBlobsInfo =
            (*flushBytesRequests)[0].Request.GetBlobsInfo();
        UNIT_ASSERT_VALUES_EQUAL(0, flushBytesBlobsInfo.size());
        const auto& flushBytesRanges =
            (*flushBytesRequests)[0].Request.GetRanges();
        UNIT_ASSERT_VALUES_EQUAL(1, flushBytesRanges.size());
        UNIT_ASSERT_VALUES_EQUAL(id, flushBytesRanges[0].GetNodeId());

        tablet.GenerateCommitId();
        tablet.CollectGarbage();

        const auto* collectGarbageRequests =
            profileLog->GetRecords(EFileStoreSystemRequest::CollectGarbage);
        UNIT_ASSERT(collectGarbageRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, collectGarbageRequests->size());
        const auto& collectGarbageRanges =
            (*collectGarbageRequests)[0].Request.GetRanges();
        UNIT_ASSERT_VALUES_EQUAL(0, collectGarbageRanges.size());
        const auto& collectGarbageInfo =
            (*collectGarbageRequests)[0].Request.GetCollectGarbageInfo();
        UNIT_ASSERT_GT(collectGarbageInfo.GetCollectCommitId(), 0);
        UNIT_ASSERT_VALUES_EQUAL(1, collectGarbageInfo.GetNewBlobsCount());
        UNIT_ASSERT_VALUES_EQUAL(0, collectGarbageInfo.GetGarbageBlobsCount());

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldTrimFreshBytesDeletionMarkers)
    {
        const ui64 block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetFlushBytesThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));
        auto registry = env.GetRegistry();


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // initializing the first block to write fresh bytes then
        // otherwise those 1_KB of fresh bytes would be extended to a whole
        // block
        tablet.WriteData(handle, 0, block, 'a');
        tablet.WriteData(handle, 0, 1_KB, 'a');
        tablet.FlushBytes();
        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletedFreshBytesCount(), block);
        }

        tablet.FlushBytes();

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{
                    {"sensor", "RequestBytes"},
                    {"request", "FlushBytes"},
                    {"filesystem", "test"}}, 1_KB},
                {{
                    {"sensor", "Count"},
                    {"request", "FlushBytes"},
                    {"filesystem", "test"}}, 1},
                {{
                    {"sensor", "RequestBytes"},
                    {"request", "TrimBytes"},
                    {"filesystem", "test"}}, static_cast<i64>(block + 1_KB)},
                {{
                    {"sensor", "Count"},
                    {"request", "TrimBytes"},
                    {"filesystem", "test"}}, 2},
            });
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBytesCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDeletedFreshBytesCount(), 0);
        }
    }

    TABLET_TEST(ShouldTrimFreshBytesDeletionMarkersForLargeFiles)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetFlushBytesThreshold(100_GB + 1);

        TTestEnv env(testEnvConfig, std::move(storageConfig));
        auto registry = env.GetRegistry();


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.ZeroRange(handle, 0, 100_GB);
        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesCount());
            UNIT_ASSERT_VALUES_EQUAL(100_GB, stats.GetDeletedFreshBytesCount());
        }

        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletedFreshBytesCount());
        }

        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{
                    {"sensor", "RequestBytes"},
                    {"request", "FlushBytes"},
                    {"filesystem", "test"}}, 0_KB},
                {{
                    {"sensor", "Count"},
                    {"request", "FlushBytes"},
                    {"filesystem", "test"}}, 0},
                {{
                    {"sensor", "RequestBytes"},
                    {"request", "TrimBytes"},
                    {"filesystem", "test"}}, 100_GB},
                {{
                    {"sensor", "Count"},
                    {"request", "TrimBytes"},
                    {"filesystem", "test"}}, 1},
            });
        }
    }

    TABLET_TEST(ShouldCountDudCompactions)
    {
        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Compaction(rangeId);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 0);
        }

        tablet.DestroyHandle(handle);

        auto registry = env.GetRegistry();

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "RequestBytes"},
                {"request", "Compaction"},
                {"filesystem", "test"}}, 0},
            {{
                {"sensor", "Count"},
                {"request", "Compaction"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "DudCount"},
                {"request", "Compaction"},
                {"filesystem", "test"}}, 1},
        });
    }

    TABLET_TEST(ShouldRejectBlobIndexOpsWithProperErrorCodeIfAnotherOpIsRunning)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(2 * block);
        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, 256_KB, '0');

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.SendCompactionRequest(rangeId);
        tablet.SendCleanupRequest(rangeId);

        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.RecvCleanupResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                response->GetStatus(),
                response->GetErrorReason());
        }

        tablet.WriteData(handle, 0, 256_KB, '0');
        tablet.SendCleanupRequest(rangeId);
        tablet.SendCompactionRequest(rangeId);

        {
            auto response = tablet.RecvCleanupResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                response->GetStatus(),
                response->GetErrorReason());
        }

        tablet.WriteData(handle, 0, block, '0');
        tablet.SendFlushRequest();
        tablet.SendFlushBytesRequest();

        {
            auto response = tablet.RecvFlushResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.RecvFlushBytesResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                response->GetStatus(),
                response->GetErrorReason());
        }

        tablet.WriteData(handle, 0, 1_KB, '0');
        tablet.SendFlushBytesRequest();
        tablet.SendCompactionRequest(rangeId);
        tablet.SendCleanupRequest(rangeId);

        {
            auto response = tablet.RecvFlushBytesResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.RecvCleanupResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    TABLET_TEST(CleanupShouldNotInterfereWithCollectGarbage)
    {
        const auto block = tabletConfig.BlockSize;
        tabletConfig.BlockCount = 1'000'000;

        NProto::TStorageConfig storageConfig;

        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetCollectGarbageThreshold(1_GB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");
        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto handle = CreateHandle(tablet, id);

        for (int i = 0; i < 2; i++) {
            tablet.WriteData(handle, 0, BlockGroupSize * block * 3, 'a');
        }

        tablet.Cleanup(GetMixedRangeIndex(id, 0));
        tablet.CollectGarbage();
        tablet.Cleanup(GetMixedRangeIndex(id, BlockGroupSize));

        auto& runtime = env.GetRuntime();

        TAutoPtr<IEventHandle> cleanupCompletion, collectGarbageCompletion;
        // See #652 for more details
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult) {
                    if (!cleanupCompletion) {
                        cleanupCompletion = event.Release();
                    } else if (!collectGarbageCompletion) {
                        collectGarbageCompletion = event.Release();
                    }
                    return true;
                }
                return false;
            });

        tablet.SendCleanupRequest(GetMixedRangeIndex(id, BlockGroupSize * 2));
        tablet.SendCollectGarbageRequest();

        // We wait for both Cleanup and CollectGarbage tx to be completed
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return cleanupCompletion && collectGarbageCompletion;
            }});
        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);

        runtime.Send(cleanupCompletion.Release(), nodeIdx);
        {
            auto response = tablet.RecvCleanupResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        runtime.Send(collectGarbageCompletion.Release(), nodeIdx);
        {
            auto response = tablet.RecvCollectGarbageResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }
    }

    TABLET_TEST(CleanupShouldNotInterfereWithAddData)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // Unlink data to ensure that cleanup will have something to clean up
        tablet.WriteData(handle, 0, block * BlockGroupSize, 'a');
        tablet.UnlinkNode(RootNodeId, "test", false);

        id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        handle = CreateHandle(tablet, id);

        TAutoPtr<IEventHandle> cleanupCompletion;
        bool releaseBarrierEncountered = false;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == TEvTablet::EvCommitResult) {
                    if (!cleanupCompletion) {
                        cleanupCompletion = event.Release();
                    }
                    return true;
                } else if (
                    event->GetTypeRewrite() ==
                    TEvIndexTabletPrivate::EvReleaseCollectBarrier)
                {
                    releaseBarrierEncountered = true;
                }
                return false;
            });

        auto generateBlobIdsResponse =
            tablet.GenerateBlobIds(id, handle, 0, block);

        tablet.SendCleanupRequest(GetMixedRangeIndex(id, 0));

        env.GetRuntime().DispatchEvents(
            TDispatchOptions{
                .CustomFinalCondition = [&]() -> bool
                {
                    return !!cleanupCompletion;
                }});
        TVector<NKikimr::TLogoBlobID> blobIds;
        for (const auto& blob: generateBlobIdsResponse->Record.GetBlobs()) {
            blobIds.push_back(LogoBlobIDFromLogoBlobID(blob.GetBlobId()));
        }

        // Expecting that the original collect barrier is released by the lease
        // expiration
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(15));

        // Adding data to an invalid handle to ensure that collect barrier is
        // released twice
        tablet.AssertAddDataFailed(
            id,
            InvalidHandle,
            0,
            block * BlockGroupSize,
            blobIds,
            generateBlobIdsResponse->Record.GetCommitId());

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        env.GetRuntime().Send(cleanupCompletion.Release(), nodeIdx);

        tablet.RecvCleanupResponse();
    }

    TABLET_TEST(ShouldGenerateCommitId)
    {
        const auto block = tabletConfig.BlockSize;

        TTestEnv env(testEnvConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        ui64 commitId = InvalidCommitId;
        env.GetRuntime().SetEventFilter(
            [&commitId](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvPutResult: {
                        using TResponse = TEvBlobStorage::TEvPutResult;
                        auto* msg = event->template Get<TResponse>();
                        if (msg->Id.Channel() >=
                            TIndexTabletSchema::DataChannel) {
                            commitId = MakeCommitId(
                                msg->Id.Generation(),
                                msg->Id.Step());
                        }
                    }
                }

                return false;
            });
        tablet.WriteData(handle, 0, block * BlockGroupSize, 'a');

        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return commitId != InvalidCommitId;
            }});

        auto response = tablet.GenerateCommitId();
        UNIT_ASSERT_VALUES_EQUAL(commitId + 2, response->CommitId);

        response = tablet.GenerateCommitId();
        UNIT_ASSERT_VALUES_EQUAL(commitId + 3, response->CommitId);

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(CollectGarbageAfterCleanupShouldNotFail)
    {
        const auto block = tabletConfig.BlockSize;
        NProto::TStorageConfig storageConfig;

        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetMinChannelCount(1);

        // ensure that all blobs use the same channel
        testEnvConfig.ChannelCount = TIndexTabletSchema::DataChannel + 1;
        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");
        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto handle = CreateHandle(tablet, id);

        const int size = BlockGroupSize * block;
        for (int i = 0; i < 2; i++) {
            tablet.WriteData(handle, 0, size, 'a' + i);
        }

        auto& runtime = env.GetRuntime();

        TVector<ui64> collectCommitIds;
        runtime.SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCollectGarbage: {
                        auto* msg = event->template Get<
                            TEvBlobStorage::TEvCollectGarbage>();
                        if (msg->Channel >= TIndexTabletSchema::DataChannel) {
                            auto commitId = MakeCommitId(
                                msg->CollectGeneration,
                                msg->CollectStep);
                            collectCommitIds.push_back(commitId);
                        }
                        break;
                    }
                }
                return false;
            });

        {
            auto response = tablet.CollectGarbage();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(1, collectCommitIds.size());

        {
            tablet.Cleanup(GetMixedRangeIndex(id, 0));
            auto response = tablet.CollectGarbage();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        UNIT_ASSERT_VALUES_EQUAL(2, collectCommitIds.size());

        {
            auto readData = tablet.ReadData(handle, 0, size);
            TString data(size, 'b');
            UNIT_ASSERT_VALUES_EQUAL(data, readData->Record.GetBuffer());
        }
    }

    TTestActorRuntimeBase::TEventFilter MakeCollectGarbageFilter(
        ui64 keepCount,
        ui64 doNotKeepCount)
    {
        return [keepCount, doNotKeepCount](auto& runtime, auto& event)
        {
            Y_UNUSED(runtime);
            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvCollectGarbage: {
                    auto* msg =
                        event
                            ->template Get<TEvBlobStorage::TEvCollectGarbage>();
                    if (msg->Channel >= TIndexTabletSchema::DataChannel) {
                        UNIT_ASSERT_VALUES_EQUAL(keepCount, msg->Keep->size());
                        UNIT_ASSERT_VALUES_EQUAL(
                            doNotKeepCount,
                            msg->DoNotKeep->size());
                    }
                    break;
                }
            }
            return false;
        };
    }

    TABLET_TEST(FlushBytesShouldNotInterfereWithCollectGarbage)
    {
        const auto block = tabletConfig.BlockSize;
        NProto::TStorageConfig storageConfig;

        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetMinChannelCount(1);

        // ensure that all blobs use the same channel
        testEnvConfig.ChannelCount = TIndexTabletSchema::DataChannel + 1;
        TTestEnv env(testEnvConfig, std::move(storageConfig));


        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");
        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto handle = CreateHandle(tablet, id);

        const int size = BlockGroupSize * block;
        tablet.WriteData(handle, 0 * size, size, 'a');
        tablet.WriteData(handle, 1 * size, size, 'b');
        tablet.WriteData(handle, 2 * size, size, 'c');
        tablet.WriteData(handle, 2 * size, 1_KB, 'f');
        tablet.WriteData(handle, 0, size, 'd');

        // File contents:
        // [dddddd][bbbbbb][fcccccc]

        auto& runtime = env.GetRuntime();

        runtime.SetEventFilter(MakeCollectGarbageFilter(4, 0));
        tablet.CollectGarbage();
        // left to right: growth of commitId
        //     new        new        new               new     |
        // [    a    ][    b    ][    c    ][fresh][    d    ] |
        //                                                     |
        //                                            lastCollectCommitId

        tablet.Cleanup(GetMixedRangeIndex(id, 0));
        //   garbage                                           |
        // [    a    ][    b    ][    c    ][fresh][    d    ] |
        //                                                     |
        //                                            lastCollectCommitId
        // runtime.SetEventFilter(MakeCollectGarbageFilter(0, 1));

        // during the FlushBytes (if the barrier would have been acquired for
        // the fresh bytes commit Id)
        //
        //   garbage                           |               |
        // [    a    ][    b    ][    c    ][fresh][    d    ] |
        //                                     |               |
        //                                  barrier   lastCollectCommitId
        //
        // in order to ensure the acquired barrier is held for long enough time,
        // we postpone the ReadBlob request, that is supposed to be sent during
        // the FlushBytes

        TAutoPtr<IEventHandle> readBlob;
        runtime.SetEventFilter(
            [&readBlob](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case TEvIndexTabletPrivate::EvReadBlobRequest: {
                        readBlob = event.Release();
                        return true;
                    }
                }
                return false;
            });
        tablet.SendFlushBytesRequest();
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]() -> bool
            {
                return readBlob.Get();
            }});

        runtime.SetEventFilter(MakeCollectGarbageFilter(0, 1));

        tablet.CollectGarbage();
        env.GetRuntime().Send(readBlob.Release(), nodeIdx);

        auto result = tablet.RecvFlushBytesResponse();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, result->GetStatus());
    }

    TABLET_TEST(ShouldNotCollectGarbageWithPreviousGeneration)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetCollectGarbageThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        ui32 barrierGen = 0;
        ui32 perGenerationCounter = 0;
        ui32 recordGeneration = 0;
        ui32 collectStep = 0;
        bool firstMessageSeen = false;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvBlobStorage::EvCollectGarbage: {
                    const auto* msg =
                        event->template Get<TEvBlobStorage::TEvCollectGarbage>();
                    if (msg->TabletId == tabletId && !firstMessageSeen) {
                        barrierGen = msg->CollectGeneration;
                        perGenerationCounter = msg->PerGenerationCounter;
                        recordGeneration = msg->RecordGeneration;
                        collectStep = msg->CollectStep;
                        firstMessageSeen = true;
                        return true;
                    }
                }
            }

            return false;
        });

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        // directly written blob
        tablet.WriteData(handle, 0, block, 'c');

        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return barrierGen;
        };
        env.GetRuntime().DispatchEvents(options);

        UNIT_ASSERT_VALUES_EQUAL(recordGeneration, barrierGen);

        auto oldBarrierGen = barrierGen;
        barrierGen = 0;
        perGenerationCounter = 0;
        recordGeneration = 0;
        collectStep = 0;
        firstMessageSeen = false;

        tablet.RebootTablet();

        env.GetRuntime().DispatchEvents(options);

        UNIT_ASSERT_VALUES_EQUAL(0, collectStep);
        UNIT_ASSERT_VALUES_EQUAL(oldBarrierGen + 1, barrierGen);
        UNIT_ASSERT_VALUES_EQUAL(1, perGenerationCounter);
    }

    TABLET_TEST(ShouldFlushBytesWithLargeDeletionMarkers)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxFileBlocks(2_TB / block);
        storageConfig.SetLargeDeletionMarkersEnabled(true);
        storageConfig.SetLargeDeletionMarkerBlocks(1_GB / block);
        storageConfig.SetLargeDeletionMarkersThreshold(128_GB / block);
        // disabling Cleanup
        storageConfig.SetLargeDeletionMarkersCleanupThreshold(1_PB / block);
        storageConfig.SetLargeDeletionMarkersThresholdForBackpressure(
            1_PB / block);
        // disabling FlushBytes
        storageConfig.SetFlushBytesThreshold(1_PB);
        storageConfig.SetFlushBytesThresholdForBackpressure(1_PB);

        const auto blobSize = 2 * block;
        storageConfig.SetWriteBlobThreshold(blobSize);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.BlockCount = 10_TB / block;

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        // increasing file size to 1TiB
        TSetNodeAttrArgs args(id);
        args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        args.SetSize(1_TB);
        tablet.SetNodeAttr(args);
        UNIT_ASSERT_VALUES_EQUAL(1_TB, GetNodeAttrs(tablet, id).GetSize());

        // decreasing the size to 1GiB to generate LargeDeletionMarkers
        args.SetSize(1_GB);
        tablet.SetNodeAttr(args);
        UNIT_ASSERT_VALUES_EQUAL(1_GB, GetNodeAttrs(tablet, id).GetSize());

        // resize is needed to disable the fresh bytes to fresh block
        // rounding optimization on the next write
        args.SetSize(10_GB + block);
        tablet.SetNodeAttr(args);
        UNIT_ASSERT_VALUES_EQUAL(
            10_GB + block,
            GetNodeAttrs(tablet, id).GetSize());
        // adding some fresh bytes to make FlushBytes actually do some work
        // offset should be >= 2^32 for this test
        tablet.WriteData(handle, 10_GB, 1_KB, '1');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                (1_TB - 1_GB) / block,
                stats.GetLargeDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(1_KB, stats.GetFreshBytesCount());
            UNIT_ASSERT_VALUES_EQUAL(
                1_TB - 1_GB,
                stats.GetDeletedFreshBytesCount());
        }

        // just checking that FlushBytes succeeds
        tablet.FlushBytes();

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                (1_TB - 1_GB) / block,
                stats.GetLargeDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetFreshBytesCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletedFreshBytesCount());
        }

        {
            TString expected;
            expected.ReserveAndResize(block);
            memset(expected.begin(), 0, block);
            memset(expected.begin(), '1', 1_KB);
            auto response = tablet.ReadData(handle, 10_GB, block);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldApplyLargeDeletionMarkersUponCompaction)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxFileBlocks(2_TB / block);
        storageConfig.SetLargeDeletionMarkersEnabled(true);
        storageConfig.SetLargeDeletionMarkerBlocks(1_GB / block);
        storageConfig.SetLargeDeletionMarkersThreshold(128_GB / block);
        // disabling Cleanup
        storageConfig.SetLargeDeletionMarkersCleanupThreshold(1_PB / block);
        storageConfig.SetLargeDeletionMarkersThresholdForBackpressure(
            1_PB / block);

        const auto blobSize = 2 * block;
        storageConfig.SetWriteBlobThreshold(blobSize);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.BlockCount = 10_TB / block;

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        TSetNodeAttrArgs args(id);
        args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        args.SetSize(1_TB);
        tablet.SetNodeAttr(args);

        const ui64 offset = 1_TB - blobSize;
        tablet.WriteData(handle, offset, blobSize, '1');

        // downsizing the file to generate LargeDeletionMarkers and increasing
        // its size back to 1TiB
        args.SetSize(512_GB);
        tablet.SetNodeAttr(args);
        args.SetSize(1_TB);
        tablet.SetNodeAttr(args);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                512_GB / block,
                stats.GetLargeDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlocksCount());
        }

        {
            auto response = tablet.ReadData(handle, offset, blobSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, blobSize, 0);
        }

        tablet.Compaction(GetMixedRangeIndex(id, offset / block));

        {
            auto response = tablet.ReadData(handle, offset, blobSize);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, blobSize, 0);
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                512_GB / block,
                stats.GetLargeDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetMixedBlocksCount());
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldRejectLargeFileTruncationIfLargeDeletionMarkerCountIsTooHigh)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxFileBlocks(5_TB / block);
        storageConfig.SetLargeDeletionMarkersEnabled(true);
        storageConfig.SetLargeDeletionMarkerBlocks(1_GB / block);
        storageConfig.SetLargeDeletionMarkersThreshold(128_GB / block);
        storageConfig.SetLargeDeletionMarkersCleanupThreshold(20_TB / block);
        storageConfig.SetLargeDeletionMarkersThresholdForBackpressure(
            4_TB / block);
        const auto blobSize = 2 * block;
        storageConfig.SetWriteBlobThreshold(blobSize);

        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        tabletConfig.BlockCount = 10_TB / block;

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id1 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        auto id2 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test3"));

        for (const auto id: {id1, id2}) {
            TSetNodeAttrArgs args(id);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(5_TB);
            tablet.SetNodeAttr(args);
            UNIT_ASSERT_VALUES_EQUAL(5_TB, GetNodeAttrs(tablet, id).GetSize());
        }

        {
            tablet.SendUnlinkNodeRequest(RootNodeId, "test1", false);
            auto response = tablet.RecvUnlinkNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            tablet.SendUnlinkNodeRequest(RootNodeId, "test2", false);
            auto response = tablet.RecvUnlinkNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                5_TB / block,
                stats.GetLargeDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetUsedNodesCount());
        }

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        auto registry = env.GetRegistry();
        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "OrphanNodesCount"}, {"filesystem", "test"}}, 0},
            });
        }

        tablet.RenameNode(RootNodeId, "test3", RootNodeId, "test2");

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "OrphanNodesCount"}, {"filesystem", "test"}}, 1},
            });
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                5_TB / block,
                stats.GetLargeDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetUsedNodesCount());
        }
    }

    TABLET_TEST_4K_ONLY(ShouldEnforceFairBlobIndexOpsSchedulingIfCloseToBackpressureThresholds)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(5);
        storageConfig.SetCleanupThreshold(10);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetBlobIndexOpsPriority(NProto::BIOP_CLEANUP_FIRST);
        storageConfig.SetCompactionThresholdForBackpressure(50);
        storageConfig.SetCleanupThresholdForBackpressure(100);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        TAutoPtr<IEventHandle> compaction;
        TAutoPtr<IEventHandle> cleanup;
        env.GetRuntime().SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);

            switch (event->GetTypeRewrite()) {
                case TEvIndexTabletPrivate::EvCompactionRequest: {
                    compaction = event.Release();
                    return true;
                }

                case TEvIndexTabletPrivate::EvCleanupRequest: {
                    cleanup = event.Release();
                    return true;
                }
            }

            return false;
        });

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        for (ui32 i = 0; i < 4; ++i) {
            tablet.WriteData(handle, 0, block, 'a');
        }
        UNIT_ASSERT(!compaction);
        UNIT_ASSERT(!cleanup);

        tablet.WriteData(handle, 0, block, 'a');
        UNIT_ASSERT(compaction);
        UNIT_ASSERT(!cleanup);

        tablet.WriteData(handle, 0, block, 'a');

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(6, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(6, stats.GetDeletionMarkersCount());
        }

        env.GetRuntime().Send(compaction.Release(), nodeIdx);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(6, stats.GetDeletionMarkersCount());
        }

        for (ui32 i = 0; i < 3; ++i) {
            tablet.WriteData(handle, 0, block, 'a');
        }

        UNIT_ASSERT(!compaction);
        UNIT_ASSERT(!cleanup);

        tablet.WriteData(handle, 0, block, 'a');
        UNIT_ASSERT(!compaction);
        // Cleanup has higher priority
        UNIT_ASSERT(cleanup);

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(5, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(10, stats.GetDeletionMarkersCount());
        }

        // 10% away from the backpressure threshold
        for (ui32 i = 0; i < 40; ++i) {
            tablet.WriteData(handle, 0, block, 'a');
        }

        // 10% away from the backpressure threshold
        for (ui32 i = 0; i < 45; ++i) {
            tablet.WriteData(handle, BlockGroupSize * block, block, 'a');
        }

        {
            auto response = tablet.GetStorageStats(2);
            auto& stats = *response->Record.MutableStats();
            UNIT_ASSERT_VALUES_EQUAL(90, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(95, stats.GetDeletionMarkersCount());
            auto& rangeStats = *stats.MutableCompactionRangeStats();
            UNIT_ASSERT_VALUES_EQUAL(2, rangeStats.size());
            SortBy(rangeStats.begin(), rangeStats.end(), [] (const auto& s) {
                return std::make_pair(s.GetBlobCount(), s.GetDeletionCount());
            });
            UNIT_ASSERT_VALUES_EQUAL(45, rangeStats[0].GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(45, rangeStats[0].GetDeletionCount());
            UNIT_ASSERT_VALUES_EQUAL(45, rangeStats[1].GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(50, rangeStats[1].GetDeletionCount());
        }

        env.GetRuntime().Send(cleanup.Release(), nodeIdx);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(46, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(45, stats.GetDeletionMarkersCount());
        }

        // Compaction should've been scheduled since it's close to backpressure
        // thresholds
        UNIT_ASSERT(!cleanup);
        UNIT_ASSERT(compaction);

        env.GetRuntime().Send(compaction.Release(), nodeIdx);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(45, stats.GetDeletionMarkersCount());
        }

        UNIT_ASSERT(cleanup);
        UNIT_ASSERT(!compaction);

        env.GetRuntime().Send(cleanup.Release(), nodeIdx);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletionMarkersCount());
        }

        UNIT_ASSERT(!cleanup);
        UNIT_ASSERT(!compaction);
    }

    TABLET_TEST_16K(ShouldSkipAlmostCompactRanges)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetCompactRangeGarbagePercentageThreshold(99);
        storageConfig.SetCompactRangeAverageBlobSizeThreshold(256_KB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        auto checkNoLoadedMixedRanges = [&]
        {
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

            TTestRegistryVisitor visitor;
            env.GetRegistry()->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "MixedIndexLoadedRanges"},
                  {"filesystem", "test"}},
                 0},
            });
        };

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.WriteData(handle, 0, 256_KB, 'a');
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetCompactionRangeStats(0).GetBlobCount());
        }

        tablet.Compaction(rangeId);

        // no compaction should've happened since our range is almost 'compact'
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(256_KB, stats.GetGarbageQueueSize());
            // the range should be marked as 'compacted' and should be
            // pessimized in the compaction map
            UNIT_ASSERT_VALUES_EQUAL(0, stats.CompactionRangeStatsSize());
        }

        // the skipped compaction should not leak the mixed range
        checkNoLoadedMixedRanges();

        tablet.WriteData(handle, 0, 256_KB, 'a');
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(2, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                stats.GetCompactionRangeStats(0).GetBlobCount());
        }

        tablet.Compaction(rangeId);
        // compaction should happen now - we have enough garbage
        // blob size is good but it's not enough to skip compaction
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            // 3 x new blobs + 2 x garbage blobs
            UNIT_ASSERT_VALUES_EQUAL(5 * 256_KB, stats.GetGarbageQueueSize());
            // the range should be marked as 'compacted' and should be
            // pessimized in the compaction map
            UNIT_ASSERT_VALUES_EQUAL(0, stats.CompactionRangeStatsSize());
        }

        checkNoLoadedMixedRanges();
    }

    TABLET_TEST_16K(ShouldNotSkipAlmostCompactRangesUponForcedCompaction)
    {
        const auto block = tabletConfig.BlockSize;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetCompactRangeGarbagePercentageThreshold(99);
        storageConfig.SetCompactRangeAverageBlobSizeThreshold(256_KB);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.WriteData(handle, 0, 256_KB, 'a');
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(256_KB, stats.GetGarbageQueueSize());
        }

        tablet.ForcedRangeOperation(
            TVector<ui32>{rangeId},
            TEvIndexTabletPrivate::EForcedRangeOperationMode::Compaction);

        // forced compaction should ignore the thresholds
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetMixedBlobsCount());
            // 2 x new blobs + 1 x garbage blob
            UNIT_ASSERT_VALUES_EQUAL(3 * 256_KB, stats.GetGarbageQueueSize());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.CompactionRangeStatsSize());
        }
    }

    TABLET_TEST_4K_ONLY(ShouldIncrementGarbageBlockCountOnBlockDeletion)
    {
        const auto block = tabletConfig.BlockSize;
        const auto nodeCount = NodeGroupSize - 2;

        // Disable conditions for automatic compaction and cleanup triggering
        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        // The node values should be in [2, NodeGroupSize) range - their data
        // should be written into the same range

        std::array<ui64, nodeCount> ids;
        for (ui32 i = 0; i < nodeCount; i++) {
            auto name = Sprintf("test%u", i);
            ids[i] =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));
            UNIT_ASSERT_VALUES_EQUAL(ids[i], i + 2);
        }

        ui32 rangeId = GetMixedRangeIndex(ids[0], 0);

        // Check that all the nodes share the same range
        for (ui32 i = 1; i < nodeCount; i++) {
            UNIT_ASSERT_VALUES_EQUAL(
                rangeId,
                GetMixedRangeIndex(ids[i], 0));
        }

        // Write data to each node then run compaction manually and ensure
        // that the data has been consolidated to a single blob by calling
        // compaction manually.

        for (ui32 i = 0; i < nodeCount; i++) {
            auto handle = CreateHandle(tablet, ids[i]);
            tablet.WriteData(handle, 0, block * BlockGroupSize, 'a');
            tablet.DestroyHandle(handle);
        }

        // Before compaction
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                14,
                stats.GetCompactionRangeStats(0).GetBlobCount());
        }

        tablet.Compaction(rangeId);
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.CompactionRangeStatsSize());
        }

        // Truncate files to 1 block.
        // The amount of garbage blocks should be equal to the number of
        // deleted blocks in both filesystem and compaction statistics.
        // If the number of garbage blocks is zero in the compaction statistics,
        // it means that the range will be skipped from compaction.

        for (ui32 i = 0; i < nodeCount; i++) {
            TSetNodeAttrArgs args(ids[i]);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(block);
            tablet.SetNodeAttr(args);
        }

        tablet.Cleanup(rangeId);
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                nodeCount * (BlockGroupSize - 1),
                stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetCompactionRangeStats(0).GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(
                nodeCount * (BlockGroupSize - 1),
                stats.GetCompactionRangeStats(0).GetGarbageBlockCount());
        }

        // Delete all files but the first one
        for (ui32 i = 1; i < nodeCount; i++) {
            auto name = Sprintf("test%u", i);
            tablet.UnlinkNode(RootNodeId, name, false);
        }

        tablet.Cleanup(rangeId);
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                nodeCount * BlockGroupSize - 1,
                stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetCompactionRangeStats(0).GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(
                nodeCount * BlockGroupSize - 1,
                stats.GetCompactionRangeStats(0).GetGarbageBlockCount());
        }
    }

    TABLET_TEST_4K_ONLY(ShouldCompactGarbageLeftInRangeWithSeveralBlobsAfterCleanup)
    {
        const auto block = tabletConfig.BlockSize;
        const ui32 nodeCount = 4;

        // Disable conditions for automatic compaction and cleanup triggering
        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);
        storageConfig.SetWriteBlobThreshold(block);
        // Compaction writes the blocks of each node to a separate blob
        storageConfig.SetMaxBlobSize(block * BlockGroupSize);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        std::array<ui64, nodeCount> ids;
        for (ui32 i = 0; i < nodeCount; i++) {
            auto name = Sprintf("test%u", i);
            ids[i] =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));
        }

        const ui32 rangeId = GetMixedRangeIndex(ids[0], 0);
        for (ui32 i = 1; i < nodeCount; i++) {
            UNIT_ASSERT_VALUES_EQUAL(
                rangeId,
                GetMixedRangeIndex(ids[i], 0));
        }

        for (ui32 i = 0; i < nodeCount; i++) {
            auto handle = CreateHandle(tablet, ids[i]);
            tablet.WriteData(handle, 0, block * BlockGroupSize, 'a');
            tablet.DestroyHandle(handle);
        }

        // Several blobs written by Compaction are counted as a single one in
        // the compaction map
        tablet.Compaction(rangeId);
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(nodeCount, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageBlocksCount());
        }

        TAutoPtr<IEventHandle> readBlob;
        bool intercept = true;

        env.GetRuntime().SetObserverFunc([&] (TAutoPtr<IEventHandle>& event)
            {
                if (intercept &&
                    event->GetTypeRewrite() ==
                        TEvIndexTabletPrivate::EvReadBlobRequest &&
                    !readBlob)
                {
                    readBlob = event.Release();
                    return TTestActorRuntime::EEventAction::DROP;
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            }
        );

        tablet.SendCompactionRequest(rangeId);
        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return readBlob != nullptr;
            }});

        // The same block is overwritten twice while Compaction is in flight
        auto handle = CreateHandle(tablet, ids[0]);
        tablet.WriteData(handle, 0, block, 'b');
        tablet.WriteData(handle, 0, block, 'c');

        intercept = false;
        env.GetRuntime().Send(readBlob.Release(), nodeIdx);

        {
            auto response = tablet.RecvCompactionResponse();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                nodeCount + 2,
                stats.GetMixedBlobsCount());
            // the block overwritten during Compaction
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetGarbageBlocksCount());
        }

        // Cleanup removes the blob written by the first of the two writes
        tablet.Cleanup(rangeId);

        {
            auto request = tablet.CreateGetStorageStatsRequest();
            request->Record.SetCompactionRangeCountByGarbageScore(1);
            tablet.SendRequest(std::move(request));
            auto response = tablet.RecvGetStorageStatsResponse();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                nodeCount + 1,
                stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletionMarkersCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                rangeId,
                stats.GetCompactionRangeStats(0).GetRangeId());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetCompactionRangeStats(0).GetGarbageBlockCount());
        }

        // The range should not be skipped by the forced Compaction
        auto response = tablet.ForcedOperation(
            NProtoPrivate::TForcedOperationRequest::E_COMPACTION);
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.GetRangeCount());

        const auto& operationId = response->Record.GetOperationId();
        while (GetForcedOperationStatus(tablet, operationId)
                   ->Record.GetOperationStatus() !=
               NProtoPrivate::TForcedOperationStatusResponse::E_COMPLETED)
        {
            env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
        }

        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(nodeCount, stats.GetMixedBlobsCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageBlocksCount());
        }

        {
            auto response = tablet.ReadData(handle, 0, block);
            UNIT_ASSERT_VALUES_EQUAL(
                TString(block, 'c'),
                response->Record.GetBuffer());
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_4K_ONLY(ShouldAutomaticallyRunCompactionDueToGarbageForSingleBlobs)
    {
        const auto block = tabletConfig.BlockSize;

        // Disable conditions for automatic compaction and cleanup triggering
        // except 20% garbage threshold
        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCompactionEnabled(true);
        storageConfig.SetCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(20);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);
        storageConfig.SetWriteBlobThreshold(block);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.WriteData(handle, 0, block * BlockGroupSize, 'a');

        int blocksCountToTriggerCompaction =
            static_cast<int>(BlockGroupSize / 1.2);

        // Truncate the file and run cleanup manually.
        // The garbage fraction should be below the threshold.
        // Automatic compaction shouldn't have place.
        {
            TSetNodeAttrArgs args(id);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(block * (blocksCountToTriggerCompaction + 1));
            tablet.SetNodeAttr(args);
        }

        ui32 rangeId = GetMixedRangeIndex(id, 0);
        tablet.Cleanup(rangeId);
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(
                BlockGroupSize - blocksCountToTriggerCompaction - 1,
                stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(1, stats.CompactionRangeStatsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                stats.GetCompactionRangeStats(0).GetBlobCount());
            UNIT_ASSERT_VALUES_EQUAL(
                BlockGroupSize - blocksCountToTriggerCompaction - 1,
                stats.GetCompactionRangeStats(0).GetGarbageBlockCount());
        }

        // Truncate the file a bit more and run cleanup manually.
        // The garbage fraction should be above the threshold.
        // Automatic compaction should've been triggered.
        {
            TSetNodeAttrArgs args(id);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(block * blocksCountToTriggerCompaction);
            tablet.SetNodeAttr(args);
        }

        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetGarbageBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.CompactionRangeStatsSize());
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldAutomaticallyRunCleanupForSparselyPopulatedRanges)
    {
        const auto block = tabletConfig.BlockSize;
        const int ignoredNodeCount = NodeGroupSize - 2;
        const int groupCount = 8;

        // Disable conditions for automatic compaction and configure cleanup
        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCleanupEnabled(true);
        storageConfig.SetCleanupThresholdAverage(64);
        storageConfig.SetCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetCalculateCleanupScoreBasedOnUsedBlocksCount(true);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        // Create 14 ignored nodes in the first range
        std::array<ui64, ignoredNodeCount> ignoredIds;
        for (ui32 i = 0; i < ignoredNodeCount; i++) {
            auto name = Sprintf("ignored%u", i);
            ignoredIds[i] =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));
        }

        // Create 8 groups of 16 files, 4 blocks each
        std::array<ui64, NodeGroupSize * groupCount> ids;
        for (ui32 i = 0; i < NodeGroupSize * groupCount; i++) {
            auto name = Sprintf("test%u", i);
            ids[i] = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));
            auto handle = CreateHandle(tablet, ids[i]);
            tablet.WriteData(handle, 0, 4 * block, 'a');
            tablet.DestroyHandle(handle);
        }

        // Ensure that all 16-node groups share the same range
        for (ui32 i = 0; i < groupCount; i++) {
            for (ui32 j = 1; j < NodeGroupSize; j++) {
                UNIT_ASSERT_VALUES_EQUAL(
                    GetMixedRangeIndex(ids[i * NodeGroupSize + j], 0),
                    GetMixedRangeIndex(ids[i * NodeGroupSize], 0));
            }
        }

        // Force run cleanup and compaction
        for (ui32 i = 0; i < groupCount; i++) {
            tablet.Cleanup(GetMixedRangeIndex(ids[i * NodeGroupSize], 0));
            tablet.Compaction(GetMixedRangeIndex(ids[i * NodeGroupSize], 0));
        }

        // Check the statistics
        // Each range should contain 16 * 4 = 64 blocks
        {
            auto response = tablet.GetStorageStats(1);
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(8 * 64, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(8 * 64, stats.GetUsedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletionMarkersCount());
        }

        // Truncate one file in each group to 1 block
        for (ui32 i = 0; i < groupCount; i++) {
            TSetNodeAttrArgs args(ids[i * NodeGroupSize]);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(block);
            tablet.SetNodeAttr(args);
        }

        // There should be 3 deletion markers and 61 used blocks in each range
        // 3/61 scales to ~50/1024 < 64 deletion markers per fully filled range
        // Cleanup shouldn't have been run
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(8 * 64, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(8 * 61, stats.GetUsedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(8 * 3, stats.GetDeletionMarkersCount());
        }

        // Truncate another file in each group to 3 blocks
        for (ui32 i = 0; i < groupCount; i++) {
            TSetNodeAttrArgs args(ids[i * NodeGroupSize + 1]);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(3 * block);
            tablet.SetNodeAttr(args);
        }

        // There should be 4 deletion markers and 60 used blocks in each range
        // 4/60 scales to ~68/1024 > 64 deletion markers per fully filled range
        // Cleanup should've been run automatically for a single range
        // After cleanup, there should remain 28 deletion markers in total
        // 28/480 scales to ~59/1024 => no more cleanup operations
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(8 * 64, stats.GetMixedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(8 * 60, stats.GetUsedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(28, stats.GetDeletionMarkersCount());
        }

        // Delete 15 files in each group
        for (ui32 i = 0; i < groupCount; i++) {
            for (ui32 j = 1; j < NodeGroupSize; j++) {
                auto name = Sprintf("test%u", i * NodeGroupSize + j);
                tablet.UnlinkNode(RootNodeId, name, false);
            }
        }

        // Cleanup should've been triggered automatically
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(8, stats.GetUsedBlocksCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletionMarkersCount());
        }
    }

    TABLET_TEST(ShouldRunCleanupForEmptyFilesystem)
    {
        const auto block = tabletConfig.BlockSize;

        // Disable conditions for automatic compaction and configure cleanup
        NProto::TStorageConfig storageConfig;
        storageConfig.SetNewCleanupEnabled(true);
        storageConfig.SetCleanupThresholdAverage(64);
        storageConfig.SetCompactionThresholdAverage(999'999);
        storageConfig.SetGarbageCompactionThresholdAverage(999'999);
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetUseMixedBlocksInsteadOfAliveBlocksInCompaction(true);
        storageConfig.SetWriteBlobThreshold(block);
        storageConfig.SetCalculateCleanupScoreBasedOnUsedBlocksCount(true);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, block, 'a');
        tablet.DestroyHandle(handle);
        tablet.UnlinkNode(RootNodeId, "test", false);

        // There should be 1 deletion marker and 0 used blocks
        // Cleanup should've been triggered
        {
            auto response = tablet.GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetDeletionMarkersCount());
        }
    }

    TABLET_TEST(ShouldPerformHandlelessIO)
    {
        NProto::TStorageConfig storageConfig;
        // If the storage config is set to allow handleless IO, it should
        // allow writing and reading data without creating a handle. Thus, no
        // checks for handle O_READ or O_WRITE flags is performed.
        storageConfig.SetAllowHandlelessIO(true);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto data = GenerateValidateData(16);
        tablet.WriteData(InvalidHandle, 0, data.size(), data.c_str(), id);

        UNIT_ASSERT_VALUES_EQUAL(
            data,
            tablet.ReadData(InvalidHandle, 0, 128_KB, id)->Record.GetBuffer());

        data = GenerateValidateData(128_KB);
        tablet.WriteData(InvalidHandle, 0, data.size(), data.c_str(), id);
        UNIT_ASSERT_VALUES_EQUAL(
            data,
            tablet.ReadData(InvalidHandle, 0, 128_KB, id)->Record.GetBuffer());

        data = GenerateValidateData(128_KB + 1);
        tablet.WriteData(InvalidHandle, 123, data.size(), data.c_str(), id);
        UNIT_ASSERT_VALUES_EQUAL(
            data,
            tablet.ReadData(InvalidHandle, 123, 128_KB + 1, id)
                ->Record.GetBuffer());

        // Invalid node id should be rejected
        auto invalidNodeId = id + 1000;
        {
            auto response = tablet.AssertWriteDataFailed(
                InvalidHandle,
                0,
                128_KB,
                data.c_str());
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetError().GetCode(),
                response->GetErrorReason());
            response = tablet.AssertWriteDataFailed(
                InvalidHandle,
                123,
                128_KB + 1,
                data.c_str(),
                invalidNodeId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetError().GetCode(),
                response->GetErrorReason());
        }
        {
            auto response =
                tablet.AssertReadDataFailed(InvalidHandle, 0, 128_KB);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetError().GetCode(),
                response->GetErrorReason());
            response = tablet.AssertReadDataFailed(
                InvalidHandle,
                123,
                128_KB + 1,
                invalidNodeId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetError().GetCode(),
                response->GetErrorReason());
        }
    }

    TABLET_TEST(ShouldReadCorrectUnalignedTail)
    {
        // Test scenario:
        // 1. Write to the file using unaligned requests to populate the
        // fresh blocks and fresh bytes lists. A 16 KB unaligned write that
        // extends beyond the current file size produces one fresh-bytes record
        // and four fresh blocks, since the current implementation pads the last
        // block with zeros to align it.
        // 2. Flush the fresh blocks.
        // 3. Overwrite the data at the end of the file with another 16 KB
        // unaligned request. This time the write does not extend the file size
        // and results in two fresh-bytes records and three fresh blocks.
        // 4. Flush the fresh blocks again.
        // 5. Flush the fresh bytes.
        // 6. Read and validate the expected data from the tail of the file.
        NProto::TStorageConfig storageConfig;
        TTestEnv env(testEnvConfig, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        const ui64 requestSize = 4 * tabletConfig.BlockSize;
        const ui64 unalignedOffset = 25 * tabletConfig.BlockSize - 1;
        const ui64 fileSize = 256 * tabletConfig.BlockSize + unalignedOffset;
        const ui64 lastOffset = fileSize - requestSize;
        const ui64 lastBlockIndex = lastOffset / tabletConfig.BlockSize;

        // the numbers were adjusted to have the tail block in
        // the same blob as other blocks from fresh bytes list
        auto rangeIdHasher = CreateRangeIdHasher(1);
        UNIT_ASSERT_VALUES_EQUAL(
            rangeIdHasher->Calc(nodeIdx, lastBlockIndex),
            rangeIdHasher->Calc(nodeIdx, lastBlockIndex - 4));

        auto data1 = GenerateValidateData(requestSize, 1);
        auto data2 = GenerateValidateData(requestSize, 2);

        for (ui64 offset = 248 * tabletConfig.BlockSize + unalignedOffset;
             offset < fileSize;
             offset += requestSize)
        {
            tablet.WriteData(handle, offset, requestSize, data1.c_str());
        }
        tablet.Flush();

        // Overwrite the tail of the file
        tablet.WriteData(handle, lastOffset, requestSize, data2.c_str());
        tablet.Flush();

        // The current FlushBytes implementation contains a bug: it may
        // unexpectedly update the commit ID of a rewritten block if that block
        // is located in the same blob as another block from the fresh bytes
        // list. This behavior will be fixed in issue-4695.
        // Marking the rewritten block as deleted within WriteData also resolves
        // the potential data-corruption issue.
        tablet.FlushBytes();

        auto response = tablet.ReadData(handle, lastOffset, requestSize);
        const auto& buffer = response->Record.GetBuffer();
        UNIT_ASSERT_VALUES_EQUAL(data2, buffer);
    }

    TABLET_TEST(ShouldReturnBackendInfoForIO)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(2 * tabletConfig.BlockSize);
        storageConfig.SetCpuLackOverloadThreshold(50);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        auto systemCounters = env.GetSystemCounters();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        {
            //
            // Small write - uses CompleteResponse<> code path.
            //

            systemCounters->CpuLack.store(30);
            auto response =
                tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(!backendInfo->GetIsOverloaded());

            systemCounters->CpuLack.store(60);
            response = tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');
            backendInfo = &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        {
            //
            // Fresh read - uses CompleteResponse<> code path.
            //

            systemCounters->CpuLack.store(30);
            auto response = tablet.ReadData(handle, 0, tabletConfig.BlockSize);
            const auto* buffer = &response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(*buffer, tabletConfig.BlockSize, 'a');
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(!backendInfo->GetIsOverloaded());

            systemCounters->CpuLack.store(60);
            response = tablet.ReadData(handle, 0, tabletConfig.BlockSize);
            buffer = &response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(*buffer, tabletConfig.BlockSize, 'a');
            backendInfo = &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        {
            //
            // Large write - uses separate actor code path.
            //

            systemCounters->CpuLack.store(30);
            auto response =
                tablet.WriteData(handle, 0, 3 * tabletConfig.BlockSize, 'a');
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(!backendInfo->GetIsOverloaded());

            systemCounters->CpuLack.store(60);
            response =
                tablet.WriteData(handle, 0, 3 * tabletConfig.BlockSize, 'a');
            backendInfo = &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        {
            //
            // Blob read - uses separate actor code path.
            //

            systemCounters->CpuLack.store(30);
            auto response =
                tablet.ReadData(handle, 0, 3 * tabletConfig.BlockSize);
            const auto* buffer = &response->Record.GetBuffer();
            UNIT_ASSERT(
                CompareBuffer(*buffer, 3 * tabletConfig.BlockSize, 'a'));
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(!backendInfo->GetIsOverloaded());

            systemCounters->CpuLack.store(60);
            response = tablet.ReadData(handle, 0, 3 * tabletConfig.BlockSize);
            buffer = &response->Record.GetBuffer();
            UNIT_ASSERT(
                CompareBuffer(*buffer, 3 * tabletConfig.BlockSize, 'a'));
            backendInfo = &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        auto registry = env.GetRegistry();
        TTestRegistryVisitor visitor;
        // clang-format off
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"sensor", "OverloadedCount"}, {"filesystem", "test"}}, 4},
        });
        // clang-format on

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST_4K_ONLY(ShouldReturnBackendInfoForIOForOverloadedTabletActor)
    {
        const ui64 wbt = 64 * tabletConfig.BlockSize;
        const ui64 overloadThreshold = 1;
        const i64 overloadThresholdMicros = 1'000'000 * overloadThreshold / 100;

        NProto::TStorageConfig storageConfig;
        // disabling background ops to have as few activity unrelated to the
        // test scenario as possible
        storageConfig.SetCompactionThreshold(999'999);
        storageConfig.SetCleanupThreshold(999'999);
        storageConfig.SetCollectGarbageThreshold(1_GB);
        storageConfig.SetFlushBytesThreshold(1_GB);
        storageConfig.SetFlushThreshold(1_GB);
        storageConfig.SetFlushThresholdForBackpressure(1_GB);
        // setting a proper threshold to make sure that all writes go through
        // the fresh layer (and thus use tablet actor's cpu time)
        storageConfig.SetWriteBlobThreshold(wbt);
        // setting a tiny value to make sure that we're always "overloaded"
        storageConfig.SetTabletActorCpuUsageOverloadThreshold(
            overloadThreshold);

        TTestEnv env(
            testEnvConfig,
            std::move(storageConfig),
            {} /* cachesConfig */,
            CreateProfileLogStub(),
            {} /* diagConfig */,
            true /* useRealThreads */);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        //
        // Initializing initial ts and CPUUsageMicros values.
        //

        tablet.SendRequest(tablet.CreateUpdateCounters());

        ui64 overloadedCount = 0;

        //
        // Making sure that IndexTabletActor uses some CPU via multiple large
        // writes.
        //

        for (ui32 i = 0; i < 100; ++i) {
            const auto r =
                tablet.WriteData(handle, 0, wbt - tabletConfig.BlockSize, 'a');
            overloadedCount +=
                r->Record.GetHeaders().GetBackendInfo().GetIsOverloaded();
        }

        //
        // Triggering CPUUsageRate calculation.
        //

        tablet.SendRequest(tablet.CreateUpdateCounters());

        auto registry = env.GetRegistry();

        i64 cpuUsageMicros = 0;

        {
            const auto pred = [&] (i64 val) {
                cpuUsageMicros = val;
                return true;
            };

            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCountersWithPredicate({
                {{{"sensor", "CPUUsageMicros"}, {"filesystem", "test"}}, pred},
            });
        }

        UNIT_ASSERT_GT(cpuUsageMicros, overloadThresholdMicros);
        Cdbg << "cpuUsageMicros=" << cpuUsageMicros << Endl;

        {
            //
            // Small write - uses CompleteResponse<> code path.
            //

            auto response =
                tablet.WriteData(handle, 0, tabletConfig.BlockSize, 'a');
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        {
            //
            // Fresh read - uses CompleteResponse<> code path.
            //

            auto response = tablet.ReadData(handle, 0, tabletConfig.BlockSize);
            const auto* buffer = &response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(*buffer, tabletConfig.BlockSize, 'a');
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        {
            //
            // Large write - uses separate actor code path.
            //

            auto response =
                tablet.WriteData(handle, 0, 3 * tabletConfig.BlockSize, 'a');
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        {
            //
            // Blob read - uses separate actor code path.
            //

            tablet.Flush();

            auto response =
                tablet.ReadData(handle, 0, 3 * tabletConfig.BlockSize);
            const auto* buffer = &response->Record.GetBuffer();
            UNIT_ASSERT(
                CompareBuffer(*buffer, 3 * tabletConfig.BlockSize, 'a'));
            const auto* backendInfo =
                &response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT(backendInfo->GetIsOverloaded());
        }

        // The read worker enqueues TEvReadDataCompleted before replying to us,
        // but the tablet may not have processed it yet. Querying storage stats
        // through the same mailbox ensures completion accounting has finished.
        tablet.GetStorageStats();

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            const ui32 expected = overloadedCount + 4;
            visitor.ValidateExpectedCounters({
                {
                    {{"sensor", "OverloadedCount"}, {"filesystem", "test"}},
                    expected
                },
            });
        }

        tablet.DestroyHandle(handle);
    }

    TABLET_TEST(ShouldHandleCommitIdOverflowAndPreserveLastWrittenData)
    {
        const ui64 block = tabletConfig.BlockSize;
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto reconnectAndRecreateHandleIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                handle = CreateHandle(tablet, id);
                rebootTracker.ClearPipeDestroyed();
            }
        };

        for (char c = 'a'; c < 'e';) {
            tablet.SendWriteDataRequest(handle, 0, block, c);
            auto responseWrite = tablet.RecvWriteDataResponse();
            reconnectAndRecreateHandleIfNeeded();

            if (HasError(responseWrite->GetError())) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    responseWrite->GetError().GetCode(),
                    FormatError(responseWrite->GetError()));
                continue;
            }

            auto responseRead = tablet.ReadData(handle, 0, block);
            const auto& buffer = responseRead->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, block, c);
            ++c;
        }

        tablet.DestroyHandle(handle);
        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());
    }

    TABLET_TEST(ShouldHandleCommitIdOverflowAndPreserveLastAllocatedSize)
    {
        const ui64 block = tabletConfig.BlockSize;
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        ui64 len = 0;
        for (ui32 i = 0; i < 10; ++i) {
            len += block;
            tablet.SendAllocateDataRequest(handle, 0, len, 0);
            auto responseAllocate = tablet.RecvAllocateDataResponse();
            reconnectIfNeeded();

            if (HasError(responseAllocate->GetError())) {
                len -= block;
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    responseAllocate->GetError().GetCode(),
                    FormatError(responseAllocate->GetError()));
                continue;
            }

            auto responseGetAttr = tablet.GetNodeAttr(id);
            UNIT_ASSERT_VALUES_EQUAL(
                len,
                responseGetAttr->Record.GetNode().GetSize());
        }

        tablet.RebootTablet();
        tablet.ReconnectPipe();
        tablet.WaitReady();
        tablet.RecoverSession();

        tablet.DestroyHandle(handle);

        UNIT_ASSERT_GT(len, 0);
        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());
    }

    TABLET_TEST(ShouldHandleCommitIdOverflowAndPreserveLastSetSize)
    {
        const ui64 block = tabletConfig.BlockSize;
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env(testEnvConfig, std::move(storageConfig));

        const ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        const ui64 id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        ui64 len = 0;
        for (ui32 i = 0; i < 10; ++i) {
            len += block;
            TSetNodeAttrArgs args(id);
            args.SetFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
            args.SetSize(len);
            tablet.SendSetNodeAttrRequest(args);
            auto responseSetAttr = tablet.RecvSetNodeAttrResponse();
            reconnectIfNeeded();

            if (HasError(responseSetAttr->GetError())) {
                len -= block;
                UNIT_ASSERT_VALUES_EQUAL_C(
                    E_REJECTED,
                    responseSetAttr->GetError().GetCode(),
                    FormatError(responseSetAttr->GetError()));
                continue;
            }

            auto responseGetAttr = tablet.GetNodeAttr(id);
            UNIT_ASSERT_VALUES_EQUAL(
                len,
                responseGetAttr->Record.GetNode().GetSize());
        }

        UNIT_ASSERT_GT(len, 0);
        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());
    }
}

}   // namespace NCloud::NFileStore::NStorage
