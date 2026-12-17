#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/model/utils.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>
#include <cloud/storage/core/libs/common/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NMonitoring;

namespace {

////////////////////////////////////////////////////////////////////////////////

ui64 CreateAndLoseAsyncHandle(
    TTestEnv& env,
    TIndexTabletClient& tablet,
    ui64 nodeId,
    ui64 requestId)
{
    TAutoPtr<IEventHandle> putEvent;
    env.GetRuntime().SetEventFilter(
        [&](auto& runtime, auto& ev)
        {
            Y_UNUSED(runtime);
            if (!putEvent && ev->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                putEvent = std::move(ev);
                return true;
            }

            return false;
        });

    auto request =
        tablet.CreateCreateHandleRequest(nodeId, TCreateHandleArgs::RDNLY);
    request->Record.SetAllowAsyncCreateHandle(true);
    request->Record.MutableHeaders()->SetRequestId(requestId);
    tablet.SendRequest(std::move(request));

    env.GetRuntime().DispatchEvents(TDispatchOptions{
        .CustomFinalCondition = [&]()
        {
            return putEvent != nullptr;
        }});

    auto response = tablet.RecvCreateHandleResponse();
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        response->Record.GetError().GetCode(),
        response->Record.GetError().GetMessage());
    UNIT_ASSERT(response->Record.GetHandleCreatedAsync());

    const ui64 handle = response->Record.GetHandle();
    UNIT_ASSERT(handle);

    // Drop the uncommitted tx by rebooting the tablet before releasing the
    // captured TEvPut.
    env.GetRuntime().SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
    tablet.RebootTablet();
    tablet.RecoverSession();

    return handle;
}

NProto::TStorageConfig DeferredNodeDestructionConfig()
{
    NProto::TStorageConfig config;
    config.SetAsyncCreateHandleEnabled(true);
    config.SetUnconfirmedCreateHandleGraceTimeout(
        TDuration::Seconds(5).MilliSeconds());
    config.SetTabletRegularTasksSchedulePeriod(
        TDuration::Seconds(1).MilliSeconds());
    return config;
}

void WriteFileContent(
    TIndexTabletClient& tablet,
    ui64 nodeId,
    ui64 len,
    char fill)
{
    const ui64 handle = CreateHandle(tablet, nodeId);
    tablet.WriteData(handle, 0, len, fill);
    tablet.DestroyHandle(handle);
}

// Lets the grace period expire and the deferred node destruction run.
void WaitForDeferredNodeDestruction(TTestEnv& env, TIndexTabletClient& tablet)
{
    tablet.AdvanceTime(TDuration::Seconds(10));
    env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
}

ui64 GetUsedNodesCount(TIndexTabletClient& tablet)
{
    return GetStorageStats(tablet).GetUsedNodesCount();
}

////////////////////////////////////////////////////////////////////////////////

NProto::TStorageConfig AsyncOpenConfig()
{
    NProto::TStorageConfig config;
    config.SetAsyncCreateHandleEnabled(true);
    config.SetGuestCachingType(NProto::GCT_ANY_READ);
    config.SetInMemoryIndexCacheEnabled(true);
    config.SetInMemoryIndexCacheNodesCapacity(16);
    return config;
}

////////////////////////////////////////////////////////////////////////////////

// A file of the given size with an open write handle. Can hold a write
// between its Execute and Complete and send async read-only opens.
struct TAsyncOpenEnv
{
    TTestEnv Env;
    NActors::TTestActorRuntime& Runtime;
    const ui32 NodeIdx;
    const ui64 TabletId;
    TIndexTabletClient Tablet;
    ui64 NodeId = InvalidNodeId;
    ui64 WriteHandle = 0;

    bool HoldArmed = false;
    TAutoPtr<IEventHandle> HeldPut;

    TAsyncOpenEnv(const NProto::TStorageConfig& config, ui64 fileSize)
        : Env({}, config)
        , Runtime(Env.GetRuntime())
        , NodeIdx(Env.AddDynamicNode())
        , TabletId(Env.BootIndexTablet(NodeIdx))
        , Tablet(Runtime, NodeIdx, TabletId)
    {
        Tablet.InitSession("client", "session");
        NodeId =
            CreateNode(Tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        WriteHandle =
            CreateHandle(Tablet, NodeId, {}, TCreateHandleArgs::WRNLY);
        Tablet.WriteData(WriteHandle, 0, fileSize, 'a');
    }

    // Sends a write and holds the first TEvPut (or the first one after an
    // event of afterEventType): the write's commit, so the write is executed
    // but not completed until ReleaseWriteCommit.
    void SendWriteAndHoldCommit(
        ui64 offset,
        const TString& data,
        TMaybe<ui32> afterEventType = Nothing())
    {
        HoldArmed = !afterEventType;
        Runtime.SetEventFilter(
            [this, afterEventType](auto&, auto& ev)
            {
                if (!HoldArmed) {
                    HoldArmed = ev->GetTypeRewrite() == *afterEventType;
                    return false;
                }

                if (!HeldPut && ev->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    HeldPut = std::move(ev);
                    return true;
                }

                return false;
            });

        Tablet.SendWriteDataRequest(
            WriteHandle,
            offset,
            data.size(),
            data.data());
        Runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [this]() { return HeldPut != nullptr; }});
    }

    void ReleaseWriteCommit()
    {
        Runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        Runtime.Send(HeldPut.Release(), NodeIdx);
    }

    void SendAsyncOpen()
    {
        auto request =
            Tablet.CreateCreateHandleRequest(NodeId, TCreateHandleArgs::RDNLY);
        request->Record.SetAllowAsyncCreateHandle(true);
        Tablet.SendRequest(std::move(request));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Handles)
{
    Y_UNIT_TEST(ShouldSetGuestKeepCacheProperly)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetGuestCachingType(NProto::GCT_ANY_READ);
        storageConfig.SetWriteBlobThreshold(4_KB);
        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto first = tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        UNIT_ASSERT(!first->Record.GetGuestKeepCache());
        // A synchronous reply does not mean the guest has processed it.
        UNIT_ASSERT(!tablet.CreateHandle(id, TCreateHandleArgs::RDNLY)
                         ->Record.GetGuestKeepCache());
        tablet.ReadData(first->Record.GetHandle(), 0, 1);
        UNIT_ASSERT(tablet.CreateHandle(id, TCreateHandleArgs::RDNLY)
                        ->Record.GetGuestKeepCache());
        // But not if this request is not read-only
        UNIT_ASSERT(!tablet.CreateHandle(id, TCreateHandleArgs::RDWR)
                         ->Record.GetGuestKeepCache());
        UNIT_ASSERT(!tablet.CreateHandle(id, TCreateHandleArgs::WRNLY)
                         ->Record.GetGuestKeepCache());

        // An open write handle does not prevent keeping the cache as long as
        // the file is not modified
        id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        auto writeHandle =
            CreateHandle(tablet, id, {}, TCreateHandleArgs::WRNLY);
        auto reader = tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        UNIT_ASSERT(!reader->Record.GetGuestKeepCache());
        tablet.ReadData(reader->Record.GetHandle(), 0, 1);
        UNIT_ASSERT(tablet.CreateHandle(id, TCreateHandleArgs::RDNLY)
                        ->Record.GetGuestKeepCache());

        // The first write extends the file, the second one overwrites it in
        // place. Both should lead to the cache invalidation
        for (ui32 i = 0; i < 2; ++i) {
            tablet.WriteData(writeHandle, 0, 4_KB, 'a');
            reader = tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
            UNIT_ASSERT(!reader->Record.GetGuestKeepCache());
            tablet.ReadData(reader->Record.GetHandle(), 0, 4_KB);
            UNIT_ASSERT(tablet.CreateHandle(id, TCreateHandleArgs::RDNLY)
                            ->Record.GetGuestKeepCache());
        }

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"filesystem", "test"},
              {"sensor", "GuestKeepCacheSet"},
              {"request", "CreateHandle"}},
             4},
        });
    }

    Y_UNIT_TEST(ShouldSetGuestKeepCacheBasedOnMtime)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetGuestCachingType(NProto::GCT_ANY_READ);
        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto first = tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        tablet.ReadData(first->Record.GetHandle(), 0, 1);

        {
            // If the file was not changed since the last time we opened it, we
            // can keep the cache
            auto createHandleResponse =
                tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
            UNIT_ASSERT(createHandleResponse->Record.GetGuestKeepCache());
            tablet.DestroyHandle(createHandleResponse->Record.GetHandle());
        }
        {
            // Otherwise we should not keep the cache

            // Emulate file modification by changing its mtime
            auto attrs = GetNodeAttrs(tablet, id);
            tablet.SetNodeAttr(
                TSetNodeAttrArgs(id).SetMTime(attrs.GetMTime() + 1));

            auto createHandleResponse =
                tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
            UNIT_ASSERT(!createHandleResponse->Record.GetGuestKeepCache());
        }
    }

    Y_UNIT_TEST(ShouldSetGuestKeepCacheBasedOnCommitId)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetGuestCachingType(NProto::GCT_ANY_READ);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto writeHandle =
            CreateHandle(tablet, id, {}, TCreateHandleArgs::WRNLY);

        auto open = [&] {
            return tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        };

        auto first = open();
        UNIT_ASSERT(!first->Record.GetGuestKeepCache());
        tablet.ReadData(first->Record.GetHandle(), 0, 1);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());

        // mtime set back to the value seen by the last invalidation should
        // not hide the write that happened in between
        const auto mtime = GetNodeAttrs(tablet, id).GetMTime();
        tablet.WriteData(writeHandle, 0, 4_KB, 'a');
        tablet.SetNodeAttr(TSetNodeAttrArgs(id).SetMTime(mtime));
        UNIT_ASSERT_VALUES_EQUAL(mtime, GetNodeAttrs(tablet, id).GetMTime());

        auto updated = open();
        UNIT_ASSERT(!updated->Record.GetGuestKeepCache());
        tablet.ReadData(updated->Record.GetHandle(), 0, 4_KB);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldSetHandleCreatedAsyncForEligibleCreateHandle)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        {
            // Read-only open with client opt-in may be acknowledged before the
            // handle is durably persisted.
            auto request =
                tablet.CreateCreateHandleRequest(id, TCreateHandleArgs::RDNLY);
            request->Record.SetAllowAsyncCreateHandle(true);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->Record.GetError().GetCode(),
                response->Record.GetError().GetMessage());
            UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        }

        {
            // Without client opt-in, the tablet must use the synchronous path
            // and must not mark the handle as created asynchronously.
            auto request =
                tablet.CreateCreateHandleRequest(id, TCreateHandleArgs::RDNLY);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->Record.GetError().GetCode(),
                response->Record.GetError().GetMessage());
            UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        }

        {
            // Write opens are ineligible even when the client sets the async
            // opt-in bit.
            auto request =
                tablet.CreateCreateHandleRequest(id, TCreateHandleArgs::WRNLY);
            request->Record.SetAllowAsyncCreateHandle(true);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->Record.GetError().GetCode(),
                response->Record.GetError().GetMessage());
            UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        }
    }

    Y_UNIT_TEST(ShouldDelayAsyncCreateHandleUntilNodeUpdateCompletes)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 209);
        auto& tablet = env.Tablet;

        // LocalDB and the in-memory index see different sizes.
        env.SendWriteAndHoldCommit(209, "X\n");
        UNIT_ASSERT_VALUES_EQUAL(
            209,
            GetNodeAttrs(tablet, env.NodeId).GetSize());

        env.SendAsyncOpen();
        tablet.AssertCreateHandleNoResponse();

        env.ReleaseWriteCommit();

        tablet.AssertWriteDataResponse(S_OK);
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(!response->Record.GetGuestKeepCache());
        UNIT_ASSERT_VALUES_EQUAL(211, response->Record.GetNodeAttr().GetSize());
        auto read = tablet.ReadData(response->Record.GetHandle(), 209, 2);
        UNIT_ASSERT_VALUES_EQUAL("X\n", read->Record.GetBuffer());

        env.SendAsyncOpen();
        response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(response->Record.GetGuestKeepCache());

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.Runtime.DispatchEvents({}, TDuration::Seconds(1));
        TTestRegistryVisitor visitor;
        env.Env.GetRegistry()->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"filesystem", "test"},
              {"sensor", "AsyncDeferredByPendingWrite"},
              {"request", "CreateHandle"}},
             1},
        });
    }

    Y_UNIT_TEST(ShouldNotKeepCacheBeforeDeferredInvalidatingOpenReplies)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 209);
        auto& tablet = env.Tablet;
        auto& runtime = env.Runtime;

        TVector<TAutoPtr<IEventHandle>> heldCommits;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvTablet::EvCommit &&
                    event->Get<TEvTablet::TEvCommit>()->TabletID ==
                        env.TabletId)
                {
                    heldCommits.push_back(std::move(event));
                    return true;
                }

                return false;
            });

        // Append with its commit held.
        tablet.SendWriteDataRequest(env.WriteHandle, 209, 2, "X\n");
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]() { return !heldCommits.empty(); }});
        UNIT_ASSERT_VALUES_EQUAL(1, heldCommits.size());

        // Open A: no keep-cache, deferred because of the pending append.
        env.SendAsyncOpen();
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]() { return heldCommits.size() >= 2; }});
        tablet.AssertCreateHandleNoResponse();

        // Let the append complete, A is still uncommitted.
        runtime.Send(heldCommits[0].Release(), env.NodeIdx);
        tablet.AssertWriteDataResponse(S_OK);
        tablet.AssertCreateHandleNoResponse();

        // Open B: no pending write, so it replies from Execute. It must not
        // get keep-cache from A's baseline: A's invalidating reply has not
        // been sent yet, and B's reply would overtake it.
        env.SendAsyncOpen();
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(!response->Record.GetGuestKeepCache());

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (ui32 i = 1; i < heldCommits.size(); ++i) {
            runtime.Send(heldCommits[i].Release(), env.NodeIdx);
        }

        // A replies after its commit.
        response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(!response->Record.GetGuestKeepCache());
        UNIT_ASSERT_VALUES_EQUAL(211, response->Record.GetNodeAttr().GetSize());

        // A's first read confirms the invalidation.
        tablet.ReadData(response->Record.GetHandle(), 209, 2);
        env.SendAsyncOpen();
        response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(response->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldWaitForGuestIOBeforeAllowingKeepCache)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 4_KB);
        auto& tablet = env.Tablet;
        auto open = [&] {
            env.SendAsyncOpen();
            auto response = tablet.AssertCreateHandleResponse(S_OK);
            UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
            return response;
        };

        // A's reply has been sent, but the guest may process B first.
        auto a = open();
        UNIT_ASSERT(!a->Record.GetGuestKeepCache());
        auto b = open();
        UNIT_ASSERT(!b->Record.GetGuestKeepCache());

        // Cleanup of an unused handle is not proof of guest invalidation.
        tablet.DestroyHandle(a->Record.GetHandle());
        UNIT_ASSERT(!open()->Record.GetGuestKeepCache());

        tablet.DescribeData(b->Record.GetHandle(), 0, 4_KB);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldAcknowledgeGuestInvalidationOnReadAheadHit)
    {
        auto config = AsyncOpenConfig();
        config.SetReadAheadCacheRangeSize(1_MB);
        TAsyncOpenEnv env(config, 1_MB);
        auto& tablet = env.Tablet;
        auto open = [&] {
            return tablet.CreateHandle(env.NodeId, TCreateHandleArgs::RDNLY);
        };

        // Populate the shared read-ahead cache using a handle opened
        // before the append, so it cannot acknowledge the new version.
        auto old = open();
        tablet.WriteData(env.WriteHandle, 1_MB, 1_MB, 'b');
        tablet.DescribeData(old->Record.GetHandle(), 0, 512_KB);
        tablet.DescribeData(old->Record.GetHandle(), 512_KB, 512_KB);

        auto current = open();
        UNIT_ASSERT(!current->Record.GetGuestKeepCache());
        tablet.DescribeData(current->Record.GetHandle(), 1_MB, 512_KB);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());

        tablet.SendRequest(tablet.CreateUpdateCounters());
        env.Runtime.DispatchEvents({}, TDuration::Seconds(1));
        TTestRegistryVisitor visitor;
        env.Env.GetRegistry()->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"filesystem", "test"}, {"sensor", "ReadAheadCacheHitCount"}}, 1},
        });
    }

    Y_UNIT_TEST(ShouldAcknowledgeOnlyTheVersionSeenAtOpen)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 4_KB);
        auto& tablet = env.Tablet;
        auto open = [&] {
            return tablet.CreateHandle(env.NodeId, TCreateHandleArgs::RDNLY);
        };

        auto first = open();
        auto delayed = open();
        UNIT_ASSERT(!first->Record.GetGuestKeepCache());
        UNIT_ASSERT(!delayed->Record.GetGuestKeepCache());

        // An old handle can read new data, but it only invalidated the
        // cache for the version it saw at open.
        tablet.WriteData(env.WriteHandle, 4_KB, 2, 'b');
        tablet.ReadData(first->Record.GetHandle(), 4_KB, 2);
        auto current = open();
        UNIT_ASSERT(!current->Record.GetGuestKeepCache());
        tablet.ReadData(current->Record.GetHandle(), 4_KB, 2);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());

        // A late acknowledgement must not regress the confirmed version.
        tablet.ReadData(delayed->Record.GetHandle(), 0, 4_KB);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldRequireFreshGuestInvalidationAfterReboot)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 4_KB);
        auto& tablet = env.Tablet;
        auto open = [&] {
            return tablet.CreateHandle(env.NodeId, TCreateHandleArgs::RDNLY);
        };

        auto before = open();
        UNIT_ASSERT(!before->Record.GetGuestKeepCache());
        tablet.RebootTablet();
        tablet.RecoverSession();

        tablet.ReadData(before->Record.GetHandle(), 0, 4_KB);
        auto after = open();
        UNIT_ASSERT(!after->Record.GetGuestKeepCache());
        tablet.ReadData(after->Record.GetHandle(), 0, 4_KB);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldNotAcknowledgeGuestInvalidationOnWrite)
    {
        constexpr ui64 maxBlocks = 256;

        TTestEnv env({}, AsyncOpenConfig());
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TFileSystemConfig tabletConfig;
        tabletConfig.BlockCount = maxBlocks;
        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto open = [&] {
            return tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        };

        auto rw = tablet.CreateHandle(id, TCreateHandleArgs::RDWR);
        UNIT_ASSERT(!rw->Record.GetGuestKeepCache());

        // With the writeback cache, the guest may flush dirty pages via a
        // new handle before it invalidates the cache. A write that does not
        // modify the node must not confirm the invalidation.
        auto response = tablet.AssertWriteDataFailed(
            rw->Record.GetHandle(),
            maxBlocks * tabletConfig.BlockSize,
            tabletConfig.BlockSize,
            'a');
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(NProto::E_FS_NOSPC),
            STATUS_FROM_CODE(response->GetError().GetCode()));
        UNIT_ASSERT(!open()->Record.GetGuestKeepCache());

        tablet.ReadData(rw->Record.GetHandle(), 0, 1);
        UNIT_ASSERT(open()->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldNotDelayAsyncCreateHandleForWriteWithinFileSize)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 209);
        auto& tablet = env.Tablet;

        // The size does not change, and block data is visible from Execute,
        // so the open need not wait for the commit.
        env.SendWriteAndHoldCommit(100, "X\n");

        env.SendAsyncOpen();
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(!response->Record.GetGuestKeepCache());
        UNIT_ASSERT_VALUES_EQUAL(209, response->Record.GetNodeAttr().GetSize());

        tablet.SendReadDataRequest(response->Record.GetHandle(), 100, 2);

        env.ReleaseWriteCommit();

        tablet.AssertWriteDataResponse(S_OK);
        auto read = tablet.AssertReadDataResponse(S_OK);
        UNIT_ASSERT_VALUES_EQUAL("X\n", read->Record.GetBuffer());
    }

    Y_UNIT_TEST(ShouldDelayAsyncCreateHandleWithoutGuestCaching)
    {
        auto config = AsyncOpenConfig();
        config.SetGuestCachingType(NProto::GCT_NONE);
        TAsyncOpenEnv env(config, 209);
        auto& tablet = env.Tablet;

        // Every open drops the guest page cache when guest caching is off,
        // so the open must not be answered before the in-flight append is
        // published to the in-memory index.
        env.SendWriteAndHoldCommit(209, "X\n");
        UNIT_ASSERT_VALUES_EQUAL(
            209,
            GetNodeAttrs(tablet, env.NodeId).GetSize());

        env.SendAsyncOpen();
        tablet.AssertCreateHandleNoResponse();

        env.ReleaseWriteCommit();

        tablet.AssertWriteDataResponse(S_OK);
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(!response->Record.GetGuestKeepCache());
        UNIT_ASSERT_VALUES_EQUAL(211, response->Record.GetNodeAttr().GetSize());
        auto read = tablet.ReadData(response->Record.GetHandle(), 209, 2);
        UNIT_ASSERT_VALUES_EQUAL("X\n", read->Record.GetBuffer());
    }

    Y_UNIT_TEST(ShouldDelayAsyncCreateHandleWithoutInMemoryIndexCache)
    {
        auto config = AsyncOpenConfig();
        config.SetInMemoryIndexCacheEnabled(false);
        TAsyncOpenEnv env(config, 209);
        auto& tablet = env.Tablet;

        // The open reads the uncommitted size from LocalDB, so it must not
        // be answered before the append commits even without the index.
        env.SendWriteAndHoldCommit(209, "X\n");

        env.SendAsyncOpen();
        tablet.AssertCreateHandleNoResponse();

        env.ReleaseWriteCommit();

        tablet.AssertWriteDataResponse(S_OK);
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT_VALUES_EQUAL(211, response->Record.GetNodeAttr().GetSize());
    }

    Y_UNIT_TEST(ShouldDelayAsyncCreateHandleUntilAddBlobCompletes)
    {
        auto config = AsyncOpenConfig();
        config.SetWriteBlobThreshold(128_KB);
        TAsyncOpenEnv env(config, 4_KB);
        auto& tablet = env.Tablet;

        // A large aligned write goes through WriteBlob + AddBlob. Hold the
        // AddBlob commit so LocalDB and the cache see different sizes.
        env.SendWriteAndHoldCommit(
            4_KB,
            TString(128_KB, 'b'),
            TEvIndexTabletPrivate::EvAddBlobRequest);
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            GetNodeAttrs(tablet, env.NodeId).GetSize());

        env.SendAsyncOpen();
        tablet.AssertCreateHandleNoResponse();

        env.ReleaseWriteCommit();

        tablet.AssertWriteDataResponse(S_OK);
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(!response->Record.GetGuestKeepCache());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB + 128_KB,
            response->Record.GetNodeAttr().GetSize());
        auto read = tablet.ReadData(response->Record.GetHandle(), 4_KB, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(TString(4_KB, 'b'), read->Record.GetBuffer());

        env.SendAsyncOpen();
        response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(response->Record.GetGuestKeepCache());
    }

    Y_UNIT_TEST(ShouldDelayAsyncCreateHandleUntilSetNodeAttrSizeCompletes)
    {
        TAsyncOpenEnv env(AsyncOpenConfig(), 209);
        auto& tablet = env.Tablet;
        auto& runtime = env.Runtime;

        // Commits must reach the tablet in order, so hold all of them.
        TVector<TAutoPtr<IEventHandle>> heldCommits;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvTablet::EvCommit &&
                    event->Get<TEvTablet::TEvCommit>()->TabletID ==
                        env.TabletId)
                {
                    heldCommits.push_back(std::move(event));
                    return true;
                }

                return false;
            });

        // Resize with its commit held: LocalDB and the in-memory index see
        // different sizes.
        tablet.SendSetNodeAttrRequest(
            TSetNodeAttrArgs(env.NodeId).SetSize(4_KB));
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]() { return !heldCommits.empty(); }});
        UNIT_ASSERT_VALUES_EQUAL(
            209,
            GetNodeAttrs(tablet, env.NodeId).GetSize());

        // The open must not report the uncommitted size.
        env.SendAsyncOpen();
        tablet.AssertCreateHandleNoResponse();

        runtime.SetEventFilter(TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& commit: heldCommits) {
            runtime.Send(commit.Release(), env.NodeIdx);
        }

        tablet.AssertSetNodeAttrResponse(S_OK);
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            response->Record.GetNodeAttr().GetSize());
    }

    Y_UNIT_TEST(ShouldCreateHandleAsyncForUncachedNodeWithoutPendingWrites)
    {
        auto config = AsyncOpenConfig();
        config.SetInMemoryIndexCacheNodesCapacity(2);
        config.SetInMemoryIndexCacheNodeRefsCapacity(1);
        TAsyncOpenEnv env(config, 4_KB);
        auto& tablet = env.Tablet;

        // Evict "test" from the nodes cache (capacity 2: root + one file).
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test3"));

        // No write is in flight, so the open must not wait for its commit
        // even though the node is not in the in-memory index.
        env.SendAsyncOpen();
        auto response = tablet.AssertCreateHandleResponse(S_OK);
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            response->Record.GetNodeAttr().GetSize());
    }

    Y_UNIT_TEST(ShouldCacheAsyncCreateHandleFlagForDuplicateRequests)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        constexpr ui64 requestId = 100500;

        auto createRequest = [&]
        {
            auto request = tablet.CreateCreateHandleRequest(
                id,
                TCreateHandleArgs::RDNLY);
            request->Record.SetAllowAsyncCreateHandle(true);
            request->Record.MutableHeaders()->SetRequestId(requestId);
            return request;
        };

        tablet.SendRequest(createRequest());
        auto response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        const ui64 handle = response->Record.GetHandle();

        // A retry is served from the duplicate cache and must still require
        // confirmation of the handle.
        tablet.SendRequest(createRequest());
        response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT_VALUES_EQUAL(handle, response->Record.GetHandle());

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            requestId);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldIgnoreAsyncCreateHandleOptInIfFeatureDisabled)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(false);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        // Hold the create tx commit to verify that, with the feature disabled,
        // no response is sent before the SessionHandles row becomes durable.
        TAutoPtr<IEventHandle> putEvent;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& ev)
            {
                Y_UNUSED(runtime);
                if (!putEvent &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    putEvent = std::move(ev);
                    return true;
                }

                return false;
            });

        auto request =
            tablet.CreateCreateHandleRequest(id, TCreateHandleArgs::RDNLY);
        request->Record.SetAllowAsyncCreateHandle(true);
        tablet.SendRequest(std::move(request));

        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return putEvent != nullptr;
            }});

        tablet.AssertCreateHandleNoResponse();

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        env.GetRuntime().Send(putEvent.Release(), nodeIdx);

        auto response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT(response->Record.GetHandle());
    }

    Y_UNIT_TEST(ShouldNotMarkShardRedirectCreateHandleAsAsync)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const TString shardId = "shard";
        const TString name = "test";
        const TString shardNodeName = CreateGuidAsString();
        // Model an existing namespace entry that lives in a shard. Opening it
        // on the main tablet should return a redirect, not a local handle.
        CreateExternalRef(tablet, RootNodeId, name, shardId, shardNodeName);

        // Even with async opt-in, a redirect response has no handle to confirm.
        auto request = tablet.CreateCreateHandleRequest(
            RootNodeId,
            name,
            TCreateHandleArgs::RDNLY);
        request->Record.SetAllowAsyncCreateHandle(true);
        tablet.SendRequest(std::move(request));

        auto response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        // HandleCreatedAsync is meaningful only for a real local handle.
        UNIT_ASSERT_VALUES_EQUAL(0, response->Record.GetHandle());
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());
        UNIT_ASSERT_VALUES_EQUAL(
            shardId,
            response->Record.GetShardFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(
            shardNodeName,
            response->Record.GetShardNodeName());
    }

    Y_UNIT_TEST(ShouldRecreateExactHandleOnConfirmCreateHandle)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = 424242;

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldRejectConfirmCreateHandleWithoutOriginalRequestId)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = 424249;

        auto response = tablet.AssertConfirmCreateHandleFailed(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            0);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_INVAL,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        auto describeResponse =
            tablet.AssertDescribeDataFailed(handle, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_BADHANDLE,
            describeResponse->Record.GetError().GetCode(),
            describeResponse->Record.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldRejectConfirmCreateHandleForAnotherShard)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = ShardedId(424250, 1);

        auto response = tablet.AssertConfirmCreateHandleFailed(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_INVALID_STATE,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        auto describeResponse =
            tablet.AssertDescribeDataFailed(handle, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_BADHANDLE,
            describeResponse->Record.GetError().GetCode(),
            describeResponse->Record.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldConfirmCreateHandleIdempotently)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = 424243;

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        // The handle is already created and its tx is committed, so a repeated
        // confirmation has nothing to persist and must be answered right from
        // HandleConfirmCreateHandle - count tablet commits to make sure that no
        // tx is started at all.
        ui32 commitCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvTablet::EvCommit &&
                    event->Get<TEvTablet::TEvCommit>()->TabletID == tabletId)
                {
                    ++commitCount;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        env.GetRuntime().SetObserverFunc(
            TTestActorRuntime::DefaultObserverFunc);

        UNIT_ASSERT_VALUES_EQUAL(0, commitCount);

        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldConfirmAsyncCreateHandleAfterTabletRestart)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        // The early-returned handle is not persisted yet, so recovery must
        // explicitly confirm that exact handle id. Until the grace window
        // expires the tablet asks the client to retry instead of failing the
        // op with E_FS_BADHANDLE, because the client's queued
        // ConfirmCreateHandle is what recreates the handle.
        auto describeResponse = tablet.AssertDescribeDataFailed(
            handle,
            0,
            1_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            describeResponse->Record.GetError().GetCode(),
            describeResponse->Record.GetError().GetMessage());
        UNIT_ASSERT(HasProtoFlag(
            describeResponse->Record.GetError().GetFlags(),
            NCloud::NProto::EF_INSTANT_RETRIABLE));

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        // ConfirmCreateHandle recreates and persists the exact returned handle.
        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldGraceLockOpsOnUnconfirmedHandleAfterTabletRestart)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        // Locking a read-only handle is legitimate (shared locks only), so lock
        // ops race the queued confirmation the same way reads do.
        auto acquireResponse = tablet.AssertAcquireLockFailed(
            handle,
            1,
            0,
            4_KB,
            DefaultPid,
            NProto::E_SHARED);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            acquireResponse->Record.GetError().GetCode(),
            acquireResponse->Record.GetError().GetMessage());

        auto testResponse = tablet.AssertTestLockFailed(
            handle,
            1,
            0,
            4_KB,
            DefaultPid,
            NProto::E_SHARED);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            testResponse->Record.GetError().GetCode(),
            testResponse->Record.GetError().GetMessage());

        auto releaseResponse =
            tablet.AssertReleaseLockFailed(handle, 1, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            releaseResponse->Record.GetError().GetCode(),
            releaseResponse->Record.GetError().GetMessage());

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        tablet.AcquireLock(handle, 1, 0, 4_KB, DefaultPid, NProto::E_SHARED);
        tablet.ReleaseLock(handle, 1, 0, 4_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldExpireUnconfirmedCreateHandleGrace)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        storageConfig.SetUnconfirmedCreateHandleGraceTimeout(
            TDuration::Seconds(5).MilliSeconds());
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        tablet.AdvanceTime(TDuration::Seconds(6));

        // The grace window is over: an unknown handle is a permanently bad
        // handle again.
        auto describeResponse =
            tablet.AssertDescribeDataFailed(handle, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_BADHANDLE,
            describeResponse->Record.GetError().GetCode(),
            describeResponse->Record.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldNotGraceUnconfirmedCreateHandleIfTimeoutIsZero)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        storageConfig.SetUnconfirmedCreateHandleGraceTimeout(0);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        auto describeResponse =
            tablet.AssertDescribeDataFailed(handle, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_BADHANDLE,
            describeResponse->Record.GetError().GetCode(),
            describeResponse->Record.GetError().GetMessage());

        // The handle is still recoverable - only the error code changes.
        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldRestoreCreateHandleDupCacheAfterPostRestartConfirm)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto node =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        constexpr ui64 requestId = 100500;

        auto createRequest = [&]
        {
            auto request = tablet.CreateCreateHandleRequest(
                node,
                TCreateHandleArgs::RDNLY);
            request->Record.SetAllowAsyncCreateHandle(true);
            request->Record.MutableHeaders()->SetRequestId(requestId);
            return request;
        };

        // Hold the create tx commit so both the handle and its dup-cache entry
        // are lost when the tablet restarts.
        TAutoPtr<IEventHandle> putEvent;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& ev)
            {
                Y_UNUSED(runtime);
                if (!putEvent &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    putEvent = std::move(ev);
                    return true;
                }

                return false;
            });

        tablet.SendRequest(createRequest());

        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return putEvent != nullptr;
            }});

        auto response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());

        const ui64 confirmedHandle = response->Record.GetHandle();
        UNIT_ASSERT(confirmedHandle);

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        tablet.RebootTablet();
        tablet.RecoverSession();

        tablet.ConfirmCreateHandle(
            node,
            confirmedHandle,
            TCreateHandleArgs::RDNLY,
            requestId);
        tablet.DescribeData(confirmedHandle, 0, 1_KB);

        // ConfirmCreateHandle restores the lost CreateHandle dup-cache entry.
        // Retrying the original CreateHandle request id returns the same
        // confirmed handle instead of opening another one.
        tablet.SendRequest(createRequest());
        response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
        UNIT_ASSERT(!response->Record.GetHandleCreatedAsync());

        const ui64 rerunHandle = response->Record.GetHandle();
        UNIT_ASSERT_VALUES_EQUAL(confirmedHandle, rerunHandle);

        tablet.DestroyHandle(confirmedHandle);
    }

    Y_UNIT_TEST(ShouldDelayAsyncCreateHandleConfirmUntilCreateCommit)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        // Hold the original create tx commit. ConfirmCreateHandle may execute
        // while the handle exists only in tablet memory, but it must not reply.
        TAutoPtr<IEventHandle> putEvent;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& ev)
            {
                Y_UNUSED(runtime);
                if (!putEvent &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    putEvent = std::move(ev);
                    return true;
                }

                return false;
            });

        auto request =
            tablet.CreateCreateHandleRequest(id, TCreateHandleArgs::RDNLY);
        request->Record.SetAllowAsyncCreateHandle(true);
        request->Record.MutableHeaders()->SetRequestId(100500);
        tablet.SendRequest(std::move(request));

        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return putEvent != nullptr;
            }});

        auto response = tablet.RecvCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
        UNIT_ASSERT(response->Record.GetHandleCreatedAsync());

        const ui64 handle = response->Record.GetHandle();
        UNIT_ASSERT(handle);

        auto confirmRequest = tablet.CreateConfirmCreateHandleRequest(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        tablet.SendRequest(std::move(confirmRequest));

        // Confirm must not return success while the original async create tx is
        // still uncommitted. Otherwise vhost could pop the durable queue entry
        // before the handle is actually reloadable.
        tablet.AssertConfirmCreateHandleNoResponse();

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        env.GetRuntime().Send(putEvent.Release(), nodeIdx);

        auto confirmResponse = tablet.RecvConfirmCreateHandleResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            confirmResponse->Record.GetError().GetCode(),
            confirmResponse->Record.GetError().GetMessage());

        // Once confirm has replied, the preceding create commit is durable
        // enough for the handle to be reloaded.
        tablet.RebootTablet();
        tablet.RecoverSession();

        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldDelayRetriedConfirmCreateHandleUntilRegistrationCommit)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = 424246;

        // Delay the first confirmation commit.
        TAutoPtr<IEventHandle> putEvent;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& ev)
            {
                Y_UNUSED(runtime);
                if (!putEvent &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvPut)
                {
                    putEvent = std::move(ev);
                    return true;
                }

                return false;
            });

        tablet.SendRequest(tablet.CreateConfirmCreateHandleRequest(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500));

        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return putEvent != nullptr;
            }});

        tablet.AssertConfirmCreateHandleNoResponse();

        // The retry must wait for the first confirmation to commit.
        tablet.SendRequest(tablet.CreateConfirmCreateHandleRequest(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500));

        tablet.AssertConfirmCreateHandleNoResponse();

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        env.GetRuntime().Send(putEvent.Release(), nodeIdx);

        for (ui32 i = 0; i < 2; ++i) {
            auto response = tablet.RecvConfirmCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->Record.GetError().GetCode(),
                response->Record.GetError().GetMessage());
        }

        // Both requests completed after the registration became durable.
        tablet.RebootTablet();
        tablet.RecoverSession();

        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldLoadConfirmedCreateHandleAfterTabletRestart)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = 424244;

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        // A confirmed handle must be present after restart, proving that the
        // SessionHandles row was committed and reloaded.
        tablet.RebootTablet();
        tablet.RecoverSession();

        tablet.DescribeData(handle, 0, 1_KB);
        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldRejectConfirmCreateHandleOnCollision)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto node1 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        auto node2 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        auto handle = CreateHandle(tablet, node1, {}, TCreateHandleArgs::RDNLY);

        auto response = tablet.AssertConfirmCreateHandleFailed(
            node2,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_INVALID_STATE,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldRejectAnotherSessionHandle)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetAsyncCreateHandleEnabled(true);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet1(env.GetRuntime(), nodeIdx, tabletId);
        tablet1.InitSession("client1", "session1");

        TIndexTabletClient tablet2(env.GetRuntime(), nodeIdx, tabletId);
        tablet2.InitSession("client2", "session2");

        auto node =
            CreateNode(tablet1, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle =
            CreateHandle(tablet1, node, {}, TCreateHandleArgs::RDNLY);

        auto response = tablet2.AssertConfirmCreateHandleFailed(
            node,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_INVALID_STATE,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        auto readResponse = tablet2.AssertDescribeDataFailed(handle, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_BADHANDLE,
            readResponse->Record.GetError().GetCode(),
            readResponse->Record.GetError().GetMessage());

        auto lockResponse = tablet2.AssertAcquireLockFailed(
            handle,
            1,
            0,
            4_KB,
            DefaultPid,
            NProto::E_SHARED);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_BADHANDLE,
            lockResponse->Record.GetError().GetCode(),
            lockResponse->Record.GetError().GetMessage());

        tablet1.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldRejectConfirmCreateHandleForUnlinkedNode)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto node =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.AssertGetNodeAttrFailed(node);

        const ui64 handle = 424245;
        auto response = tablet.AssertConfirmCreateHandleFailed(
            node,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_NOENT,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldRejectConfirmCreateHandleForUnsupportedNodeTypes)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto dir = CreateNode(
            tablet,
            TCreateNodeArgs::Directory(RootNodeId, "dir"));
        auto response = tablet.AssertConfirmCreateHandleFailed(
            dir,
            424247,
            TCreateHandleArgs::RDNLY,
            100500);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_NODEV,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        auto link = CreateNode(
            tablet,
            TCreateNodeArgs::SymLink(RootNodeId, "link", "target"));
        response = tablet.AssertConfirmCreateHandleFailed(
            link,
            424248,
            TCreateHandleArgs::RDNLY,
            100501);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_NODEV,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldSetGuestKeepCacheProperlyForOffloadedNodes)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetGuestCachingType(NProto::GCT_ANY_READ);
        storageConfig.SetSessionHandleOffloadedStatsCapacity(2);
        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

#define CHECK_HANDLE_STATS(maxSize, sumSize, maxTotalSize, sumTotalSize,       \
                           keepCacheSet)                                       \
    {                                                                          \
        tablet.SendRequest(tablet.CreateUpdateCounters());                     \
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));            \
        TTestRegistryVisitor visitor;                                          \
        registry->Visit(TInstant::Zero(), visitor);                            \
        visitor.ValidateExpectedCounters({                                     \
            {{{"filesystem", "test"},                                          \
              {"sensor", "HandleStatsByNodeMaxSize"}},                         \
             maxSize},                                                         \
            {{{"filesystem", "test"},                                          \
              {"sensor", "HandleStatsByNodeSumSize"}},                         \
             sumSize},                                                         \
            {{{"filesystem", "test"},                                          \
              {"sensor", "HandleStatsByNodeMaxTotalSize"}},                    \
             maxTotalSize},                                                    \
            {{{"filesystem", "test"},                                          \
              {"sensor", "HandleStatsByNodeSumTotalSize"}},                    \
             sumTotalSize},                                                    \
            {{{"filesystem", "test"},                                          \
              {"sensor", "GuestKeepCacheSet"},                                 \
              {"request", "CreateHandle"}},                                    \
             keepCacheSet},                                                    \
        });                                                                    \
    }

        // A confirmed invalidation survives offloading the handle stats.

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto createHandleResponse =
            tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        UNIT_ASSERT(!createHandleResponse->Record.GetGuestKeepCache());
        // Stats={test}, Offloaded={}
        CHECK_HANDLE_STATS(1, 1, 1, 1, 0);
        tablet.ReadData(createHandleResponse->Record.GetHandle(), 0, 1);
        tablet.DestroyHandle(createHandleResponse->Record.GetHandle());
        // Stats={}, Offloaded={test}
        CHECK_HANDLE_STATS(0, 0, 1, 1, 0);

        // Create handle again, should have GuestKeepCache set
        createHandleResponse =
            tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        UNIT_ASSERT(createHandleResponse->Record.GetGuestKeepCache());
        tablet.DestroyHandle(createHandleResponse->Record.GetHandle());

        // Two more new nodes should evict the "test" file from the cache
        for (int i = 0; i < 2; ++i) {
            auto id = CreateNode(
                tablet,
                TCreateNodeArgs::File(RootNodeId, Sprintf("test%d", i)));
            createHandleResponse =
                tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
            UNIT_ASSERT(!createHandleResponse->Record.GetGuestKeepCache());
            tablet.DestroyHandle(createHandleResponse->Record.GetHandle());
        }
        // Stats={}, Offloaded={test0, test1} ("test" was evicted by LRU)
        CHECK_HANDLE_STATS(0, 0, 2, 2, 1);

        // Create handle for the first file again, will not have the
        // GuestKeepCache set because this node was evicted from the cache
        createHandleResponse =
            tablet.CreateHandle(id, TCreateHandleArgs::RDNLY);
        UNIT_ASSERT(!createHandleResponse->Record.GetGuestKeepCache());
        // Stats={test}, Offloaded={test0, test1}
        CHECK_HANDLE_STATS(1, 1, 3, 3, 1);

        tablet.DestroyHandle(createHandleResponse->Record.GetHandle());

#undef CHECK_HANDLE_STATS
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInCreateDestroyHandle)
    {
        const ui32 block = 4_KB;
        const ui32 maxTabletStep = 5;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        TVector<ui64> successfulHandles;
        const size_t targetSuccessfulHandles = 4;

        while (successfulHandles.size() < targetSuccessfulHandles) {
            TString fileName = TStringBuilder()
                               << "file_" << successfulHandles.size();

            tablet.SendCreateHandleRequest(
                RootNodeId,
                fileName,
                TCreateHandleArgs::CREATE);
            auto handleResponse = tablet.RecvCreateHandleResponse();
            reconnectIfNeeded();

            if (FAILED(handleResponse->GetStatus())) {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_REJECTED,
                    handleResponse->GetError().GetCode());
                continue;
            }

            ui64 handle = handleResponse->Record.GetHandle();

            tablet.WriteData(handle, 0, block, 'a');

            successfulHandles.push_back(handle);
        }

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 2,
            "Expected at least 2 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());
        UNIT_ASSERT_VALUES_EQUAL(
            successfulHandles.size(),
            targetSuccessfulHandles);

        for (size_t i = 0; i < successfulHandles.size();) {
            tablet.SendDestroyHandleRequest(successfulHandles[i]);
            auto destroyResponse = tablet.RecvDestroyHandleResponse();
            reconnectIfNeeded();

            if (FAILED(destroyResponse->GetStatus())) {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_REJECTED,
                    destroyResponse->GetError().GetCode());
                continue;
            }

            tablet.SendReadDataRequest(successfulHandles[i], 0, block);
            auto readResponse = tablet.RecvReadDataResponse();
            reconnectIfNeeded();

            UNIT_ASSERT_VALUES_UNEQUAL(S_OK, readResponse->GetStatus());

            ++i;
        }

        UNIT_ASSERT_C(
            rebootTracker.GetGenerationCount() >= 3,
            "Expected at least 3 different generations due to tablet reboot, "
            "got "
                << rebootTracker.GetGenerationCount());
    }

    Y_UNIT_TEST(ShouldDeferNodeDestructionForUnconfirmedHandle)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        WriteFileContent(tablet, id, 1_KB, 'a');

        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        TIndexTabletClient tablet2(env.GetRuntime(), nodeIdx, tabletId);
        tablet2.InitSession("client2", "session2");

        // Another client unlinks the node before the lost handle has been
        // confirmed. The node is unlinked but not destroyed.
        tablet2.UnlinkNode(RootNodeId, "test", false);
        tablet2.AssertGetNodeAttrFailed(RootNodeId, "test");
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        WaitForDeferredNodeDestruction(env, tablet);

        // The confirmed handle keeps the node alive and its data intact.
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));
        auto response = tablet.ReadData(handle, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            CreateBuffer(1_KB, 'a'),
            response->Record.GetBuffer());

        tablet.DestroyHandle(handle);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldDestroyDeferredNodeAfterGraceExpires)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        WriteFileContent(tablet, id, 1_KB, 'a');

        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        // Nobody confirmed the handle, so the node is destroyed once the grace
        // period is over - together with its data.
        WaitForDeferredNodeDestruction(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedBlocksCount());

        auto response = tablet.AssertConfirmCreateHandleFailed(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_FS_NOENT,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldDestroyDeferredNodeWithAnotherTransactionInFlight)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const ui64 id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        tablet.UnlinkNode(
            RootNodeId,
            "test",
            false /* unlinkDirectory */);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        TVector<TAutoPtr<IEventHandle>> heldCommits;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(runtime);

                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId)
                {
                    heldCommits.push_back(std::move(event));
                    return true;
                }

                return false;
            });

        // Keep an unrelated transaction in flight while the regular task
        // starts the deferred node destruction transaction.
        tablet.SendRequest(tablet.CreateCreateNodeRequest(
            TCreateNodeArgs::File(RootNodeId, "blocker")));
        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]() { return !heldCommits.empty(); }});

        tablet.AdvanceTime(TDuration::Seconds(10));
        env.GetRuntime().DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]() { return heldCommits.size() >= 2; }});

        env.GetRuntime().SetEventFilter(
            TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& event: heldCommits) {
            env.GetRuntime().Send(event.Release(), nodeIdx);
        }

        auto response = tablet.RecvCreateNodeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->Record.GetError().GetCode(),
            response->Record.GetError().GetMessage());

        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));
        tablet.AssertAccessNodeFailed(id);
    }

    Y_UNIT_TEST(ShouldDestroyDeferredNodeAfterTabletRestart)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        // The deferred destruction is persistent, so the node is neither
        // leaked nor destroyed too early after another restart.
        tablet.RebootTablet();
        tablet.RecoverSession();
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        WaitForDeferredNodeDestruction(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldNotDeferNodeDestructionIfGraceTimeoutIsZero)
    {
        auto storageConfig = DeferredNodeDestructionConfig();
        storageConfig.SetUnconfirmedCreateHandleGraceTimeout(0);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldNotDeferNodeDestructionIfLimitIsZero)
    {
        auto storageConfig = DeferredNodeDestructionConfig();
        storageConfig.SetMaxDeferredNodeDestructionCount(0);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        // The deferral is disabled, so the unlink is neither deferred nor
        // rejected.
        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldNotDeferDirectoryDestruction)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateNode(tablet, TCreateNodeArgs::Directory(RootNodeId, "dir"));
        CreateAndLoseAsyncHandle(env, tablet, id, 100500);
        UNIT_ASSERT_VALUES_EQUAL(2, GetUsedNodesCount(tablet));

        // A directory can't have handles, so its destruction is never deferred.
        tablet.UnlinkNode(RootNodeId, "dir", true);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldNotDeferDestructionOfNodesCreatedAfterRestart)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));
        UNIT_ASSERT_VALUES_EQUAL(2, GetUsedNodesCount(tablet));

        // No handle for a node created after the restart could have been lost
        // by that restart, so its destruction is not deferred.
        tablet.UnlinkNode(RootNodeId, "test2", false);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldDeferNodeDestructionUponRenameNode)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));

        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        // Renaming over the node unlinks it just like UnlinkNode does.
        tablet.RenameNode(RootNodeId, "test2", RootNodeId, "test");
        UNIT_ASSERT_VALUES_EQUAL(2, GetUsedNodesCount(tablet));

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        WaitForDeferredNodeDestruction(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(2, GetUsedNodesCount(tablet));

        tablet.DestroyHandle(handle);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldDeferNodeDestructionUponDestroyHandle)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        TIndexTabletClient tablet2(env.GetRuntime(), nodeIdx, tabletId);
        tablet2.InitSession("client2", "session2");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle2 =
            CreateHandle(tablet2, id, {}, TCreateHandleArgs::RDNLY);

        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);
        // the tablet was rebooted, so the other client's pipe is stale
        tablet2.ReconnectPipe();
        tablet2.RecoverSession();

        // The node survives the unlink because of the other session's handle.
        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        // Closing that handle would destroy the node - the lost handle is not
        // known to the tablet yet, so the destruction is deferred instead.
        tablet2.DestroyHandle(handle2);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        WaitForDeferredNodeDestruction(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        tablet.DestroyHandle(handle);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldDeferNodeDestructionUponDestroySession)
    {
        TTestEnv env({}, DeferredNodeDestructionConfig());

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        TIndexTabletClient tablet2(env.GetRuntime(), nodeIdx, tabletId);
        tablet2.InitSession("client2", "session2");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateHandle(tablet2, id, {}, TCreateHandleArgs::RDNLY);

        const ui64 handle = CreateAndLoseAsyncHandle(env, tablet, id, 100500);
        // the tablet was rebooted, so the other client's pipe is stale
        tablet2.ReconnectPipe();
        tablet2.RecoverSession();

        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        // Same as ShouldDeferNodeDestructionUponDestroyHandle, but the other
        // session's handles are destroyed by the session cleanup.
        tablet2.DestroySessionInternal();
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        tablet.ConfirmCreateHandle(
            id,
            handle,
            TCreateHandleArgs::RDNLY,
            100500);

        WaitForDeferredNodeDestruction(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));

        tablet.DestroyHandle(handle);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }

    Y_UNIT_TEST(ShouldNotDeferNodeDestructionIfLimitIsReached)
    {
        auto storageConfig = DeferredNodeDestructionConfig();
        storageConfig.SetMaxDeferredNodeDestructionCount(1);
        TTestEnv env({}, storageConfig);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TDynamicCountersPtr counters = new TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto limitExceeded = counters->GetCounter(
            "AppCriticalEvents/DeferredNodeDestructionLimitExceeded",
            true);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));

        CreateAndLoseAsyncHandle(env, tablet, id, 100500);

        // fills up the deferral limit
        tablet.UnlinkNode(RootNodeId, "test", false);
        UNIT_ASSERT_VALUES_EQUAL(2, GetUsedNodesCount(tablet));
        UNIT_ASSERT_VALUES_EQUAL(0, limitExceeded->Val());

        // The limit leaves no room for another deferral. The unlink is not
        // rejected - a retriable error here would be retried in a loop by the
        // leader tablet - the node is destroyed and the event is reported.
        tablet.UnlinkNode(RootNodeId, "test2", false);
        UNIT_ASSERT_VALUES_EQUAL(1, GetUsedNodesCount(tablet));
        UNIT_ASSERT_VALUES_EQUAL(1, limitExceeded->Val());

        WaitForDeferredNodeDestruction(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, GetUsedNodesCount(tablet));
    }
}

}   // namespace NCloud::NFileStore::NStorage
