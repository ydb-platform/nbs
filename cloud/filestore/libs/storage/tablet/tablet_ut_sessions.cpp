#include "tablet.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

// Makes DestroySessionInternal fail: the request is dropped, and its sender
// gets E_REJECTED.
void FailDestroySessionInternal(TTestEnv& env, ui32 nodeIdx)
{
    auto& runtime = env.GetRuntime();

    // An observer and not an event filter: a filter is called from within
    // Send, i.e. while the sender is still in its Bootstrap, and runtime.Send
    // delivers the response to it at once.
    runtime.SetObserverFunc(
        [&runtime, nodeIdx] (TAutoPtr<NActors::IEventHandle>& event) {
            if (event->GetTypeRewrite() !=
                    TEvIndexTablet::EvDestroySessionInternalRequest)
            {
                return NKikimr::TTestActorRuntime::DefaultObserverFunc(event);
            }

            using TResponse = TEvIndexTablet::TEvDestroySessionInternalResponse;
            auto response = std::make_unique<TResponse>(
                MakeError(E_REJECTED, "injected error"));
            runtime.Send(
                new NActors::IEventHandle(
                    event->Sender,
                    event->Recipient,
                    response.release(),
                    0,   // flags
                    event->Cookie),
                nodeIdx);
            return NKikimr::TTestActorRuntime::EEventAction::DROP;
        });
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Sessions)
{
    Y_UNIT_TEST(ShouldTrackClients)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session");
        tablet.DestroySessionInternal();
    }

    Y_UNIT_TEST(ShouldTrackHandles)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session");

        ui64 id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);

        tablet.DestroyHandle(handle);
    }

    Y_UNIT_TEST(ShouldTrackLocks)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tablet, id);

        tablet.AcquireLock(handle, 1, 0, 4_KB);

        auto response = tablet.AssertAcquireLockFailed(handle, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.ReleaseLock(handle, 1, 0, 4_KB);
        tablet.AcquireLock(handle, 2, 0, 4_KB);

        response = tablet.AssertAcquireLockFailed(handle, 1, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.ReleaseLock(handle, 2, 0, 4_KB);
        tablet.AcquireLock(handle, 1, 0, 0);

        response = tablet.AssertAcquireLockFailed(handle, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        response = tablet.AssertAcquireLockFailed(handle, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.DestroyHandle(handle);

        handle = CreateHandle(tablet, id, {}, TCreateHandleArgs::RDNLY);
        tablet.AssertTestLockFailed(handle, 1, 0, 4_KB);
        tablet.AssertAcquireLockFailed(handle, 1, 0, 4_KB);
    }

    Y_UNIT_TEST(ShouldTrackSharedLocks)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);

        tablet.AcquireLock(handle, 1, 0, 4_KB, DefaultPid, NProto::E_SHARED);
        tablet.AcquireLock(handle, 2, 0, 4_KB, DefaultPid, NProto::E_SHARED);

        auto response = tablet.AssertAcquireLockFailed(handle, 1, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        response = tablet.AssertAcquireLockFailed(handle, 1, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.AcquireLock(handle, 3, 0, 4_KB, DefaultPid, NProto::E_SHARED);

        tablet.DestroyHandle(handle);

        handle = CreateHandle(tablet, id, {}, TCreateHandleArgs::WRNLY);
        tablet.AssertTestLockFailed(handle, 1, 0, 4_KB, DefaultPid, NProto::E_SHARED);
        tablet.AssertAcquireLockFailed(handle, 1, 0, 4_KB, DefaultPid, NProto::E_SHARED);
    }

    Y_UNIT_TEST(ShouldCleanupLocksKeptBySession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session");

        auto id1 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));

        ui64 handle1 = CreateHandle(tablet, id1);
        ui64 handle2 = CreateHandle(tablet, id2);

        tablet.AcquireLock(handle1, 1, 0, 0);
        tablet.AcquireLock(handle2, 1, 0, 4_KB);

        tablet.RebootTablet();
        tablet.DestroySessionInternal();
        tablet.RebootTablet();

        tablet.InitSession("client", "session2");
        handle1 = CreateHandle(tablet, id1);
        tablet.AcquireLock(handle1, 1, 0, 4_KB);

        auto response = tablet.AssertAcquireLockFailed(handle1, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);
    }

    Y_UNIT_TEST(ShouldCreateHandlesAndFiles)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id1 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        tablet.CreateHandle(id1, TCreateHandleArgs::CREATE);
        tablet.CreateHandle(id1, TCreateHandleArgs::RDWR);

        auto response2 = tablet.CreateHandle(RootNodeId, "xxx", TCreateHandleArgs::CREATE);
        auto id2 = response2->Record.GetNodeAttr().GetId();
        UNIT_ASSERT(id2 != InvalidNodeId);

        auto response3 = tablet.CreateHandle(RootNodeId, "yyy", TCreateHandleArgs::CREATE_EXL);
        auto id3 = response3->Record.GetNodeAttr().GetId();
        UNIT_ASSERT(id3 != InvalidNodeId);

        auto response = tablet.ListNodes(RootNodeId);
        const auto& names = response->Record.GetNames();
        UNIT_ASSERT_VALUES_EQUAL(names.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(names[0], "test");
        UNIT_ASSERT_VALUES_EQUAL(names[1], "xxx");
        UNIT_ASSERT_VALUES_EQUAL(names[2], "yyy");

        const auto& nodes = response->Record.GetNodes();
        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(nodes.Get(0).GetId(), id1);
        UNIT_ASSERT_VALUES_EQUAL(nodes.Get(1).GetId(), id2);
        UNIT_ASSERT_VALUES_EQUAL(nodes.Get(2).GetId(), id3);
        UNIT_ASSERT_VALUES_EQUAL(nodes.Get(2).GetLinks(), 1);
    }

    Y_UNIT_TEST(ShouldNotCreateInvalidHandles)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        tablet.AssertCreateHandleFailed(100500, TCreateHandleArgs::RDWR);
        // create file under file node
        tablet.AssertCreateHandleFailed(id, "xxx", TCreateHandleArgs::CREATE);
        // create the same file with O_EXCL
        tablet.AssertCreateHandleFailed(RootNodeId, "test", TCreateHandleArgs::CREATE_EXL);
        // open non existent file w/o O_CREAT
        tablet.AssertCreateHandleFailed(RootNodeId, "xxx", TCreateHandleArgs::RDWR);
    }

    Y_UNIT_TEST(ShouldKeepFileByOpenHandle)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.UnlinkNode(RootNodeId, "test", false);

        auto attrs = GetNodeAttrs(tablet, id);
        UNIT_ASSERT_VALUES_EQUAL(attrs.GetId(), id);
        UNIT_ASSERT_VALUES_EQUAL(attrs.GetSize(), 0);

        tablet.WriteData(handle, 0, 1_KB, '1');
        UNIT_ASSERT_VALUES_EQUAL(GetNodeAttrs(tablet, id).GetSize(), 1_KB);

        auto buffer = ReadData(tablet, handle, 16_KB, 0);
        UNIT_ASSERT_VALUES_EQUAL(buffer.size(), 1_KB);
        auto expected = TString(1_KB, '1');
        UNIT_ASSERT_VALUES_EQUAL(buffer, expected);

        tablet.DestroyHandle(handle);
        tablet.AssertGetNodeAttrFailed(id);
        tablet.AssertWriteDataFailed(handle, 0, 1_KB, '2');
        tablet.AssertReadDataFailed(handle, 16_KB, 0);
    }

    Y_UNIT_TEST(ShouldCleanupHandlesAndNodesKeptBySession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(tablet, id);

        tablet.UnlinkNode(RootNodeId, "test", false);
        tablet.WriteData(handle, 0, 1_KB, '1');

        tablet.DestroySessionInternal();

        tablet.InitSession("client", "session");

        tablet.AssertGetNodeAttrFailed(id);
        tablet.AssertWriteDataFailed(handle, 0, 1_KB, '2');
        tablet.AssertReadDataFailed(handle, 0, 1_KB);
    }

    Y_UNIT_TEST(ShouldRestoreClientSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        TString sessionId;
        {
            auto response = tablet.CreateSessionInternal(
                "client",
                "session",  // sessionId
                "",         // checkpointId
                0,
                false,
                true        // restoreClientSession
            );
            sessionId = response->Record.GetSessionId();
        }
        UNIT_ASSERT_VALUES_EQUAL("session", sessionId);

        tablet.SetHeaders("client", sessionId, 0);

        ui64 id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        ui64 handle = CreateHandle(tablet, id);
        tablet.WriteData(handle, 0, 4_KB, '0');

        {
            auto response = tablet.CreateSessionInternal(
                "client",
                "vasya",    // sessionId
                "",         // checkpointId
                0,
                false,
                true        // restoreClientSession
            );
            UNIT_ASSERT_VALUES_EQUAL("session", response->Record.GetSessionId());
        }

        {
            auto response = tablet.CreateSessionInternal(
                "client",
                "",         // sessionId
                "",         // checkpointId
                0,
                false,
                true        // restoreClientSession
            );
            UNIT_ASSERT_VALUES_EQUAL("session", response->Record.GetSessionId());
        }

        TString expected;
        expected.ReserveAndResize(4_KB);
        memset(expected.begin(), '0', 4_KB);

        {
            auto response = tablet.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }
    }

    Y_UNIT_TEST(ShouldResetSessionState)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id1 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle1 = CreateHandle(tablet, id1);
        tablet.AcquireLock(handle1, 1, 0, 1_KB);

        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "xxx"));
        CreateHandle(tablet, id2);
        tablet.UnlinkNode(RootNodeId, "xxx", false);

        tablet.ResetSession("client", "session", 0, "state");

        // check that handles are invalidated
        auto lock = tablet.AssertAcquireLockFailed(handle1, 1, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL(lock->Record.GetError().GetCode(), (ui32)E_FS_BADHANDLE);

        // check that locks are invalidated
        handle1 = CreateHandle(tablet, id1);
        tablet.AcquireLock(handle1, 2, 0, 1_KB);

        // check that nodes are cleaned up
        tablet.AssertAccessNodeFailed(id2);

        // check that state is properly returned
        auto create = tablet.CreateSessionInternal("client", "session");
        UNIT_ASSERT_VALUES_EQUAL(create->Record.GetSessionState(), "state");

        tablet.ResetSession("client", "session", 0, "");

        // check that state is properly updated
        create = tablet.CreateSessionInternal("client", "session");
        UNIT_ASSERT_VALUES_EQUAL(create->Record.GetSessionState(), "");
    }

    Y_UNIT_TEST(ShouldResetSessionInBatches)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(2);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id1 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle1 = CreateHandle(tablet, id1);
        CreateHandle(tablet, id1);
        tablet.AcquireLock(handle1, 1, 0, 1_KB);

        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "xxx"));
        CreateHandle(tablet, id2);
        CreateHandle(tablet, id2);
        tablet.UnlinkNode(RootNodeId, "xxx", false);

        auto id3 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "yyy"));
        CreateHandle(tablet, id3);
        tablet.UnlinkNode(RootNodeId, "yyy", false);

        auto statsBefore = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(5, statsBefore.GetUsedHandlesCount());

        ui32 commitCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<NActors::IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId)
                {
                    ++commitCount;
                }
                return NKikimr::TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.ResetSession("client", "session", 0, "state");

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        // 5 handles, 2 per tx => 3 chained transactions
        UNIT_ASSERT_VALUES_EQUAL(3, commitCount);

        auto statsAfter = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, statsAfter.GetUsedHandlesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, statsAfter.GetUsedLocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            statsBefore.GetUsedNodesCount() - 2,
            statsAfter.GetUsedNodesCount());

        // check that unlinked nodes are cleaned up
        tablet.AssertAccessNodeFailed(id2);
        tablet.AssertAccessNodeFailed(id3);

        // check that handles and locks are invalidated
        auto lock = tablet.AssertAcquireLockFailed(handle1, 1, 0, 1_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_BADHANDLE,
            lock->Record.GetError().GetCode());

        // check that state is properly returned
        auto create = tablet.CreateSessionInternal("client", "session");
        UNIT_ASSERT_VALUES_EQUAL("state", create->Record.GetSessionState());
    }

    Y_UNIT_TEST(ShouldResumeResetSessionInterruptedByReboot)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }

        // drop commits after the first 3 to freeze reset progress
        ui32 commitCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<NActors::IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId &&
                    ++commitCount > 3)
                {
                    return NKikimr::TTestActorRuntime::EEventAction::DROP;
                }
                return NKikimr::TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.SendResetSessionRequest("client", "session", 0, "state");

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return commitCount > 3; }});

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        tablet.RebootTablet();

        // interrupted reset is rejected upon tablet shutdown
        auto response = tablet.RecvResetSessionResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->Record.GetError().GetCode());

        tablet.InitSession("client", "session");

        // 3 committed batches => 3 of 10 handles destroyed before the reboot
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            GetStorageStats(tablet).GetUsedHandlesCount());

        // interrupted reset must not update session state
        auto create = tablet.CreateSessionInternal("client", "session");
        UNIT_ASSERT_VALUES_EQUAL("", create->Record.GetSessionState());
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            GetStorageStats(tablet).GetUsedHandlesCount());

        tablet.ResetSession("client", "session", 0, "state");

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        create = tablet.CreateSessionInternal("client", "session");
        UNIT_ASSERT_VALUES_EQUAL("state", create->Record.GetSessionState());
    }

    Y_UNIT_TEST(ShouldRejectResetSessionInterruptedBySessionRecovery)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }

        // hold commits after the first 3 to freeze reset progress
        ui32 commitCount = 0;
        TVector<TAutoPtr<NActors::IEventHandle>> heldCommits;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, TAutoPtr<NActors::IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId &&
                    ++commitCount > 3)
                {
                    heldCommits.push_back(std::move(event));
                    return true;
                }
                return false;
            });

        tablet.SendResetSessionRequest("client", "session", 0, "state");

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return !heldCommits.empty(); }});

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto resetSessionInterrupted = counters->GetCounter(
            "AppCriticalEvents/ResetSessionInterrupted",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, resetSessionInterrupted->Val());

        // migration: the session is recovered with a newer seq no while
        // the reset is frozen mid-chain
        tablet.SendCreateSessionInternalRequest(
            "client",
            "session",
            "" /* checkpointId */,
            1 /* mountSeqNo */,
            false /* readOnly */);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        env.GetRuntime().SetEventFilter(
            NKikimr::TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& ev: heldCommits) {
            env.GetRuntime().Send(ev.Release(), nodeIdx);
        }

        {
            auto response = tablet.RecvCreateSessionInternalResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                response->GetError().GetCode());
        }

        auto response = tablet.RecvResetSessionResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->Record.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, resetSessionInterrupted->Val());

        // batches 1-4 committed => 4 of 10 handles destroyed
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            GetStorageStats(tablet).GetUsedHandlesCount());

        // interrupted reset must not update session state
        auto create = tablet.CreateSessionInternal(
            "client",
            "session",
            "" /* checkpointId */,
            1 /* mountSeqNo */,
            false /* readOnly */);
        UNIT_ASSERT_VALUES_EQUAL("", create->Record.GetSessionState());
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            GetStorageStats(tablet).GetUsedHandlesCount());

        tablet.ResetSession("client", "session", 1, "state");

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        create = tablet.CreateSessionInternal(
            "client",
            "session",
            "" /* checkpointId */,
            1 /* mountSeqNo */,
            false /* readOnly */);
        UNIT_ASSERT_VALUES_EQUAL("state", create->Record.GetSessionState());
    }

    Y_UNIT_TEST(ShouldRejectResetSessionInterruptedByDestroySession)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }

        // hold commits after the first 3 to freeze destroy progress
        ui32 commitCount = 0;
        TVector<TAutoPtr<NActors::IEventHandle>> heldCommits;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, TAutoPtr<NActors::IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId &&
                    ++commitCount > 3)
                {
                    heldCommits.push_back(std::move(event));
                    return true;
                }
                return false;
            });

        tablet.SendDestroySessionInternalRequest();

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return !heldCommits.empty(); }});

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto resetSessionInterrupted = counters->GetCounter(
            "AppCriticalEvents/ResetSessionInterrupted",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, resetSessionInterrupted->Val());

        // the reset joins while the destroy is frozen mid-chain, the destroy
        // wins the race and removes the session from under the reset
        tablet.SendResetSessionRequest("client", "session", 0, "state");
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        env.GetRuntime().SetEventFilter(
            NKikimr::TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& ev: heldCommits) {
            env.GetRuntime().Send(ev.Release(), nodeIdx);
        }

        {
            auto response = tablet.RecvDestroySessionInternalResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                response->GetError().GetCode());
        }

        auto response = tablet.RecvResetSessionResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->Record.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, resetSessionInterrupted->Val());

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        auto create = tablet.CreateSessionInternal("client", "session");
        UNIT_ASSERT_VALUES_EQUAL("", create->Record.GetSessionState());
    }

    Y_UNIT_TEST(ShouldDestroySessionInBatches)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(2);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id1 =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle1 = CreateHandle(tablet, id1);
        CreateHandle(tablet, id1);
        tablet.AcquireLock(handle1, 1, 0, 1_KB);

        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "xxx"));
        CreateHandle(tablet, id2);
        CreateHandle(tablet, id2);
        tablet.UnlinkNode(RootNodeId, "xxx", false);

        auto id3 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "yyy"));
        CreateHandle(tablet, id3);
        tablet.UnlinkNode(RootNodeId, "yyy", false);

        auto statsBefore = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(5, statsBefore.GetUsedHandlesCount());

        ui32 commitCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<NActors::IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId)
                {
                    ++commitCount;
                }
                return NKikimr::TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.DestroySessionInternal();

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        // 5 handles, 2 per tx => 3 chained transactions
        UNIT_ASSERT_VALUES_EQUAL(3, commitCount);

        auto statsAfter = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, statsAfter.GetUsedHandlesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, statsAfter.GetUsedLocksCount());
        UNIT_ASSERT_VALUES_EQUAL(0, statsAfter.GetUsedSessionsCount());
        UNIT_ASSERT_VALUES_EQUAL(
            statsBefore.GetUsedNodesCount() - 2,
            statsAfter.GetUsedNodesCount());

        // check that unlinked nodes are cleaned up
        tablet.InitSession("client", "session");
        tablet.AssertAccessNodeFailed(id2);
        tablet.AssertAccessNodeFailed(id3);
    }

    Y_UNIT_TEST(ShouldResumeDestroySessionInterruptedByReboot)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }

        // drop commits after the first 3 to freeze destroy progress
        ui32 commitCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<NActors::IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId &&
                    ++commitCount > 3)
                {
                    return NKikimr::TTestActorRuntime::EEventAction::DROP;
                }
                return NKikimr::TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.SendDestroySessionInternalRequest();

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return commitCount > 3; }});

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        tablet.RebootTablet();

        // interrupted destroy is rejected upon tablet shutdown
        auto response = tablet.RecvDestroySessionInternalResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->GetError().GetCode());

        tablet.InitSession("client", "session");

        // 3 committed batches => 3 of 10 handles destroyed before the reboot
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            GetStorageStats(tablet).GetUsedHandlesCount());

        tablet.DestroySessionInternal();

        auto stats = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedHandlesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedSessionsCount());
    }

    Y_UNIT_TEST(ShouldRejectDestroySessionInterruptedBySessionRecovery)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }

        // hold commits after the first 3 to freeze destroy progress
        ui32 commitCount = 0;
        TVector<TAutoPtr<NActors::IEventHandle>> heldCommits;
        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, TAutoPtr<NActors::IEventHandle>& event)
            {
                Y_UNUSED(runtime);
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId &&
                    ++commitCount > 3)
                {
                    heldCommits.push_back(std::move(event));
                    return true;
                }
                return false;
            });

        tablet.SendDestroySessionInternalRequest();

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return !heldCommits.empty(); }});

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto destroySessionInterrupted = counters->GetCounter(
            "AppCriticalEvents/DestroySessionInterrupted",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, destroySessionInterrupted->Val());

        // migration: the session is recovered with a newer seq no while
        // the destroy is frozen mid-chain
        tablet.SendCreateSessionInternalRequest(
            "client",
            "session",
            "" /* checkpointId */,
            1 /* mountSeqNo */,
            false /* readOnly */);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        env.GetRuntime().SetEventFilter(
            NKikimr::TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& ev: heldCommits) {
            env.GetRuntime().Send(ev.Release(), nodeIdx);
        }

        {
            auto response = tablet.RecvCreateSessionInternalResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                response->GetError().GetCode());
        }

        auto response = tablet.RecvDestroySessionInternalResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, destroySessionInterrupted->Val());

        // batches 1-4 committed => 4 of 10 handles destroyed
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            GetStorageStats(tablet).GetUsedHandlesCount());

        // the recovered session must survive the interrupted destroy
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetStorageStats(tablet).GetUsedSessionsCount());

        tablet.WithSessionSeqNo(1);
        tablet.DestroySessionInternal();

        auto stats = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedHandlesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedSessionsCount());
    }

    Y_UNIT_TEST(ShouldRejectDestroySessionInterruptedByAnotherDestroySession)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto destroySessionInterrupted = counters->GetCounter(
            "AppCriticalEvents/DestroySessionInterrupted",
            true);
        UNIT_ASSERT_VALUES_EQUAL(0, destroySessionInterrupted->Val());

        ui32 commitCount = 0;
        env.GetRuntime().SetObserverFunc(
            [&](TAutoPtr<NActors::IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == NKikimr::TEvTablet::EvCommit &&
                    event->Get<NKikimr::TEvTablet::TEvCommit>()->TabletID ==
                        tabletId)
                {
                    ++commitCount;
                }
                return NKikimr::TTestActorRuntime::DefaultObserverFunc(event);
            });

        tablet.SendDestroySessionInternalRequest();

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return commitCount >= 3; }});

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        // the second destroy interleaves with the first one, the loser
        // observes the session destroyed by the winner mid-chain
        tablet.SendDestroySessionInternalRequest();

        TVector<ui32> codes;
        codes.push_back(
            tablet.RecvDestroySessionInternalResponse()->GetError().GetCode());
        codes.push_back(
            tablet.RecvDestroySessionInternalResponse()->GetError().GetCode());
        Sort(codes);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, codes[0]);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, codes[1]);
        UNIT_ASSERT_VALUES_EQUAL(1, destroySessionInterrupted->Val());

        auto stats = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedHandlesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedSessionsCount());
    }

    Y_UNIT_TEST(ShouldCleanupHandlesAndLocksKeptBySession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto id = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle1 = CreateHandle(tablet, id);
        auto handle2 = CreateHandle(tablet, id);

        tablet.AcquireLock(handle1, 1, 0, 1_KB);
        tablet.AcquireLock(handle1, 1, 1_KB, 1_KB);

        tablet.AssertAcquireLockFailed(handle2, 2, 0, 1_KB);
        tablet.DestroyHandle(handle1);

        tablet.AcquireLock(handle2, 1, 0, 1_KB);
        tablet.AcquireLock(handle2, 1, 1_KB, 1_KB);

        tablet.DestroySessionInternal();
        tablet.InitSession("client", "session");

        auto handle3 = CreateHandle(tablet, id);
        tablet.AcquireLock(handle3, 1, 0, 1_KB);
        tablet.AcquireLock(handle3, 1, 1_KB, 1_KB);
    }

    Y_UNIT_TEST(ShouldDeduplicateCreateHandleRequests)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto createRequest = [&] (ui64 reqId) {
            auto request = tablet.CreateCreateHandleRequest(
                RootNodeId,
                "xxx",
                TCreateHandleArgs::CREATE_EXL);
            request->Record.MutableHeaders()->SetRequestId(reqId);

            return std::move(request);
        };

        ui64 handle = 0;
        tablet.SendRequest(createRequest(100500));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->Record.GetError()));

            handle = response->Record.GetHandle();
            UNIT_ASSERT(handle);
        }

        tablet.SendRequest(createRequest(100500));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->GetError()));

            UNIT_ASSERT_VALUES_EQUAL(handle, response->Record.GetHandle());
        }

        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        tablet.SendRequest(createRequest(100500));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(handle, response->Record.GetHandle());
        }

        tablet.SendRequest(createRequest(100501));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(HasError(response->GetError()));
        }
    }

    Y_UNIT_TEST(ShouldCleanupDedupCacheKeptBySession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto createRequest = [&] (ui64 reqId, const TString& name) {
            auto request = tablet.CreateCreateHandleRequest(
                RootNodeId,
                name,
                TCreateHandleArgs::CREATE_EXL);
            request->Record.MutableHeaders()->SetRequestId(reqId);

            return std::move(request);
        };

        tablet.SendRequest(createRequest(100500, "xxx"));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->Record.GetError()));
        }

        tablet.SendRequest(createRequest(100501, "yyy"));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->GetError()));
        }

        tablet.SendRequest(createRequest(100500, "xxx"));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->Record.GetError()));
        }

        tablet.SendRequest(createRequest(100501, "yyy"));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(!HasError(response->GetError()));
        }

        tablet.DestroySessionInternal();
        tablet.InitSession("client", "session");

        tablet.SendRequest(createRequest(100500, "xxx"));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(HasError(response->Record.GetError()));
        }

        tablet.SendRequest(createRequest(100501, "yyy"));
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT(HasError(response->GetError()));
        }
    }

    Y_UNIT_TEST(ChangeCacheTest)
    {
        NKikimr::NSharedCache::TSharedCacheConfig sharedCacheConfig;
        sharedCacheConfig.SetMemoryLimit(0);
        TTestEnv env({}, {}, &sharedCacheConfig);
        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);
        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto cacheSize = env.GetPrivateCacheSize(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(cacheSize, 393216);

        env.UpdatePrivateCacheSize(tabletId, 10000000);
        cacheSize = env.GetPrivateCacheSize(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(cacheSize, 10000000);
    }

    Y_UNIT_TEST(ShouldProperlyHandleSeqNoInDestroySession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session", {}, 2);

        auto id1 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));

        ui64 handle1 = CreateHandle(tablet, id1);
        ui64 handle2 = CreateHandle(tablet, id2);

        tablet.AcquireLock(handle1, 1, 0, 0);
        tablet.AcquireLock(handle2, 1, 0, 4_KB);

        tablet.RebootTablet();
        tablet.DestroySessionInternal(1);
        tablet.RebootTablet();

        tablet.InitSession("client", "session2");
        handle1 = CreateHandle(tablet, id1);
        auto response = tablet.AssertAcquireLockFailed(handle1, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.InitSession("client", "session", {}, 2);
        tablet.DestroySessionInternal(2);

        tablet.InitSession("client", "session2");
        handle1 = CreateHandle(tablet, id1);
        tablet.AcquireLock(handle1, 2, 0, 4_KB);
    }

    Y_UNIT_TEST(ShouldProperlyHandleSeqNoInResetSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session", {}, 2);

        auto id1 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test1"));
        auto id2 = CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test2"));

        ui64 handle1 = CreateHandle(tablet, id1);
        ui64 handle2 = CreateHandle(tablet, id2);

        tablet.AcquireLock(handle1, 1, 0, 0);
        tablet.AcquireLock(handle2, 1, 0, 4_KB);

        tablet.RebootTablet();
        tablet.ResetSession("client", "session", 1, "");
        tablet.RebootTablet();

        tablet.InitSession("client", "session2");
        handle1 = CreateHandle(tablet, id1);
        auto response = tablet.AssertAcquireLockFailed(handle1, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.InitSession("client", "session", {}, 2);
        tablet.ResetSession("client", "session", 2, "");

        tablet.InitSession("client", "session2");
        tablet.AcquireLock(handle1, 2, 0, 4_KB);
    }

    Y_UNIT_TEST(ShouldPreserveSessionStateWhileRestoreClientSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        TString sessionId;
        {
            auto response = tablet.CreateSessionInternal(
                "client",
                "session",  // sessionId
                "",         // checkpointId
                0,
                false,
                true        // restoreClientSession
            );
            sessionId = response->Record.GetSessionId();
        }
        UNIT_ASSERT_VALUES_EQUAL("session", sessionId);

        tablet.ResetSession("client", "session", 0, "hello");
        tablet.RebootTablet();

        {
            auto response = tablet.CreateSessionInternal(
                "client",
                "vasya",    // sessionId
                "",         // checkpointId
                1,
                false,
                true        // restoreClientSession
            );
            UNIT_ASSERT_VALUES_EQUAL("session", response->Record.GetSessionId());
            UNIT_ASSERT_VALUES_EQUAL("hello", response->Record.GetSessionState());
        }

        tablet.RebootTablet();

        {
            auto response = tablet.CreateSessionInternal(
                "client",
                "",         // sessionId
                "",         // checkpointId
                2,
                false,
                true        // restoreClientSession
            );
            UNIT_ASSERT_VALUES_EQUAL("session", response->Record.GetSessionId());
            UNIT_ASSERT_VALUES_EQUAL("hello", response->Record.GetSessionState());
        }
    }

    Y_UNIT_TEST(ShouldLoadSessionStateWithNonUtf8Ids)
    {
        // ClientId, SessionId and OriginFqdn come from request headers and may
        // hold arbitrary bytes. The tablet persists them, and LoadState must be
        // able to parse them back: when these fields were proto `string`s, a
        // non-UTF-8 value was stored fine but made LoadState VERIFY on every
        // restart.
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        // Non-UTF-8 values.
        const TString clientId =
            "^\xa7" "H\x16" "NSLN\xa5\x83\xe4\xf6\xf4@\xcc\xa5";
        const TString sessionId = "\xff\xfe" "session";
        const TString originFqdn = "\xc3\x28" "host";

        {
            auto request =
                tablet.CreateCreateSessionInternalRequest(clientId, sessionId);
            request->Record.MutableHeaders()->SetOriginFqdn(originFqdn);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvCreateSessionInternalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                sessionId,
                response->Record.GetSessionId());
        }
        tablet.SetHeaders(clientId, sessionId, 0);

        // Persist a handle, a lock and a dup cache entry for the session too.
        const ui64 id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const ui64 handle = CreateHandle(tablet, id);
        tablet.AcquireLock(handle, 1, 0, 4_KB);

        auto createDedupRequest = [&] () {
            auto request = tablet.CreateCreateHandleRequest(
                RootNodeId,
                "dedup",
                TCreateHandleArgs::CREATE_EXL);
            request->Record.MutableHeaders()->SetRequestId(100500);
            return request;
        };

        ui64 dedupHandle = 0;
        tablet.SendRequest(createDedupRequest());
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            dedupHandle = response->Record.GetHandle();
            UNIT_ASSERT(dedupHandle);
        }

        // Sessions, session history, handles, locks and the dup cache are all
        // read back here.
        tablet.RebootTablet();
        tablet.InitSession(clientId, sessionId);

        // The lock survived the reboot...
        auto lockResponse = tablet.AssertAcquireLockFailed(handle, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_FS_WOULDBLOCK,
            lockResponse->GetError().GetCode());

        // ...as did the dup cache entry...
        tablet.SendRequest(createDedupRequest());
        {
            auto response = tablet.RecvCreateHandleResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(dedupHandle, response->Record.GetHandle());
        }

        // ...and both handles.
        tablet.DestroyHandle(handle);
        tablet.DestroyHandle(dedupHandle);
        tablet.DestroySessionInternal();
    }

    Y_UNIT_TEST(ShouldSupportInterhostMigrationScenarioInPresentsOfResets)
    {
        TTestEnvConfig envCfg;
        envCfg.DynamicNodes = 2;
        TTestEnv env(envCfg);


        ui32 nodeIdx1 = env.AddDynamicNode();
        ui32 nodeIdx2 = env.AddDynamicNode();

        ui64 tabletId = env.BootIndexTablet(nodeIdx1);

        TIndexTabletClient tclient1(env.GetRuntime(), nodeIdx1, tabletId);
        TIndexTabletClient tclient2(env.GetRuntime(), nodeIdx2, tabletId);

        tclient1.InitSession("client1", "session", "", 1, false);
        tclient2.InitSession("client1", "session", "", 2, true);

        tclient1.WithSessionSeqNo(1);
        tclient2.WithSessionSeqNo(2);

        auto id = CreateNode(tclient1, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tclient1, id);
        tclient1.WriteData(handle, 0, 4_KB, '0');
        tclient1.WriteData(handle, 100, 10, 'a');

        tclient1.RebootTablet();
        tclient2.ReconnectPipe();

        tclient2.InitSession("client1", "session", "", 2, false);
        tclient1.DestroySessionInternal();

        TString expected;
        expected.ReserveAndResize(4_KB);
        memset(expected.begin(), '0', 4_KB);
        memset(expected.begin() + 100, 'a', 10);

        {
            auto response = tclient2.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }
    }

    Y_UNIT_TEST(ShouldSupportInterhostMigrationRollbackScenarioInPresenseOfResets)
    {
        TTestEnvConfig envCfg;
        envCfg.DynamicNodes = 2;
        TTestEnv env(envCfg);


        ui32 nodeIdx1 = env.AddDynamicNode();
        ui32 nodeIdx2 = env.AddDynamicNode();

        ui64 tabletId = env.BootIndexTablet(nodeIdx1);

        TIndexTabletClient tclient1(env.GetRuntime(), nodeIdx1, tabletId);
        TIndexTabletClient tclient2(env.GetRuntime(), nodeIdx2, tabletId);

        tclient1.InitSession("client1", "session", "", 1, false, true);
        tclient2.InitSession("client1", "session", "", 2, true, true);

        tclient1.WithSessionSeqNo(1);
        tclient2.WithSessionSeqNo(2);

        auto id = CreateNode(tclient1, TCreateNodeArgs::File(RootNodeId, "test"));
        ui64 handle = CreateHandle(tclient1, id);
        tclient1.WriteData(handle, 0, 4_KB, '0');
        tclient1.WriteData(handle, 100, 10, 'a');

        tclient1.RebootTablet();
        tclient2.ReconnectPipe();

        tclient2.DestroySessionInternal();
        tclient1.InitSession("client1", "session", "", 1, true, true);

        TString expected;
        expected.ReserveAndResize(4_KB);
        memset(expected.begin(), '0', 4_KB);
        memset(expected.begin() + 100, 'a', 10);

        {
            auto response = tclient1.ReadData(handle, 0, 4_KB);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_VALUES_EQUAL(expected, buffer);
        }
    }

    void DoTestShouldReturnFeaturesInCreateSessionResponse(
        const NProto::TStorageConfig& config,
        const NProto::TFileStoreFeatures& expected)
    {
        TTestEnv env({}, config);

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto response = tablet.CreateSessionInternal("client", "session");
        const auto& features = response->Record.GetFileStore().GetFeatures();
        UNIT_ASSERT_VALUES_EQUAL(features.DebugString(), expected.DebugString());
    }

    Y_UNIT_TEST(ShouldReturnFeaturesInCreateSessionResponse)
    {
        NProto::TStorageConfig config;
        NProto::TFileStoreFeatures features;
        features.SetThreeStageWriteThreshold(64_KB);
        features.SetPreferredBlockSize(4_KB);
        features.SetHasXAttrs(true);
        features.SetMaxFuseLoopThreads(1);
        features.SetTabletDirectRdmaEnabled(false);
        features.SetAsyncHandleOperationIdlePeriod(
            TDuration::MilliSeconds(50).MilliSeconds());
        features.SetAsyncHandleOperationBatchSize(32);

        DoTestShouldReturnFeaturesInCreateSessionResponse(config, features);

        config.SetTwoStageReadEnabled(true);
        config.SetTwoStageReadThreshold(64_KB);
        config.SetThreeStageWriteEnabled(true);
        config.SetThreeStageWriteThreshold(10_MB);
        config.SetEntryTimeout(TDuration::Seconds(10).MilliSeconds());
        config.SetNegativeEntryTimeout(TDuration::Seconds(1).MilliSeconds());
        config.SetAttrTimeout(TDuration::Seconds(20).MilliSeconds());
        config.SetXAttrCacheTimeout(TDuration::Seconds(30).MilliSeconds());
        config.SetXAttrCacheLimit(1024);
        config.SetNodeRefCacheLimit(2048);
        config.SetNodeAttrsCacheLimit(4096);
        config.SetPreferredBlockSizeMultiplier(2);
        config.SetAsyncDestroyHandleEnabled(true);
        config.SetAsyncDestroyReadOnlyHandleEnabled(true);
        config.SetAsyncHandleOperationIdlePeriod(
            TDuration::MilliSeconds(100).MilliSeconds());
        config.SetAsyncHandleOperationDrainPeriod(
            TDuration::MilliSeconds(10).MilliSeconds());
        config.SetAsyncHandleOperationBatchSize(32);
        config.SetGuestPageCacheDisabled(true);
        config.SetExtendedAttributesDisabled(true);
        config.SetServerWriteBackCacheEnabled(true);
        config.SetServerWriteBackCacheStateFileSize(2_MB);
        config.SetServerWriteBackCacheFlushWritesInParallelEnabled(true);
        config.SetParentlessFilesOnly(true);
        config.SetAllowHandlelessIO(true);
        config.SetDirectoryHandlesStorageEnabled(true);
        config.SetDirectoryHandlesTableSize(1000);
        config.SetDirectoryHandlesPersistentHandleMaxSize(4_GB);
        config.SetZeroCopyWriteEnabled(true);
        config.SetGuestHandleKillPrivV2Enabled(true);
        config.SetGuestPosixAclEnabled(true);
        config.SetZeroCopyReadEnabled(true);
        config.SetBlockChecksumsInProfileLogEnabled(true);
        config.SetReadBlobDisabled(true);
        config.SetWriteBlobDisabled(true);
        config.SetUseCustomReadDataResponseParser(true);
        config.SetExternalReadDataPayload(true);
        config.SetTabletDirectRdmaEnabled(true);
        config.SetAvailabilityTrackingEnabled(true);
        config.SetAvailabilityTrackingInterval(
            TDuration::Seconds(15).MilliSeconds());
        config.SetMaxRequestSize(4_MB);

        features.SetTwoStageReadEnabled(true);
        features.SetTwoStageReadThreshold(64_KB);
        features.SetEntryTimeout(TDuration::Seconds(10).MilliSeconds());
        features.SetNegativeEntryTimeout(TDuration::Seconds(1).MilliSeconds());
        features.SetAttrTimeout(TDuration::Seconds(20).MilliSeconds());
        features.SetXAttrCacheTimeout(TDuration::Seconds(30).MilliSeconds());
        features.SetXAttrCacheLimit(1024);
        features.SetNodeRefCacheLimit(2048);
        features.SetNodeAttrsCacheLimit(4096);
        features.SetThreeStageWriteEnabled(true);
        features.SetThreeStageWriteThreshold(10_MB);
        features.SetPreferredBlockSize(4_KB * 2);
        features.SetAsyncDestroyHandleEnabled(true);
        features.SetAsyncDestroyReadOnlyHandleEnabled(true);
        features.SetAsyncHandleOperationIdlePeriod(
            TDuration::MilliSeconds(100).MilliSeconds());
        features.SetAsyncHandleOperationDrainPeriod(
            TDuration::MilliSeconds(10).MilliSeconds());
        features.SetAsyncHandleOperationBatchSize(32);
        features.SetGuestPageCacheDisabled(true);
        features.SetExtendedAttributesDisabled(true);
        features.SetServerWriteBackCacheEnabled(true);
        features.SetServerWriteBackCacheStateFileSize(2_MB);
        features.SetServerWriteBackCacheFlushWritesInParallelEnabled(true);
        features.SetParentlessFilesOnly(true);
        features.SetAllowHandlelessIO(true);
        features.SetDirectoryHandlesStorageEnabled(true);
        features.SetDirectoryHandlesTableSize(1000);
        features.SetDirectoryHandlesPersistentHandleMaxSize(4_GB);
        features.SetZeroCopyWriteEnabled(true);
        features.SetGuestHandleKillPrivV2Enabled(true);
        features.SetGuestPosixAclEnabled(true);
        features.SetZeroCopyReadEnabled(true);
        features.SetBlockChecksumsInProfileLogEnabled(true);
        features.SetReadBlobDisabled(true);
        features.SetWriteBlobDisabled(true);
        features.SetUseCustomReadDataResponseParser(true);
        features.SetExternalReadDataPayload(true);
        features.SetTabletDirectRdmaEnabled(true);
        features.SetAvailabilityTrackingEnabled(true);
        features.SetAvailabilityTrackingInterval(
            TDuration::Seconds(15).MilliSeconds());
        features.SetMaxRequestSize(4_MB);

        DoTestShouldReturnFeaturesInCreateSessionResponse(config, features);
    }

    Y_UNIT_TEST(
        ShouldReturnServerWriteBackCacheStateFileSizeFromStorageConfigOverride)
    {
        NProto::TStorageConfig config;
        config.SetServerWriteBackCacheStateFileSize(2_MB);
        TTestEnv env({}, config);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);
        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        const auto checkStateFileSize = [&](ui64 expectedStateFileSize)
        {
            auto response = tablet.CreateSessionInternal("client", "session");
            UNIT_ASSERT_VALUES_EQUAL(
                expectedStateFileSize,
                response->Record.GetFileStore()
                    .GetFeatures()
                    .GetServerWriteBackCacheStateFileSize());
        };

        checkStateFileSize(2_MB);

        NProto::TStorageConfig patch;
        patch.SetServerWriteBackCacheStateFileSize(4_GB + 100500);
        tablet.ChangeStorageConfig(patch);
        tablet.RebootTablet();
        checkStateFileSize(4_GB + 100500);

        // Explicit zero uses the client default instead of the server-wide size.
        patch.SetServerWriteBackCacheStateFileSize(0);
        tablet.ChangeStorageConfig(patch);
        tablet.RebootTablet();
        checkStateFileSize(0);
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInDestroySession)
    {
        const ui32 maxTabletStep = 4;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        TString sessionId = "good_session";
        tablet.InitSession("client", sessionId);

        auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, sessionId));
        auto handle = CreateHandle(tablet, id);
        Y_UNUSED(handle);

        tablet.UnlinkNode(RootNodeId, sessionId, false);

        bool destroySessionFailed = false;

        do {
            tablet.SendDestroySessionInternalRequest();
            auto response = tablet.RecvDestroySessionInternalResponse();
            reconnectIfNeeded();

            if (!HasError(response->GetError())) {
                break;
            }

            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                response->GetError().GetCode());
            destroySessionFailed = true;
        } while (true);

        tablet.InitSession("client", sessionId);
        tablet.AssertGetNodeAttrFailed(id);
        tablet.DestroySessionInternal();

        UNIT_ASSERT_VALUES_EQUAL(2, rebootTracker.GetGenerationCount());
        UNIT_ASSERT(destroySessionFailed);
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInDestroySessionInBatches)
    {
        const ui32 maxTabletStep = 16;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                tablet.RecoverSession();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        TString sessionId = "good_session";
        tablet.InitSession("client", sessionId);

        auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, sessionId));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            10,
            GetStorageStats(tablet).GetUsedHandlesCount());

        bool destroySessionFailed = false;

        do {
            tablet.SendDestroySessionInternalRequest();
            auto response = tablet.RecvDestroySessionInternalResponse();
            reconnectIfNeeded();

            if (!HasError(response->GetError())) {
                break;
            }

            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                response->GetError().GetCode());
            destroySessionFailed = true;
        } while (true);

        auto stats = GetStorageStats(tablet);
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedHandlesCount());
        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedSessionsCount());

        UNIT_ASSERT_VALUES_EQUAL(2, rebootTracker.GetGenerationCount());
        UNIT_ASSERT(destroySessionFailed);
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInResetSession)
    {
        const ui32 maxTabletStep = 4;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        TString sessionId = "good_session";
        tablet.InitSession("client", sessionId);

        auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, sessionId));
        auto handle = CreateHandle(tablet, id);
        Y_UNUSED(handle);

        tablet.UnlinkNode(RootNodeId, sessionId, false);

        bool resetSessionFailed = false;

        do {
            tablet.SendResetSessionRequest("client", sessionId, 0, "state");
            auto response = tablet.RecvResetSessionResponse();
            reconnectIfNeeded();

            if (!HasError(response->GetError())) {
                break;
            }

            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                response->GetError().GetCode());
            resetSessionFailed = true;
        } while (true);

        tablet.InitSession("client", sessionId);
        tablet.AssertGetNodeAttrFailed(id);
        tablet.DestroySessionInternal();

        UNIT_ASSERT_VALUES_EQUAL(2, rebootTracker.GetGenerationCount());
        UNIT_ASSERT(resetSessionFailed);
    }

    Y_UNIT_TEST(ShouldHandleCommitIdOverflowInResetSessionInBatches)
    {
        const ui32 maxTabletStep = 16;

        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxTabletStep(maxTabletStep);
        storageConfig.SetMaxDeleteSessionHandlesPerTx(1);

        TTestEnv env({}, std::move(storageConfig));

        ui32 nodeIdx = env.AddDynamicNode();

        TTabletRebootTracker rebootTracker;
        env.GetRuntime().SetEventFilter(rebootTracker.GetEventFilter());

        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto reconnectIfNeeded = [&]()
        {
            if (rebootTracker.IsPipeDestroyed()) {
                tablet.ReconnectPipe();
                tablet.WaitReady();
                rebootTracker.ClearPipeDestroyed();
            }
        };

        TString sessionId = "good_session";
        tablet.InitSession("client", sessionId);

        auto id =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, sessionId));
        for (ui32 i = 0; i < 10; ++i) {
            CreateHandle(tablet, id);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            10,
            GetStorageStats(tablet).GetUsedHandlesCount());

        bool resetSessionFailed = false;

        do {
            tablet.SendResetSessionRequest("client", sessionId, 0, "state");
            auto response = tablet.RecvResetSessionResponse();
            reconnectIfNeeded();

            if (!HasError(response->GetError())) {
                break;
            }

            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                response->GetError().GetCode());
            resetSessionFailed = true;
        } while (true);

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        auto create = tablet.CreateSessionInternal("client", sessionId);
        UNIT_ASSERT_VALUES_EQUAL("state", create->Record.GetSessionState());

        UNIT_ASSERT_VALUES_EQUAL(2, rebootTracker.GetGenerationCount());
        UNIT_ASSERT(resetSessionFailed);
    }

    Y_UNIT_TEST(ShardShouldNotCheckSessionUponCreateNodeAndUnlinkNode)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        const ui64 requestId = 111;
        const ui32 shardNo = 222;
        const TString mainFsId = "main_fs";
        const TString shardId = TStringBuilder() << mainFsId << "_s" << shardNo;
        tablet.ConfigureAsShard(shardNo, mainFsId, shardId);

        {
            tablet.SendCreateNodeRequest(
                TCreateNodeArgs::File(RootNodeId, "file1"),
                requestId);

            auto response = tablet.RecvCreateNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        {
            tablet.SendCreateNodeRequest(
                TCreateNodeArgs::File(RootNodeId, "file1"),
                requestId);

            auto response = tablet.RecvCreateNodeResponse();
            // DupCache shouldn't be used
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_EXIST,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        {
            tablet.InitSession("client", "session");
            auto response = tablet.ListNodes(RootNodeId)->Record;
            UNIT_ASSERT_VALUES_EQUAL(1, response.NamesSize());
            UNIT_ASSERT_VALUES_EQUAL("file1", response.GetNames(0));
            tablet.DestroySessionInternal();
        }

        {
            tablet.SendUnlinkNodeRequest(
                RootNodeId,
                "file1",
                false, // unlinkDirectory
                requestId);

            auto response = tablet.RecvUnlinkNodeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        {
            tablet.SendUnlinkNodeRequest(
                RootNodeId,
                "file1",
                false, // unlinkDirectory
                requestId);

            auto response = tablet.RecvUnlinkNodeResponse();
            // DupCache shouldn't be used
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        {
            tablet.InitSession("client", "session");
            auto response = tablet.ListNodes(RootNodeId)->Record;
            UNIT_ASSERT_VALUES_EQUAL(0, response.NamesSize());
            tablet.DestroySessionInternal();
        }
    }

    Y_UNIT_TEST(ShouldCreateSessionsUponSyncShardSessions)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        // the request is for the shards: their main tablet sends it to them
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs_s1" /* fileSystemId */,
            "main_fs" /* mainFileSystemId */);

        auto makeRequest = [] (
            const TString& clientId,
            const TString& sessionId)
        {
            NProto::TCreateSessionInternalRequest request;
            request.MutableHeaders()->SetClientId(clientId);
            request.MutableHeaders()->SetSessionId(sessionId);
            return request;
        };

        auto describeSessions = [&] () {
            THashMap<TString, NProtoPrivate::TTabletSessionInfo> sessions;
            auto response = tablet.DescribeSessions();
            for (auto& session: *response->Record.MutableSessions()) {
                const TString sessionId = session.GetSessionId();
                sessions[sessionId] = std::move(session);
            }
            return sessions;
        };

        tablet.SyncShardSessions(
            TVector<NProto::TCreateSessionInternalRequest>{
                makeRequest("client1", "session1"),
                makeRequest("client2", "session2")});

        {
            auto sessions = describeSessions();
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            UNIT_ASSERT_VALUES_EQUAL(
                "client1",
                sessions["session1"].GetClientId());
            UNIT_ASSERT(!sessions["session1"].GetIsOrphan());
            UNIT_ASSERT_VALUES_EQUAL(
                "client2",
                sessions["session2"].GetClientId());
            UNIT_ASSERT(!sessions["session2"].GetIsOrphan());
        }

        // the sessions should be usable
        tablet.SetHeaders("client1", "session1", 0);
        const ui64 nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(tablet, nodeId);

        // the sessions become orphan after the restart of the tablet
        tablet.RebootTablet();

        for (const auto& [sessionId, session]: describeSessions()) {
            UNIT_ASSERT_C(session.GetIsOrphan(), sessionId);
        }

        // session1 should be recovered and session3 should be created even
        // though session2 can't be recovered: it belongs to another client.
        // The sender should get the error.
        {
            auto response = tablet.AssertSyncShardSessionsFailed(
                TVector<NProto::TCreateSessionInternalRequest>{
                    makeRequest("client1", "session1"),
                    makeRequest("client3", "session2"),
                    makeRequest("client3", "session3")});
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_INVALID_STATE,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto sessions = describeSessions();
            UNIT_ASSERT_VALUES_EQUAL(3, sessions.size());
            UNIT_ASSERT(!sessions["session1"].GetIsOrphan());
            UNIT_ASSERT_VALUES_EQUAL(
                "client2",
                sessions["session2"].GetClientId());
            UNIT_ASSERT(sessions["session2"].GetIsOrphan());
            UNIT_ASSERT_VALUES_EQUAL(
                "client3",
                sessions["session3"].GetClientId());
            UNIT_ASSERT(!sessions["session3"].GetIsOrphan());
        }

        // the recovered session should keep its handles
        tablet.SetHeaders("client1", "session1", 0);
        tablet.AcquireLock(handle, 1, 0, 1_KB);
    }

    Y_UNIT_TEST(ShouldDestroySessionsUponSyncShardSessions)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs_s1" /* fileSystemId */,
            "main_fs" /* mainFileSystemId */);

        tablet.InitSession("client", "session1");
        const ui64 nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        CreateHandle(tablet, nodeId);

        // the client has got a new session, session1 is stale now
        tablet.InitSession("client", "session2");

        // session3 is the one which the tablet doesn't have
        tablet.SyncShardSessions(
            TVector<NProto::TCreateSessionInternalRequest>{},
            TVector<TString>{"session1", "session3"});

        // the response comes when session1 is destroyed along with its handle
        const auto response = tablet.DescribeSessions();
        UNIT_ASSERT_VALUES_EQUAL(1, response->Record.SessionsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "session2",
            response->Record.GetSessions(0).GetSessionId());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        // session2 should be usable
        CreateHandle(tablet, nodeId);

        // TODO(#8091): uncomment. A client which restarts should get session2
        // back, but the tablet doesn't find it by the client id and creates a
        // new session: when session2 was created, SessionByClient kept
        // session1 for the client, and this entry was erased along with
        // session1.
        // auto restored = tablet.CreateSessionInternal(
        //     "client",
        //     "session4",
        //     "" /* checkpointId */,
        //     0 /* mountSeqNo */,
        //     false /* readOnly */,
        //     true /* restoreClientSession */);
        // UNIT_ASSERT_VALUES_EQUAL(
        //     "session2",
        //     restored->Record.GetSessionId());
    }

    Y_UNIT_TEST(ShouldDestroySessionWithReadOnlySubSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs_s1" /* fileSystemId */,
            "main_fs" /* mainFileSystemId */);

        // a migration: seqno 1 is read-write, seqno 2 is read-only
        tablet.InitSession("client", "session", "", 1, false);
        tablet.InitSession("client", "session", "", 2, true);

        // TODO(#8091): uncomment. After a restart the tablet doesn't have the
        // subsessions, and DestroySessionInternal with the seqno of the
        // read-only one does nothing and responds with S_OK: the session is
        // never destroyed, however many times it is synced.
        // tablet.RebootTablet();

        auto syncAndCountSessions = [&] () {
            tablet.SyncShardSessions(
                TVector<NProto::TCreateSessionInternalRequest>{},
                TVector<TString>{"session"});
            return tablet.DescribeSessions()->Record.SessionsSize();
        };

        // TODO(#8091): one sync should be enough. DestroySessionInternal with
        // the seqno of a read-only subsession deletes only this subsession if
        // the session has a read-write one, and responds with S_OK.
        UNIT_ASSERT_VALUES_EQUAL(1, syncAndCountSessions());
        UNIT_ASSERT_VALUES_EQUAL(0, syncAndCountSessions());
    }

    Y_UNIT_TEST(ShouldFailSyncShardSessionsIfSessionIsNotDestroyed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs_s1" /* fileSystemId */,
            "main_fs" /* mainFileSystemId */);

        tablet.InitSession("client", "session");

        // the tablet destroys the session via DestroySessionInternal
        FailDestroySessionInternal(env, nodeIdx);

        auto response = tablet.AssertSyncShardSessionsFailed(
            TVector<NProto::TCreateSessionInternalRequest>{},
            TVector<TString>{"session"});
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldFailCleanupSessionsIfSessionIsNotDestroyed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        tablet.InitSession("client", "session");

        // the session becomes orphan upon the restart of the tablet
        tablet.RebootTablet();

        // the tablet destroys the session via DestroySessionInternal
        FailDestroySessionInternal(env, nodeIdx);

        // the session times out: IdleSessionTimeout is 1 hour
        tablet.AdvanceTime(TDuration::Hours(2));

        auto response = tablet.AssertCleanupSessionsFailed();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldRejectSyncShardSessionsInMainTablet)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        NProto::TCreateSessionInternalRequest session;
        session.MutableHeaders()->SetClientId("client");
        session.MutableHeaders()->SetSessionId("session");

        auto response = tablet.AssertSyncShardSessionsFailed(
            TVector<NProto::TCreateSessionInternalRequest>{session});
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            tablet.DescribeSessions()->Record.SessionsSize());
    }
}

}   // namespace NCloud::NFileStore::NStorage
