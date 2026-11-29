#include "tablet.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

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
        tablet.DestroySession();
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
        tablet.DestroySession();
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

        tablet.DestroySession();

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
            auto response = tablet.CreateSession(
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
            auto response = tablet.CreateSession(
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
            auto response = tablet.CreateSession(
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
        auto create = tablet.CreateSession("client", "session");
        UNIT_ASSERT_VALUES_EQUAL(create->Record.GetSessionState(), "state");

        tablet.ResetSession("client", "session", 0, "");

        // check that state is properly updated
        create = tablet.CreateSession("client", "session");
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
        auto create = tablet.CreateSession("client", "session");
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
        auto create = tablet.CreateSession("client", "session");
        UNIT_ASSERT_VALUES_EQUAL("", create->Record.GetSessionState());
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            GetStorageStats(tablet).GetUsedHandlesCount());

        tablet.ResetSession("client", "session", 0, "state");

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        create = tablet.CreateSession("client", "session");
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
        tablet.SendCreateSessionRequest("client", "session", "", 1, false);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        env.GetRuntime().SetEventFilter(
            NKikimr::TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& ev: heldCommits) {
            env.GetRuntime().Send(ev.Release(), nodeIdx);
        }

        {
            auto response = tablet.RecvCreateSessionResponse();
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
        auto create = tablet.CreateSession("client", "session", "", 1, false);
        UNIT_ASSERT_VALUES_EQUAL("", create->Record.GetSessionState());
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            GetStorageStats(tablet).GetUsedHandlesCount());

        tablet.ResetSession("client", "session", 1, "state");

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(tablet).GetUsedHandlesCount());

        create = tablet.CreateSession("client", "session", "", 1, false);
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

        tablet.SendDestroySessionRequest();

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
            auto response = tablet.RecvDestroySessionResponse();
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

        auto create = tablet.CreateSession("client", "session");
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

        tablet.DestroySession();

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

        tablet.SendDestroySessionRequest();

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return commitCount > 3; }});

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        tablet.RebootTablet();

        // interrupted destroy is rejected upon tablet shutdown
        auto response = tablet.RecvDestroySessionResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            response->GetError().GetCode());

        tablet.InitSession("client", "session");

        // 3 committed batches => 3 of 10 handles destroyed before the reboot
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            GetStorageStats(tablet).GetUsedHandlesCount());

        tablet.DestroySession();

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

        tablet.SendDestroySessionRequest();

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
        tablet.SendCreateSessionRequest("client", "session", "", 1, false);
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));

        env.GetRuntime().SetEventFilter(
            NKikimr::TTestActorRuntimeBase::DefaultFilterFunc);
        for (auto& ev: heldCommits) {
            env.GetRuntime().Send(ev.Release(), nodeIdx);
        }

        {
            auto response = tablet.RecvCreateSessionResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                response->GetError().GetCode());
        }

        auto response = tablet.RecvDestroySessionResponse();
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
        tablet.DestroySession();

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

        tablet.SendDestroySessionRequest();

        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&] { return commitCount >= 3; }});

        env.GetRuntime().SetObserverFunc(
            NKikimr::TTestActorRuntime::DefaultObserverFunc);

        // the second destroy interleaves with the first one, the loser
        // observes the session destroyed by the winner mid-chain
        tablet.SendDestroySessionRequest();

        TVector<ui32> codes;
        codes.push_back(
            tablet.RecvDestroySessionResponse()->GetError().GetCode());
        codes.push_back(
            tablet.RecvDestroySessionResponse()->GetError().GetCode());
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

        tablet.DestroySession();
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

        tablet.DestroySession();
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
        tablet.DestroySession(1);
        tablet.RebootTablet();

        tablet.InitSession("client", "session2");
        handle1 = CreateHandle(tablet, id1);
        auto response = tablet.AssertAcquireLockFailed(handle1, 2, 0, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(response->GetError().GetCode(), E_FS_WOULDBLOCK);

        tablet.InitSession("client", "session", {}, 2);
        tablet.DestroySession(2);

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
            auto response = tablet.CreateSession(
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
            auto response = tablet.CreateSession(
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
            auto response = tablet.CreateSession(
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
                tablet.CreateCreateSessionRequest(clientId, sessionId);
            request->Record.MutableHeaders()->SetOriginFqdn(originFqdn);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvCreateSessionResponse();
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
        tablet.DestroySession();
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
        tclient1.DestroySession();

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

        tclient2.DestroySession();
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

        auto response = tablet.CreateSession("client", "session");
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
            auto response = tablet.CreateSession("client", "session");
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
            tablet.SendDestroySessionRequest();
            auto response = tablet.RecvDestroySessionResponse();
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
        tablet.DestroySession();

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
            tablet.SendDestroySessionRequest();
            auto response = tablet.RecvDestroySessionResponse();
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
        tablet.DestroySession();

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

        auto create = tablet.CreateSession("client", sessionId);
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
            tablet.DestroySession();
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
            tablet.DestroySession();
        }
    }

    Y_UNIT_TEST(ShouldCreateSessionsInBatch)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        auto makeRequest = [] (
            const TString& clientId,
            const TString& sessionId)
        {
            NProtoPrivate::TCreateSessionRequest request;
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

        tablet.CreateSessions(TVector<NProtoPrivate::TCreateSessionRequest>{
            makeRequest("client1", "session1"),
            makeRequest("client2", "session2")});

        {
            const auto sessions = describeSessions();
            UNIT_ASSERT_VALUES_EQUAL(2, sessions.size());
            UNIT_ASSERT_VALUES_EQUAL(
                "client1",
                sessions.at("session1").GetClientId());
            UNIT_ASSERT(!sessions.at("session1").GetIsOrphan());
            UNIT_ASSERT_VALUES_EQUAL(
                "client2",
                sessions.at("session2").GetClientId());
            UNIT_ASSERT(!sessions.at("session2").GetIsOrphan());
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
            auto response = tablet.AssertCreateSessionsFailed(
                TVector<NProtoPrivate::TCreateSessionRequest>{
                    makeRequest("client1", "session1"),
                    makeRequest("client3", "session2"),
                    makeRequest("client3", "session3")});
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_INVALID_STATE,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            const auto sessions = describeSessions();
            UNIT_ASSERT_VALUES_EQUAL(3, sessions.size());
            UNIT_ASSERT(!sessions.at("session1").GetIsOrphan());
            UNIT_ASSERT_VALUES_EQUAL(
                "client2",
                sessions.at("session2").GetClientId());
            UNIT_ASSERT(sessions.at("session2").GetIsOrphan());
            UNIT_ASSERT_VALUES_EQUAL(
                "client3",
                sessions.at("session3").GetClientId());
            UNIT_ASSERT(!sessions.at("session3").GetIsOrphan());
        }

        // the recovered session should keep its handles
        tablet.SetHeaders("client1", "session1", 0);
        tablet.AcquireLock(handle, 1, 0, 1_KB);
    }

    Y_UNIT_TEST(ShardShouldNotFailResetSessionIfThereIsNoSession)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        // the main tablet doesn't reset the sessions which it doesn't have
        {
            auto response = tablet.AssertResetSessionFailed(
                "client",
                "session",
                0,
                "state");
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_INVALID_SESSION,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        const ui32 shardNo = 222;
        const TString mainFsId = "main_fs";
        const TString shardId = TStringBuilder() << mainFsId << "_s" << shardNo;
        tablet.ConfigureAsShard(shardNo, mainFsId, shardId);

        // the main tablet sends ResetSession to all the shards, including the
        // ones which don't have the session
        tablet.ResetSession("client", "session", 0, "state");

        // the sessions which the shard has are reset as usual
        tablet.InitSession("client", "session");

        const ui64 nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(tablet, nodeId);

        tablet.ResetSession("client", "session", 0, "state");

        {
            auto response = tablet.AssertAcquireLockFailed(handle, 1, 0, 1_KB);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_BADHANDLE,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        // and the other clients still can't reset them
        {
            auto response = tablet.AssertResetSessionFailed(
                "another_client",
                "session",
                0,
                "state");
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_INVALID_SESSION,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }
    }

    Y_UNIT_TEST(ShardShouldResetSessionWhichMainTabletHasReset)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        const ui32 shardNo = 222;
        const TString mainFsId = "main_fs";
        const TString shardId = TStringBuilder() << mainFsId << "_s" << shardNo;
        tablet.ConfigureAsShard(shardNo, mainFsId, shardId);

        const auto resetSessionByMainTablet = [&] (ui64 seqNo) {
            auto request = tablet.CreateResetSessionRequest(
                "client",
                "session",
                seqNo,
                "state");
            auto* headers = request->Record.MutableHeaders();
            headers->MutableInternal()->SetSessionResetByMainTablet(true);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvResetSessionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        };

        // the shard knows only the second mount of the client
        tablet.InitSession("client", "session", {}, 2);

        const ui64 nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(tablet, nodeId);

        // so it ignores ResetSession of the third one
        tablet.ResetSession("client", "session", 3, "state");
        tablet.AcquireLock(handle, 1, 0, 1_KB);

        // An outdated request: the main tablet reset the session when the
        // first mount was the latest one. The shard knows a newer mount.
        resetSessionByMainTablet(1);
        tablet.AcquireLock(handle, 1, 1_KB, 1_KB);

        // the main tablet has reset the session for the mount which the
        // shard doesn't know yet
        resetSessionByMainTablet(3);

        {
            auto response =
                tablet.AssertAcquireLockFailed(handle, 1, 2_KB, 1_KB);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_BADHANDLE,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }
    }

    Y_UNIT_TEST(ShardShouldDestroyWhatMainTabletHasDestroyed)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);

        const ui32 shardNo = 222;
        const TString mainFsId = "main_fs";
        const TString shardId = TStringBuilder() << mainFsId << "_s" << shardNo;
        tablet.ConfigureAsShard(shardNo, mainFsId, shardId);

        const auto destroySession = [&] (
            ui64 seqNo,
            NProtoPrivate::EDestroySessionScope scope)
        {
            auto request = tablet.CreateDestroySessionRequest(seqNo);
            request->Record.SetScope(scope);
            tablet.SendRequest(std::move(request));

            auto response = tablet.RecvDestroySessionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        };

        const auto sessionCount = [&] {
            return tablet.DescribeSessions()->Record.SessionsSize();
        };

        // the shard knows only the second mount of the client
        tablet.InitSession("client", "session", {}, 2);

        // it doesn't destroy the session upon DestroySession of a mount which
        // it doesn't know
        destroySession(3, NProtoPrivate::DESTROY_SESSION_SCOPE_DEFAULT);
        UNIT_ASSERT_VALUES_EQUAL(1, sessionCount());

        // An outdated request: the main tablet destroyed the session when
        // the first mount was the latest one. The shard knows a newer mount.
        destroySession(1, NProtoPrivate::DESTROY_SESSION_SCOPE_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(1, sessionCount());

        // The main tablet has the third mount as well, so it has destroyed
        // only the second one. The shard would destroy the whole session if
        // it decided itself.
        destroySession(2, NProtoPrivate::DESTROY_SESSION_SCOPE_SUBSESSION);
        UNIT_ASSERT_VALUES_EQUAL(1, sessionCount());

        // the main tablet has destroyed the session with the mount which the
        // shard doesn't know
        destroySession(3, NProtoPrivate::DESTROY_SESSION_SCOPE_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(0, sessionCount());
    }
}

}   // namespace NCloud::NFileStore::NStorage
