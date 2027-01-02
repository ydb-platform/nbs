#include "tablet.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/disk_registry_proxy/api/service.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_fast_shard.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

void DispatchUntil(TTestActorRuntime& runtime, std::function<bool()> done)
{
    TDispatchOptions options;
    options.CustomFinalCondition = done;
    runtime.DispatchEvents(options, TDuration::Seconds(30));
    UNIT_ASSERT(done());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Adapter)
{
    TABLET_TEST_4K_ONLY(ShouldServeOnlyAfterFastShardIsInitialized)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        UNIT_ASSERT_VALUES_EQUAL(0U, shards->Created.size());

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();

        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        tablet.SendRequest(tablet.CreateWaitReadyRequest());
        tablet.SendReadDataRequest(1 /* handle */, 0 /* offset */, 4_KB);

        // not ready until the shard is up: nothing is answered
        runtime.AdvanceCurrentTime(TDuration::Seconds(5));
        TAutoPtr<IEventHandle> handle;
        UNIT_ASSERT(
            !runtime.GrabEdgeEvent<TEvIndexTablet::TEvWaitReadyResponse>(
                handle,
                TDuration::MilliSeconds(100)));
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvService::TEvReadDataResponse>(
            handle,
            TDuration::MilliSeconds(100)));

        shards->Created[0]->InitResult.SetValue({});
        tablet.RecvResponse<TEvIndexTablet::TEvWaitReadyResponse>();

        auto response = tablet.RecvReadDataResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(4_KB, response->Record.GetBuffer().size());

        UNIT_ASSERT(tablet.InitSession("client", "session")
            ->Record.GetAdapterModeEnabled());
    }

    TABLET_TEST_4K_ONLY(ShouldBecomeBrokenIfFastShardIsNotCreated)
    {
        auto shards = std::make_shared<TTestFastShards>();
        shards->CreateError = MakeError(E_ARGUMENT, "no devices");
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto initFailedCounter = counters->GetCounter(
            "AppCriticalEvents/FastShardInitFailed",
            true);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();

        // The tablet should stay up in the broken state and reject requests.
        tablet.SendRequest(tablet.CreateWaitReadyRequest());
        auto waitReady =
            tablet.RecvResponse<TEvIndexTablet::TEvWaitReadyResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            waitReady->GetStatus(),
            waitReady->GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(
            waitReady->GetErrorReason(),
            "broken tablet");
        UNIT_ASSERT_VALUES_EQUAL(1, initFailedCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, shards->Created.size());
    }

    TABLET_TEST_4K_ONLY(ShouldBecomeBrokenIfFastShardInitFails)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto initFailedCounter = counters->GetCounter(
            "AppCriticalEvents/FastShardInitFailed",
            true);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();

        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        tablet.SendRequest(tablet.CreateWaitReadyRequest());

        shards->Created[0]->InitResult.SetValue(
            MakeError(E_FAIL, "devices are gone"));

        //
        // The pending WaitReady is answered, the tablet stays up in the
        // broken state and rejects requests.
        //

        auto waitReady =
            tablet.RecvResponse<TEvIndexTablet::TEvWaitReadyResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            waitReady->GetStatus(),
            waitReady->GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(
            waitReady->GetErrorReason(),
            "broken tablet");
        UNIT_ASSERT_VALUES_EQUAL(1, initFailedCounter->Val());

        tablet.SendReadDataRequest(1 /* handle */, 0 /* offset */, 4_KB);
        auto response = tablet.RecvReadDataResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            "broken tablet");

        //
        // No restart: the tablet does not ask for a new shard.
        //

        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        runtime.DispatchEvents({}, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1U, shards->Created.size());
        UNIT_ASSERT(!shards->Created[0]->TornDown);
    }

    TABLET_TEST_4K_ONLY(ShouldRepairShardConfigInBrokenState)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto makeConfig = [] (const TString& host) {
            auto config = PersistentConfig();
            auto* device = config.MutablePersistentConfig()
                ->AddStorageGroups()
                ->AddDevices();
            device->SetHost(host);
            device->SetPort(1);
            device->SetDeviceId("device");
            return config;
        };

        auto configure = [&] (TIndexTabletClient& tablet, const TString& host)
        {
            tablet.ConfigureAsShard(
                1 /* shardNo */,
                "main_fs",
                "main_fs_s1",
                true /* directoryCreationInShardsEnabled */,
                TVector<TString>() /* shardIds */,
                makeConfig(host),
                true /* isFastShard */);
        };

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        configure(tablet, "dead-host");
        tablet.ReconnectPipe();

        //
        // The shard cannot reach its device: the tablet becomes broken.
        //

        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        shards->Created[0]->InitResult.SetValue(
            MakeError(E_FAIL, "dead-host is unreachable"));

        tablet.SendRequest(tablet.CreateWaitReadyRequest());
        auto waitReady =
            tablet.RecvResponse<TEvIndexTablet::TEvWaitReadyResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            waitReady->GetStatus(),
            waitReady->GetErrorReason());

        //
        // The broken tablet accepts the repaired config and restarts with
        // it.
        //

        configure(tablet, "live-host");

        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        UNIT_ASSERT(shards->Created[0]->TornDown);
        UNIT_ASSERT_VALUES_EQUAL(
            "live-host",
            shards->Created[1]->Config.GetPersistentConfig()
                .GetStorageGroups(0)
                .GetDevices(0)
                .GetHost());

        shards->Created[1]->InitResult.SetValue({});

        tablet.ReconnectPipe();
        tablet.SendRequest(tablet.CreateWaitReadyRequest());
        waitReady =
            tablet.RecvResponse<TEvIndexTablet::TEvWaitReadyResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            waitReady->GetStatus(),
            waitReady->GetErrorReason());
    }

    TABLET_TEST_4K_ONLY(ShouldUseAdapter)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetTwoStageReadEnabled(true);
        storageConfig.SetThreeStageWriteEnabled(true);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);

        tablet.ReconnectPipe();
        tablet.WaitReady();
        {
            auto response = tablet.InitSession("client", "session");
            UNIT_ASSERT(response->Record.GetAdapterModeEnabled());
        }

        const TString shardId1 = "shard1";
        const TString uuid1 = CreateGuidAsString();

        {
            auto response = tablet.SendAndRecvCreateNode(
                TCreateNodeArgs::Directory(RootNodeId, uuid1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_NOT_IMPLEMENTED,
                response->GetStatus(),
                response->GetErrorReason());
        }

        const TString uuid2 = CreateGuidAsString();
        ui64 nodeId2 = 0;
        ui64 handle2 = 0;

        {
            auto response = tablet.SendAndRecvCreateNode(
                TCreateNodeArgs::File(RootNodeId, uuid2));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            nodeId2 = response->Record.GetNode().GetId();

            auto hResponse = tablet.SendAndRecvCreateHandle(
                nodeId2,
                TCreateHandleArgs::RDWR);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                hResponse->GetStatus(),
                hResponse->GetErrorReason());
            handle2 = hResponse->Record.GetHandle();
        }

        const TString uuid3 = CreateGuidAsString();
        ui64 nodeId3 = 0;
        ui64 handle3 = 0;

        {
            auto hResponse = tablet.SendAndRecvCreateHandle(
                RootNodeId,
                uuid3,
                TCreateHandleArgs::RDWR);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                hResponse->GetStatus(),
                hResponse->GetErrorReason());
        }

        {
            auto hResponse = tablet.SendAndRecvCreateHandle(
                RootNodeId,
                uuid3,
                TCreateHandleArgs::CREATE);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                hResponse->GetStatus(),
                hResponse->GetErrorReason());
            nodeId3 = hResponse->Record.GetNodeAttr().GetId();
            handle3 = hResponse->Record.GetHandle();
        }

        {
            auto response = tablet.SendAndRecvUnlinkNode(
                RootNodeId,
                uuid1,
                false /* unlinkDirectory */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.SendAndRecvGetNodeAttr(RootNodeId, uuid2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            const auto& node = response->Record.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(nodeId2, node.GetId());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(NProto::E_REGULAR_NODE),
                node.GetType());
        }

        {
            auto response = tablet.SendAndRecvUnlinkNode(
                RootNodeId,
                uuid2,
                false /* unlinkDirectory */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.SendAndRecvGetNodeAttr(RootNodeId, uuid2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.SendAndRecvGetNodeAttr(nodeId2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            const auto& node = response->Record.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(nodeId2, node.GetId());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(NProto::E_REGULAR_NODE),
                node.GetType());
        }

        {
            auto response = tablet.SendAndRecvDestroyHandle(handle2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = tablet.SendAndRecvGetNodeAttr(nodeId2);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                response->GetErrorReason());
        }

        TString expected;
        expected.resize(6_KB, 0);

        {
            auto response = tablet.SendAndRecvWriteData(
                handle3,
                0 /* offset */,
                1_KB /* len */,
                'a' /* fill */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            memset(expected.begin(), 'a', 1_KB);
        }

        {
            auto response = tablet.SendAndRecvWriteData(
                handle3,
                3_KB /* offset */,
                2_KB /* len */,
                'b' /* fill */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            memset(expected.begin() + 3_KB, 'b', 2_KB);
        }

        {
            auto response = tablet.SendAndRecvReadData(
                handle3,
                0 /* offset */,
                6_KB /* len */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(expected, response->Record.GetBuffer());
        }

        {
            auto response = tablet.SendAndRecvAllocateData(
                handle3,
                4_KB /* offset */,
                3_KB /* len */,
                0 /* flags */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            expected.resize(7_KB, 0);
        }

        {
            auto response = tablet.SendAndRecvReadData(
                handle3,
                0 /* offset */,
                7_KB /* len */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(expected, response->Record.GetBuffer());
        }

        {
            auto response = tablet.SendAndRecvGetNodeAttr(nodeId3);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            const auto& node = response->Record.GetNode();
            UNIT_ASSERT_VALUES_EQUAL(nodeId3, node.GetId());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(NProto::E_REGULAR_NODE),
                node.GetType());
            UNIT_ASSERT_VALUES_EQUAL(7_KB, node.GetSize());
        }

        auto registry = env.GetRegistry();
        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "RequestBytes"},
                {"request", "ReadData"},
                {"filesystem", "test"}}, 13_KB},
            {{
                {"sensor", "Count"},
                {"request", "ReadData"},
                {"filesystem", "test"}}, 2},
            {{
                {"sensor", "RequestBytes"},
                {"request", "WriteData"},
                {"filesystem", "test"}}, 3_KB},
            {{
                {"sensor", "Count"},
                {"request", "WriteData"},
                {"filesystem", "test"}}, 2},
            {{
                {"sensor", "Count"},
                {"request", "GetNodeAttr"},
                {"filesystem", "test"}}, 5},
            {{
                {"sensor", "Count"},
                {"request", "CreateHandle"},
                {"filesystem", "test"}}, 3},
            {{
                {"sensor", "Count"},
                {"request", "DestroyHandle"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "CreateNode"},
                {"filesystem", "test"}}, 2},
            {{
                {"sensor", "Count"},
                {"request", "UnlinkNode"},
                {"filesystem", "test"}}, 2},
            {{
                {"sensor", "Count"},
                {"request", "GetNodeXAttr"},
                {"filesystem", "test"}}, 0},
        });

        tablet.DestroySessionInternal();
    }

    TABLET_TEST_4K_ONLY(ShouldReturnFastShardEndpointOnlyForFastShards)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetTwoStageReadEnabled(true);
        storageConfig.SetThreeStageWriteEnabled(true);
        const ui32 fastShardPort = 11111;
        storageConfig.SetFastShardServerPort(fastShardPort);
        TTestEnv env(testEnvConfig, storageConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        {
            auto response = tablet.InitSession("client", "session");
            UNIT_ASSERT(!response->Record.GetAdapterModeEnabled());
        }

        const TString shardId1 = "shard1";
        const TString uuid1 = CreateGuidAsString();
        ui64 nodeId1 = 0;
        ui64 handle1 = 0;

        {
            auto response = tablet.SendAndRecvCreateNode(
                TCreateNodeArgs::File(RootNodeId, uuid1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            nodeId1 = response->Record.GetNode().GetId();

            auto hResponse = tablet.SendAndRecvCreateHandle(
                nodeId1,
                TCreateHandleArgs::RDWR);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                hResponse->GetStatus(),
                hResponse->GetErrorReason());
            handle1 = hResponse->Record.GetHandle();
        }

        {
            auto response = tablet.SendAndRecvReadData(
                handle1,
                0 /* offset */,
                4_KB /* len */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            const auto& bi = response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT_VALUES_EQUAL(0, bi.GetFastShardPort());
            UNIT_ASSERT_VALUES_EQUAL("", bi.GetFastShardHost());
        }

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);

        tablet.ReconnectPipe();
        tablet.WaitReady();
        {
            auto response = tablet.InitSession("client", "session");
            UNIT_ASSERT(response->Record.GetAdapterModeEnabled());
        }

        tablet.DestroySessionInternal();

        {
            auto response = tablet.SendAndRecvCreateNode(
                TCreateNodeArgs::File(RootNodeId, uuid1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            nodeId1 = response->Record.GetNode().GetId();

            auto hResponse = tablet.SendAndRecvCreateHandle(
                nodeId1,
                TCreateHandleArgs::RDWR);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                hResponse->GetStatus(),
                hResponse->GetErrorReason());
            handle1 = hResponse->Record.GetHandle();
        }

        {
            auto response = tablet.SendAndRecvReadData(
                handle1,
                0 /* offset */,
                4_KB /* len */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            const auto& bi = response->Record.GetHeaders().GetBackendInfo();
            UNIT_ASSERT_VALUES_EQUAL(fastShardPort, bi.GetFastShardPort());
            UNIT_ASSERT_VALUES_UNEQUAL("", bi.GetFastShardHost());
        }
    }

    TABLET_TEST_4K_ONLY(ShouldWipeShardDataUponFastShardFormatCommand)
    {
        TTestEnv env(testEnvConfig);

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(
            env.GetRuntime(),
            nodeIdx,
            tabletId,
            tabletConfig);

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);

        tablet.ReconnectPipe();
        tablet.WaitReady();
        {
            auto response = tablet.InitSession("client", "session");
            UNIT_ASSERT(response->Record.GetAdapterModeEnabled());
        }

        auto fastShardCommand = [&] (auto fillCommand) {
            NProtoPrivate::TFastShardCommandRequest record;
            fillCommand(record);
            auto request = std::make_unique<
                TEvIndexTablet::TEvFastShardCommandRequest>();
            request->Record = record;
            tablet.SendRequest(std::move(request));
            auto response = tablet.RecvResponse<
                TEvIndexTablet::TEvFastShardCommandResponse>();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                FormatError(response->GetError()));
            return response;
        };

        //
        // Populate the shard through the adapter data path.
        //

        const TString uuid1 = CreateGuidAsString();
        ui64 nodeId1 = 0;
        ui64 handle1 = 0;

        {
            auto response = tablet.SendAndRecvCreateNode(
                TCreateNodeArgs::File(RootNodeId, uuid1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            nodeId1 = response->Record.GetNode().GetId();

            auto hResponse = tablet.SendAndRecvCreateHandle(
                nodeId1,
                TCreateHandleArgs::RDWR);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                hResponse->GetStatus(),
                hResponse->GetErrorReason());
            handle1 = hResponse->Record.GetHandle();
        }

        {
            auto response = tablet.SendAndRecvWriteData(
                handle1,
                0 /* offset */,
                4_KB /* len */,
                'a' /* fill */);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        {
            auto response = fastShardCommand([] (auto& record) {
                record.MutableCollectStats();
            });
            UNIT_ASSERT(response->Record.HasStats());
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_UNEQUAL(0, stats.GetUsedNodeCount());
            UNIT_ASSERT_VALUES_UNEQUAL(0, stats.GetUsedHandleCount());
            UNIT_ASSERT_VALUES_UNEQUAL(0, stats.GetUsedPageCount());
        }

        //
        // Format must reach the shard and wipe everything.
        //

        fastShardCommand([] (auto& record) {
            record.MutableFormat();
        });

        {
            auto response = fastShardCommand([] (auto& record) {
                record.MutableCollectStats();
            });
            UNIT_ASSERT(response->Record.HasStats());
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedNodeCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedHandleCount());
            UNIT_ASSERT_VALUES_EQUAL(0, stats.GetUsedPageCount());
        }

        {
            auto response = tablet.SendAndRecvGetNodeAttr(RootNodeId, uuid1);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_FS_NOENT,
                response->GetStatus(),
                response->GetErrorReason());
        }

        //
        // The shard stays usable after the format.
        //

        {
            auto response = tablet.SendAndRecvCreateNode(
                TCreateNodeArgs::File(RootNodeId, uuid1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    TABLET_TEST(ShouldDeriveFastShardPageSizeFromBlockSize)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(),
            true /* isFastShard */);

        // The tablet restarts to become a fast shard and hands the stored
        // config to the shard it creates.
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        UNIT_ASSERT_VALUES_EQUAL(
            tabletConfig.BlockSize,
            shards->Created[0]->Config.GetPersistentConfig().GetPageSize());

        // The client id should be unique for every created shard.
        UNIT_ASSERT_VALUES_EQUAL(
            TStringBuilder() << tabletConfig.FileSystemId << "-" << tabletId,
            shards->Created[0]->ClientId);
    }

    TABLET_TEST_4K_ONLY(ShouldKeepExplicitFastShardPageSize)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);

        // Not a multiple of 4K: the devices could not serve such pages.
        tablet.SendConfigureAsShardRequest(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(6_KB),
            true /* isFastShard */);
        auto response = tablet.RecvConfigureAsShardResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(8_KB),
            true /* isFastShard */);
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        UNIT_ASSERT_VALUES_EQUAL(
            8_KB,
            shards->Created[0]->Config.GetPersistentConfig().GetPageSize());
        shards->Created[0]->InitResult.SetValue({});
        tablet.ReconnectPipe();

        tablet.SendConfigureAsShardRequest(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(4_KB),
            true /* isFastShard */);
        response = tablet.RecvConfigureAsShardResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_C(
            response->GetErrorReason().Contains("page size mismatch"),
            response->GetErrorReason());

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(),
            true /* isFastShard */);
        tablet.RebootTablet();
        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(
            8_KB,
            shards->Created[1]->Config.GetPersistentConfig().GetPageSize());
    }

    TABLET_TEST_4K_ONLY(ShouldKeepFastShardConfigOnRerunAndResize)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(8_KB),
            true /* isFastShard */);
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        shards->Created[0]->InitResult.SetValue({});
        tablet.ReconnectPipe();

        // A re-run of the configuration script: no page size in it.
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(),
            true /* isFastShard */);

        // What alterfs sends after adding main_fs_s2.
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>{"main_fs_s1", "main_fs_s2"});

        auto resized = tabletConfig;
        resized.BlockCount *= 2;
        tablet.UpdateConfig(resized);

        tablet.RebootTablet();
        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(
            8_KB,
            shards->Created[1]->Config.GetPersistentConfig().GetPageSize());
    }

    // A stored persistent config points at devices holding the shard's data:
    // no explicit request may replace it or demote the shard.
    TABLET_TEST_4K_ONLY(ShouldNotDemoteFastShard)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(8_KB),
            true /* isFastShard */);
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        shards->Created[0]->InitResult.SetValue({});
        tablet.ReconnectPipe();

        using TCase =
            std::pair<NCloud::NProto::NFastShard::TFastShardConfig, bool>;
        const TVector<TCase> cases = {
            {MemConfig(), true},          // persistent -> mem
            {MemConfig(), false},         // fast -> regular, mem
            {PersistentConfig(), false},  // fast -> regular, same config
        };
        for (const auto& [config, isFastShard]: cases) {
            tablet.SendConfigureAsShardRequest(
                1 /* shardNo */,
                "main_fs",
                "main_fs_s1",
                true /* directoryCreationInShardsEnabled */,
                TVector<TString>() /* shardIds */,
                config,
                isFastShard);
            auto response = tablet.RecvConfigureAsShardResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                response->GetErrorReason());
        }

        tablet.RebootTablet();
        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(
            8_KB,
            shards->Created[1]->Config.GetPersistentConfig().GetPageSize());
    }

    TABLET_TEST_4K_ONLY(ShouldKeepFastShardConfigKind)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);

        // A fast shard needs a config.
        tablet.SendConfigureAsShardRequest(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            NCloud::NProto::NFastShard::TFastShardConfig(),
            true /* isFastShard */);
        auto response = tablet.RecvConfigureAsShardResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        shards->Created[0]->InitResult.SetValue({});
        tablet.ReconnectPipe();

        // mem -> persistent
        tablet.SendConfigureAsShardRequest(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(),
            true /* isFastShard */);
        response = tablet.RecvConfigureAsShardResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            response->GetStatus(),
            response->GetErrorReason());

        // mem -> mem
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.RebootTablet();
        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        UNIT_ASSERT(shards->Created[1]->Config.HasMemConfig());
    }

    TABLET_TEST_4K_ONLY(ShouldKeepFastShardLayout)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        auto layout = [] (ui64 nodesPerGroup, ui64 expectedGroupCapacity) {
            auto config = PersistentConfig();
            config.MutablePersistentConfig()->SetNodesPerGroup(nodesPerGroup);
            config.MutablePersistentConfig()->SetExpectedGroupCapacity(expectedGroupCapacity);
            return config;
        };

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            layout(1024, 1_GB),
            true /* isFastShard */);
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        shards->Created[0]->InitResult.SetValue({});
        tablet.ReconnectPipe();

        // A retry of the filesystem creation sends the same layout.
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            layout(1024, 1_GB),
            true /* isFastShard */);

        shards->Created[0]->ValidateConfigUpdateResult = MakeError(E_ARGUMENT, "layout mismatch");
        tablet.SendConfigureAsShardRequest(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            layout(512, 2_GB),
            true /* isFastShard */);
        auto response = tablet.RecvConfigureAsShardResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(E_ARGUMENT, response->GetStatus(), response->GetErrorReason());

        tablet.RebootTablet();
        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        const auto& config = shards->Created[1]->Config.GetPersistentConfig();
        UNIT_ASSERT_VALUES_EQUAL(1024, config.GetNodesPerGroup());
        UNIT_ASSERT_VALUES_EQUAL(1_GB, config.GetExpectedGroupCapacity());
    }

    // A forced request is stored as sent, whatever the stored config says:
    // it can demote a fast shard or give it a new persistent config.
    TABLET_TEST_4K_ONLY(ShouldStoreForcedFastShardConfigAsIs)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            PersistentConfig(8_KB),
            true /* isFastShard */);
        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        shards->Created[0]->InitResult.SetValue({});
        tablet.ReconnectPipe();

        auto forced = [&](
            NCloud::NProto::NFastShard::TFastShardConfig config,
            bool isFast)
        {
            auto request = tablet.CreateConfigureAsShardRequest(
                1 /* shardNo */,
                "main_fs",
                "main_fs_s1",
                true /* directoryCreationInShardsEnabled */,
                TVector<TString>() /* shardIds */,
                std::move(config),
                isFast);
            request->Record.SetForce(true);
            tablet.SendRequest(std::move(request));
            return tablet.RecvConfigureAsShardResponse();
        };

        // Demotion goes through; the tablet restarts as a regular shard.
        auto response = forced(MemConfig(), false);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        tablet.ReconnectPipe();
        tablet.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(1U, shards->Created.size());

        // And back, with another page size.
        response = forced(PersistentConfig(4_KB), true);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        DispatchUntil(runtime, [&] { return shards->Created.size() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            shards->Created[1]->Config.GetPersistentConfig().GetPageSize());
    }

    TABLET_TEST_4K_ONLY(ShouldProcessCleanupSessionsRequest)
    {
        //
        // Currently proper session management logic is not implemented in
        // adapter mode so this is basically a smoke test that checks that
        // nothing crashes.
        //

        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();
        auto registry = env.GetRegistry();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();
        tablet.WaitReady();

        tablet.InitSession("client", "session");

        tablet.AdvanceTime(TDuration::Seconds(15));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatefulSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatelessSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionTimeouts"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionCleanupAttempts"}, {"filesystem", "test"}}, 0},
        });

        tablet.RebootTablet();
        tablet.WaitReady();

        tablet.AdvanceTime(TDuration::Hours(1));
        tablet.CleanupSessions();

        tablet.AdvanceTime(TDuration::Seconds(15));
        runtime.DispatchEvents({}, TDuration::Seconds(5));

        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatefulSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatelessSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionTimeouts"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionCleanupAttempts"}, {"filesystem", "test"}}, 2},
        });

        auto sessions = tablet.DescribeSessions()->Record.GetSessions();
        UNIT_ASSERT_VALUES_EQUAL(0, sessions.size());
    }

    TABLET_TEST_4K_ONLY(ShouldProcessSyncShardSessionsRequest)
    {
        //
        // Currently proper session management logic is not implemented in
        // adapter mode so this is basically a smoke test that checks that
        // nothing crashes.
        //

        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();
        tablet.WaitReady();

        NProto::TCreateSessionInternalRequest session;
        session.MutableHeaders()->SetClientId("client");
        session.MutableHeaders()->SetSessionId("session");

        tablet.SyncShardSessions(
            TVector<NProto::TCreateSessionInternalRequest>{session});

        auto sessions = tablet.DescribeSessions()->Record.GetSessions();
        UNIT_ASSERT_VALUES_EQUAL(0, sessions.size());
    }

    TABLET_TEST_4K_ONLY(ShouldReportFastShardBasicStats)
    {
        auto shards = std::make_shared<TTestFastShards>();
        testEnvConfig.FastShardFactory = shards;
        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();
        auto registry = env.GetRegistry();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();

        DispatchUntil(runtime, [&] { return shards->Created.size() == 1; });
        auto& shard = *shards->Created[0];
        shard.BasicStats = {
            .UsedNodeCount = 1,
            .TotalNodeCount = 2,
            .UsedNameCount = 3,
            .TotalNameCount = 4,
            .UsedHandleCount = 5,
            .TotalHandleCount = 6,
            .UsedPageCount = 7,
            .TotalPageCount = 8,
            .TotalSessionCount = 9,
            .UsedSessionCount = 10,
            .UsedLockCount = 11,
            .TotalLockCount = 12,
            .UsedDupCacheEntryCount = 13,
            .TotalDupCacheEntryCount = 14,
        };
        shard.InitResult.SetValue({});
        tablet.WaitReady();

        auto updateCounters = [&]
        {
            tablet.AdvanceTime(TDuration::Seconds(15));
            runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        };

        auto label = [](TString sensor) {
            return TVector<TTestRegistryVisitor::TLabel>{
                {"sensor", std::move(sensor)},
                {"filesystem", "test"}};
        };

        updateCounters();
        UNIT_ASSERT_LT(0U, shard.CollectBasicStatsCallCount);

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {label("FastShardUsedNodesCount"), 1},
            {label("FastShardTotalNodesCount"), 2},
            {label("FastShardUsedNamesCount"), 3},
            {label("FastShardTotalNamesCount"), 4},
            {label("FastShardUsedHandlesCount"), 5},
            {label("FastShardTotalHandlesCount"), 6},
            {label("FastShardUsedPagesCount"), 7},
            {label("FastShardTotalPagesCount"), 8},
            {label("FastShardTotalSessionsCount"), 9},
            {label("FastShardUsedSessionsCount"), 10},
            {label("FastShardUsedLocksCount"), 11},
            {label("FastShardTotalLocksCount"), 12},
            {label("FastShardUsedDupCacheEntriesCount"), 13},
            {label("FastShardTotalDupCacheEntriesCount"), 14},
            {label("FastShardStatsCollectionErrors"), 0},
        });

        //
        // The stats are collected anew every UpdateCountersInterval.
        //

        shard.BasicStats.UsedNodeCount = 15;
        updateCounters();

        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {label("FastShardUsedNodesCount"), 15},
        });

        //
        // A failed collection is counted, the stats keep the last values.
        //

        shard.BasicStats.UsedNodeCount = 16;
        shard.BasicStatsError = MakeError(E_REJECTED);
        updateCounters();

        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {label("FastShardUsedNodesCount"), 15},
            {label("FastShardStatsCollectionErrors"), 1},
        });
    }

    TABLET_TEST_4K_ONLY(ShouldReplyToLayoutChangedRequest)
    {
        //
        // DiskRegistry notifies the tablet about the changes of the layout of
        // the disks of the fastshard. The layout is not applied yet, but the
        // notification has to be handled and replied to - otherwise
        // DiskRegistry resends it. The reply is matched to the disk by the
        // cookie.
        //

        TTestEnv env(testEnvConfig);
        auto& runtime = env.GetRuntime();

        const ui32 nodeIdx = env.AddDynamicNode();
        const ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(runtime, nodeIdx, tabletId, tabletConfig);
        tablet.ConfigureAsShard(
            1 /* shardNo */,
            "main_fs",
            "main_fs_s1",
            true /* directoryCreationInShardsEnabled */,
            TVector<TString>() /* shardIds */,
            MemConfig(),
            true /* isFastShard */);
        tablet.ReconnectPipe();
        tablet.WaitReady();

        const ui64 cookie = 42;
        auto request =
            std::make_unique<TEvDiskRegistryProxy::TEvLayoutChangedRequest>();
        request->Record.SetFileSystemId("main_fs_s1");
        tablet.SendRequest(std::move(request), cookie);

        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEventRethrow<
            TEvDiskRegistryProxy::TEvLayoutChangedResponse>(handle);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(cookie, handle->Cookie);
    }
}

}   // namespace NCloud::NFileStore::NStorage
