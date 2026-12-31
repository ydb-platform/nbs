#include "tablet.h"
#include "tablet_counters.h"

#include <cloud/filestore/libs/diagnostics/config.h>
#include <cloud/filestore/libs/diagnostics/metrics/registry.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/random/fast.h>
#include <util/stream/file.h>

#include <memory>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

TFileSystemConfig MakeThrottlerConfig(
    bool throttlingEnabled,
    ui32 maxReadIops,
    ui32 maxWriteIops,
    ui64 maxReadBandwidth,
    ui64 maxWriteBandwidth,
    ui32 boostTime,
    ui32 boostRefillTime,
    ui32 boostPercentage,
    ui64 maxPostponedWeight,
    ui32 maxWriteCostMultiplier,
    ui32 maxPostponedTime,
    ui32 maxPostponedCount,
    ui32 burstPercentage,
    ui64 defaultPostponedRequestWeight)
{
    TFileSystemConfig config;
    config.PerformanceProfile.ThrottlingEnabled = throttlingEnabled;
    config.PerformanceProfile.MaxReadIops = maxReadIops;
    config.PerformanceProfile.MaxWriteIops = maxWriteIops;
    config.PerformanceProfile.MaxReadBandwidth = maxReadBandwidth;
    config.PerformanceProfile.MaxWriteBandwidth = maxWriteBandwidth;
    config.PerformanceProfile.BoostTime = boostTime;
    config.PerformanceProfile.BoostRefillTime = boostRefillTime;
    config.PerformanceProfile.BoostPercentage = boostPercentage;
    config.PerformanceProfile.MaxPostponedWeight = maxPostponedWeight;
    config.PerformanceProfile.MaxWriteCostMultiplier = maxWriteCostMultiplier;
    config.PerformanceProfile.MaxPostponedTime = maxPostponedTime;
    config.PerformanceProfile.MaxPostponedCount = maxPostponedCount;
    config.PerformanceProfile.BurstPercentage = burstPercentage;
    config.PerformanceProfile.DefaultPostponedRequestWeight =
        defaultPostponedRequestWeight;

    return config;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TDiagnosticsConfig MakeDiagConfig()
{
    NProto::TDiagnosticsConfig config;
    NProto::TFileSystemPerformanceProfile pp;
    pp.MutableRead()->SetRPS(1000);
    pp.MutableRead()->SetThroughput(100_MB);
    pp.MutableWrite()->SetRPS(2000);
    pp.MutableWrite()->SetThroughput(200_MB);
    pp.MutableListNodes()->SetRPS(10);
    pp.MutableGetNodeAttr()->SetRPS(5000);
    pp.MutableCreateHandle()->SetRPS(100);
    pp.MutableDestroyHandle()->SetRPS(40);
    pp.MutableCreateNode()->SetRPS(50);
    pp.MutableRenameNode()->SetRPS(70);
    pp.MutableUnlinkNode()->SetRPS(80);
    pp.MutableStatFileStore()->SetRPS(15);

    *config.MutableSSDFileSystemPerformanceProfile() = pp;
    *config.MutableHDDFileSystemPerformanceProfile() = pp;
    return config;
}

////////////////////////////////////////////////////////////////////////////////

struct TEnv
    : public NUnitTest::TBaseFixture
{
    NKikimr::NSharedCache::TSharedCacheConfig SharedCacheConfig;
    std::unique_ptr<TTestEnv> Env;
    std::unique_ptr<TIndexTabletClient> Tablet;

    TTestRegistryVisitor Visitor;

    void SetUp(NUnitTest::TTestContext& /*context*/) override
    {
        Env = std::make_unique<TTestEnv>(
            TTestEnvConfig{},
            NProto::TStorageConfig{},
            &SharedCacheConfig,
            CreateProfileLogStub(),
            MakeDiagConfig());

        const ui32 nodeIdx = Env->AddDynamicNode();
        const ui64 tabletId = Env->BootIndexTablet(nodeIdx);

        Tablet = std::make_unique<TIndexTabletClient>(
            Env->GetRuntime(),
            nodeIdx,
            tabletId);
    }

    void TearDown(NUnitTest::TTestContext& /*context*/) override
    {
        Tablet.reset();
        Env.reset();
    }

};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletTest_Counters)
{
    Y_UNIT_TEST_F(ShouldRegisterCounters, TEnv)
    {
        auto registry = Env->GetRegistry();

        registry->Visit(TInstant::Zero(), Visitor);

        auto storageFsLabels = [](TString sensor) {
            return NMetrics::TLabels {
                {"component", "storage_fs"},
                {"host", "cluster"},
                {"cloud", "test_cloud"},
                {"folder", "test_folder"},
                {"sensor", sensor},
            };
        };
        auto storageLabels = [](TString sensor) {
            return NMetrics::TLabels {
                {"component", "storage"},
                {"type", "hdd"},
                {"sensor", sensor},
            };
        };

        Visitor.ValidateExpectedCounters({
            {storageFsLabels("FreshBytesCount"), 0},
            {storageFsLabels("FreshBytesItemCount"), 0},
            {storageFsLabels("GarbageQueueSize"), 0},
            {storageFsLabels("MixedBytesCount"), 0},
            {storageFsLabels("MixedBlobsCount"), 0},
            {storageFsLabels("GarbageQueueSize"), 0},
            {storageFsLabels("GarbageBytesCount"), 0},
            {storageFsLabels("FreshBlocksCount"), 0},
            {storageFsLabels("PostponedRequests"), 0},
            {storageFsLabels("RejectedRequests"), 0},
            {storageFsLabels("UsedSessionsCount"), 0},
            {storageFsLabels("UsedBytesCount"), 0},
            {storageFsLabels("UsedQuota"), 0},
            {storageLabels("FreshBytesCount"), 0},
            {storageLabels("GarbageQueueSize"), 0},
            {storageLabels("MixedBytesCount"), 0},
            {storageLabels("UsedSessionsCount"), 0},
            {storageLabels("UsedBytesCount"), 0},
            {storageLabels("MixedBlobsCount"), 0},
            {storageLabels("GarbageQueueSize"), 0},
            {storageLabels("GarbageBytesCount"), 0},
            {storageLabels("FreshBlocksCount"), 0}
        });
    }

    Y_UNIT_TEST_F(ShouldCorrectlyWriteThrottlerMaxParams, TEnv)
    {
        auto registry = Env->GetRegistry();

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "MaxWriteBandwidth"}}, Max<i64>()},
            {{{"sensor", "MaxReadIops"}}, 4_GB - 1},
            {{{"sensor", "MaxWriteIops"}}, 4_GB - 1},
            {{{"sensor", "MaxReadBandwidth"}}, Max<i64>()}
        });
        auto config = MakeThrottlerConfig(
            true,                                    // throttlingEnabled
            100,                                     // maxReadIops
            200,                                     // maxWriteIops
            4_KB,                                    // maxReadBandwidth
            8_KB,                                    // maxWriteBandwidth
            TDuration::Minutes(30).MilliSeconds(),   // boostTime
            TDuration::Hours(12).MilliSeconds(),     // boostRefillTime
            10,                                      // boostPercentage
            32_KB,                                   // maxPostponedWeight
            10,                                      // maxWriteCostMultiplier
            TDuration::Seconds(25).MilliSeconds(),   // maxPostponedTime
            64,                                      // maxPostponedCount
            100,                                     // burstPercentage
            1_KB                                     // defaultPostponedRequestWeight
        );
        Tablet->UpdateConfig(config);

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "MaxWriteBandwidth"}}, 8_KB},
            {{{"sensor", "MaxReadIops"}}, 100},
            {{{"sensor", "MaxWriteIops"}}, 200},
            {{{"sensor", "MaxReadBandwidth"}}, 4_KB}
        });

        config.PerformanceProfile.MaxWriteBandwidth = 3_GB;
        config.PerformanceProfile.MaxReadBandwidth = 5_GB;
        Tablet->UpdateConfig(config);
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));
        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "MaxWriteBandwidth"}}, 3_GB},
            {{{"sensor", "MaxReadBandwidth"}}, 5_GB},
        });
    }

    Y_UNIT_TEST_F(ShouldIncrementAndDecrementSessionCount, TEnv)
    {
        auto registry = Env->GetRegistry();

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatefulSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatelessSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionTimeouts"}, {"filesystem", "test"}}, 0},
        });

        Tablet->InitSession("client", "session");

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedSessionsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "StatefulSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatelessSessionsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "ActiveSessionsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "OrphanSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionTimeouts"}, {"filesystem", "test"}}, 0},
        });

        Tablet->ResetSession("client", "session", 0, "state");

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedSessionsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "StatefulSessionsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "StatelessSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionTimeouts"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionCleanupAttempts"}, {"filesystem", "test"}}, 0},
        });

        Tablet->RebootTablet();
        Tablet->AdvanceTime(TDuration::Hours(1));
        Tablet->CleanupSessions();

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatefulSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "StatelessSessionsCount"}, {"filesystem", "test"}}, 0},
            {{{"sensor", "SessionTimeouts"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "SessionCleanupAttempts"}, {"filesystem", "test"}}, 2},
        });
    }

    Y_UNIT_TEST_F(ShouldCorrectlyUpdateValuesOnThrottling, TEnv)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetThrottlingEnabled(true);

        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        const auto config = MakeThrottlerConfig(
            true,                                    // throttlingEnabled
            2,                                       // maxReadIops
            2,                                       // maxWriteIops
            8_KB,                                    // maxReadBandwidth
            8_KB,                                    // maxWriteBandwidth
            TDuration::Minutes(30).MilliSeconds(),   // boostTime
            TDuration::Hours(12).MilliSeconds(),     // boostRefillTime
            10,                                      // boostPercentage
            32_KB,                                   // maxPostponedWeight
            10,                                      // maxWriteCostMultiplier
            TDuration::Seconds(25).MilliSeconds(),   // maxPostponedTime
            64,                                      // maxPostponedCount
            100,                                     // burstPercentage
            1_KB                                     // defaultPostponedRequestWeight
        );
        tablet.UpdateConfig(config);

        for (size_t i = 0; i < 10; ++i) {
            tablet.AdvanceTime(TDuration::Seconds(1));
            tablet.SendReadDataRequest(handle, 4_KB * i, 4_KB);
            tablet.AssertReadDataQuickResponse(S_OK);

            tablet.AdvanceTime(TDuration::Seconds(1));
            tablet.SendWriteDataRequest(
                handle,
                4_KB * (i + 1),
                4_KB,
                static_cast<char>('a' + i));
            tablet.AssertWriteDataQuickResponse(S_OK);
        }

        // 1. Testing that excess requests are postponed.
        for (size_t i = 0; i < 20; ++i) {
            tablet.SendReadDataRequest(handle, 4_KB * i, 4_KB);
            tablet.AssertReadDataNoResponse();
        }

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "UsedQuota"}}, 100},
            {{{"sensor", "MaxUsedQuota"}}, 100},
            {{{"sensor", "MaxWriteBandwidth"}}, 8_KB},
            {{{"sensor", "MaxReadBandwidth"}}, 8_KB},
            {{{"sensor", "MaxWriteIops"}}, 2},
            {{{"sensor", "MaxReadIops"}}, 2},
            {{{"sensor", "PostponedRequests"}}, 20},
        });

        // Now we have 20_KB in PostponeQueue.

        for (size_t i = 0; i < 3; ++i) {
            tablet.SendWriteDataRequest(handle, 0, 4_KB, 'z');
            tablet.AssertWriteDataNoResponse();
        }

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "PostponedRequests"}}, 23},
        });

        // Now we have 32_KB in PostponedQueue. Equal to MaxPostponedWeight.

        // 2. Testing that we start rejecting requests after
        // our postponed limit saturates.
        tablet.SendWriteDataRequest(handle, 0, 1, 'y');   // Event 1 byte request must be rejected.
        tablet.AssertWriteDataQuickResponse(E_FS_THROTTLED);
        tablet.SendReadDataRequest(handle, 0, 1_KB);
        tablet.AssertReadDataQuickResponse(E_FS_THROTTLED);

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{{"sensor", "RejectedRequests"}}, 2},
        });
    }

    Y_UNIT_TEST_F(ShouldCalculateReadWriteMetrics, TEnv)
    {
        auto registry = Env->GetRegistry();

        Tablet->InitSession("client", "session");

        auto id =
            CreateNode(*Tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(*Tablet, id);

        const auto sz = 256_KB;

        Tablet->WriteData(handle, 0, sz, 'a');

        {
            auto response = Tablet->GetStorageStats();
            const auto& stats = response->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.GetFreshBlocksCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlocksCount(), sz / 4_KB);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMixedBlobsCount(), 1);
        }

        {
            auto response = Tablet->ReadData(handle, 0, sz);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, sz, 'a');
        }

        {
            auto response = Tablet->DescribeData(handle, 0, sz);
            const auto& blobs = response->Record.GetBlobPieces();
            UNIT_ASSERT_VALUES_EQUAL(1, blobs.size());
        }

        {
            auto response = Tablet->GenerateBlobIds(id, handle, 0, sz);
            TVector<NKikimr::TLogoBlobID> blobIds;
            for (const auto& blobId: response->Record.GetBlobs()) {
                auto blob = LogoBlobIDFromLogoBlobID(blobId.GetBlobId());
                blobIds.push_back(blob);
            }
            Tablet->AddData(id, handle, 0, sz, blobIds, response->Record.GetCommitId());
        }

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{
                {"sensor", "Count"},
                {"request", "WriteBlob"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "ReadBlob"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "PatchBlob"},
                {"filesystem", "test"}}, 0},
            {{
                {"sensor", "Count"},
                {"request", "WriteData"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "ReadData"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "DescribeData"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "GenerateBlobIds"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "Count"},
                {"request", "AddData"},
                {"filesystem", "test"}}, 1},
        });
        Visitor.ValidateExpectedCounters({
            {{
                {"sensor", "RequestBytes"},
                {"request", "WriteBlob"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "RequestBytes"},
                {"request", "ReadBlob"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "RequestBytes"},
                {"request", "PatchBlob"},
                {"filesystem", "test"}}, 0},
            {{
                {"sensor", "RequestBytes"},
                {"request", "WriteData"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "RequestBytes"},
                {"request", "ReadData"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "RequestBytes"},
                {"request", "DescribeData"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "RequestBytes"},
                {"request", "GenerateBlobIds"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "RequestBytes"},
                {"request", "AddData"},
                {"filesystem", "test"}}, sz},
            {{
                {"sensor", "CurrentLoad"},
                {"filesystem", "test"}}, 0},
        });

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));
        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{
                {"sensor", "CurrentLoad"},
                {"filesystem", "test"}}, 7},
            {{
                {"sensor", "Suffer"},
                {"filesystem", "test"}}, 0},
        });

        Tablet->DestroyHandle(handle);
    }

    Y_UNIT_TEST_F(ShouldCalculateLoadAndSuffer, TEnv)
    {
        auto registry = Env->GetRegistry();

        Tablet->InitSession("client", "session");

        auto id =
            CreateNode(*Tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        auto handle = CreateHandle(*Tablet, id);

        const auto sz = 256_KB;

        Tablet->WriteData(handle, 0, sz, 'a');
        Tablet->ListNodes(RootNodeId);
        Tablet->GetNodeAttr(id);
        Tablet->RenameNode(RootNodeId, "test", RootNodeId, "test2");
        Tablet->UnlinkNode(RootNodeId, "test2", false);
        Tablet->GetStorageStats();

        {
            auto response = Tablet->ReadData(handle, 0, sz);
            const auto& buffer = response->Record.GetBuffer();
            UNIT_ASSERT_BUFFER_CONTENTS_EQUAL(buffer, sz, 'a');
        }

        {
            auto response = Tablet->DescribeData(handle, 0, sz);
            const auto& blobs = response->Record.GetBlobPieces();
            UNIT_ASSERT_VALUES_EQUAL(1, blobs.size());
        }

        Tablet->DestroyHandle(handle);

        Tablet->AdvanceTime(TDuration::Seconds(15));
        Env->GetRuntime().DispatchEvents({}, TDuration::Seconds(5));
        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCounters({
            {{
                {"sensor", "CurrentLoad"},
                {"filesystem", "test"}}, 17},
            {{
                {"sensor", "Suffer"},
                {"filesystem", "test"}}, 0},
        });

        // hard to guarantee something better than the absence of overflows
        const auto latencySensorPredicate = [] (i64 val) {
            return val < 1e9;
        };
        TVector<std::pair<
            TVector<TTestRegistryVisitor::TLabel>,
            std::function<bool(i64)>>> expectedCounters;
        const auto requestNames = {
            "WriteData",
            "ReadData",
            "ListNodes",
            "GetNodeAttr",
            "RenameNode",
            "UnlinkNode",
            "StatFileStore",
            "DescribeData",
            "DestroyHandle",
        };
        for (const auto& requestName: requestNames) {
            expectedCounters.push_back(std::make_pair(
                TVector<TTestRegistryVisitor::TLabel>({
                    {"sensor", "TimeSumUs"},
                    {"request", requestName},
                    {"filesystem", "test"}
                }),
                latencySensorPredicate
            ));
        }
        Visitor.ValidateExpectedCountersWithPredicate(expectedCounters);
    }

    Y_UNIT_TEST(ShouldUseNodeRefsAsListNodesWeightForLoadAndSuffer)
    {
        NProto::TDiagnosticsConfig diagProto;
        auto& pp = *diagProto.MutableSSDFileSystemPerformanceProfile();
        pp.MutableListNodes()->SetRPS(1000);
        pp.MutableListNodes()->SetThroughput(1000);
        TDiagnosticsConfig diagConfig(std::move(diagProto));

        NProto::TFileSystem fileSystem;
        fileSystem.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD);

        TTabletMetrics metrics(NMetrics::CreateMetricsRegistryStub());

        auto now = TInstant::Seconds(1);
        metrics.ListNodes.UpdatePrev(now);
        metrics.ListNodesExtra.UpdatePrev();

        // 3 requests: 1000 name bytes, 100 node refs and 10s latency each
        for (ui32 i = 0; i < 3; ++i) {
            metrics.ListNodes.Update(1, 1000, TDuration::Seconds(10));
            metrics.ListNodesExtra.ResponseNodeRefs.fetch_add(100);
        }

        now += TDuration::Seconds(15);
        metrics.UpdatePerformanceMetrics(now, diagConfig, fileSystem);

        // load = (3 / 15s) / 1000 + (300 refs / 15s) / 1000
        UNIT_ASSERT_VALUES_EQUAL(20, metrics.CurrentLoad.load());
        // expected latency = (1 / 1000 + 100 refs / 1000) * 32 = 3.232s < 10s
        UNIT_ASSERT_VALUES_EQUAL(1, metrics.Suffer.load());

        metrics.ListNodes.UpdatePrev(now);
        metrics.ListNodesExtra.UpdatePrev();

        now += TDuration::Seconds(15);
        metrics.UpdatePerformanceMetrics(now, diagConfig, fileSystem);

        UNIT_ASSERT_VALUES_EQUAL(0, metrics.CurrentLoad.load());
        UNIT_ASSERT_VALUES_EQUAL(0, metrics.Suffer.load());
    }

    Y_UNIT_TEST(ShouldTrackListNodesNodeRefsForPerformanceProfile)
    {
        NProto::TDiagnosticsConfig diagConfig;
        NProto::TFileSystemPerformanceProfile pp;
        pp.MutableListNodes()->SetRPS(1'000'000);
        pp.MutableListNodes()->SetThroughput(1);
        *diagConfig.MutableSSDFileSystemPerformanceProfile() = pp;
        *diagConfig.MutableHDDFileSystemPerformanceProfile() = pp;

        TTestEnv env({}, {}, nullptr, CreateProfileLogStub(), diagConfig);
        auto registry = env.GetRegistry();

        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const ui32 nodeCount = 31;
        i64 nameBytes = 0;
        for (ui32 i = 0; i < nodeCount; ++i) {
            const TString name = TStringBuilder() << "file" << i;
            nameBytes += name.size();
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));
        }

        tablet.ListNodes(RootNodeId);

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "Count"},
                {"request", "ListNodes"},
                {"filesystem", "test"}}, 1},
            {{
                {"sensor", "RequestBytes"},
                {"request", "ListNodes"},
                {"filesystem", "test"}}, nameBytes},
            {{
                {"sensor", "ResponseNodeRefs"},
                {"request", "ListNodes"},
                {"filesystem", "test"}}, nodeCount},
        });
        visitor.ValidateExpectedCountersWithPredicate({
            {{
                {"sensor", "CurrentLoad"},
                {"filesystem", "test"}}, [] (i64 val) { return val > 0; }},
        });

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "CurrentLoad"},
                {"filesystem", "test"}}, 0},
        });
    }

    Y_UNIT_TEST(ShouldTrackRemovedNodeSizeForUnlinkNodePerformanceProfile)
    {
        NProto::TDiagnosticsConfig diagConfig;
        NProto::TFileSystemPerformanceProfile pp;
        pp.MutableUnlinkNode()->SetRPS(1'000'000);
        pp.MutableUnlinkNode()->SetThroughput(1);
        *diagConfig.MutableSSDFileSystemPerformanceProfile() = pp;
        *diagConfig.MutableHDDFileSystemPerformanceProfile() = pp;

        TTestEnv env({}, {}, nullptr, CreateProfileLogStub(), diagConfig);
        auto registry = env.GetRegistry();

        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const ui64 size = 256_KB;
        auto createFile = [&] (const TString& name) {
            const auto id =
                CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, name));
            const auto handle = CreateHandle(tablet, id);
            tablet.WriteData(handle, 0, size, 'a');
            tablet.DestroyHandle(handle);
            return id;
        };
        auto unlinkFile = [&] (const TString& name) {
            return tablet.UnlinkNode(RootNodeId, name, false)
                ->Record.GetRemovedNodeSize();
        };

        createFile("file1");
        const auto id2 = createFile("file2");
        CreateNode(tablet, TCreateNodeArgs::Link(RootNodeId, "link2", id2));
        const auto id3 = createFile("file3");
        const auto handle3 = CreateHandle(tablet, id3);

        UNIT_ASSERT_VALUES_EQUAL(size, unlinkFile("file1"));
        // the node has one more link
        UNIT_ASSERT_VALUES_EQUAL(0, unlinkFile("file2"));
        UNIT_ASSERT_VALUES_EQUAL(size, unlinkFile("link2"));
        // the node has an open handle
        UNIT_ASSERT_VALUES_EQUAL(0, unlinkFile("file3"));

        tablet.DestroyHandle(handle3);

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{
                {"sensor", "Count"},
                {"request", "UnlinkNode"},
                {"filesystem", "test"}}, 4},
            {{
                {"sensor", "RequestBytes"},
                {"request", "UnlinkNode"},
                {"filesystem", "test"}}, 2 * size},
        });
        visitor.ValidateExpectedCountersWithPredicate({
            {{
                {"sensor", "CurrentLoad"},
                {"filesystem", "test"}}, [] (i64 val) { return val > 0; }},
        });
    }

    Y_UNIT_TEST(ShouldCorrectlyWriteCompactionStats)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetThrottlingEnabled(false);

        storageConfig.SetCompactionThreshold(std::numeric_limits<ui32>::max());
        storageConfig.SetCleanupThreshold(std::numeric_limits<ui32>::max());

        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        const size_t countrRewrites = 7;

        for (size_t i = 0; i < countrRewrites; ++i) {
            tablet.AdvanceTime(TDuration::Seconds(1));
            tablet.SendWriteDataRequest(
                handle,
                0,
                DefaultBlockSize * BlockGroupSize,
                static_cast<char>('a'));
            tablet.AssertWriteDataQuickResponse(S_OK);
        }
        tablet.Flush();
        tablet.FlushBytes();

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        TTestRegistryVisitor visitor;

        const auto deletions = countrRewrites * BlockGroupSize;
        registry->Visit(TInstant::Zero(), visitor);
        // clang-format off
        visitor.ValidateExpectedCounters({
            {{{"sensor", "MaxBlobsInRange"}}, countrRewrites},
            {{{"sensor", "MaxDeletionsInRange"}}, deletions},
            {{{"sensor", "MaxGarbageBlocksInRange"}}, 0},
        });
        // clang-format on
    }

    Y_UNIT_TEST(ShouldProperlyReportDataMetrics)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetThrottlingEnabled(false);

        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        tablet.WriteData(handle, 1, DefaultBlockSize, static_cast<char>('a'));
        const auto sz = DefaultBlockSize * BlockGroupSize;
        tablet.WriteData(handle, sz * 10, sz, 'a');

        tablet.AdvanceTime(TDuration::Seconds(15));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(5));

        TTestRegistryVisitor visitor;
        // clang-format off
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"sensor", "FreshBytesCount"}, {"filesystem", "test"}}, DefaultBlockSize - 1},
            {{{"sensor", "FreshBytesItemCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "FreshBlocksCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "MixedBlobsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "CMMixedBlobsCount"}, {"filesystem", "test"}}, 1},
            {{{"sensor", "DeletionMarkersCount"}, {"filesystem", "test"}}, 65},
            {{{"sensor", "CMDeletionMarkersCount"}, {"filesystem", "test"}}, 65},
            {{{"sensor", "MixedBytesCount"}, {"filesystem", "test"}}, sz},
            {{{"sensor", "CMGarbageBlocksCount"}, {"filesystem", "test"}}, 0},
        });
        // clang-format on

        tablet.FlushBytes();
    }

    Y_UNIT_TEST(ShouldProperlyReportMetricsToHive)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetGarbageCompactionThresholdAverage(10000);
        storageConfig.SetCompactionThresholdAverage(10000);

        storageConfig.SetThrottlingEnabled(false);

        TTestEnv env({}, storageConfig);
        auto registry = env.GetRegistry();

        const auto nodeIdx = env.AddDynamicNode();
        const auto tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);
        const int blockCount = 1024;
        const auto sz = DefaultBlockSize * blockCount;

        ui64 reportCount = 0;
        i64 network = 0;
        const i64 reportInterval = 15;

        env.GetRuntime().SetEventFilter(
            [&](auto& runtime, auto& event)
            {
                Y_UNUSED(runtime);
                switch (event->GetTypeRewrite()) {
                    case NKikimr::TEvLocal::EvTabletMetrics: {
                        const auto* msg = event->template Get<
                            NKikimr::TEvLocal::TEvTabletMetrics>();
                        if (tabletId != msg->TabletId) {
                            break;
                        }
                        ++reportCount;
                        NKikimrTabletBase::TMetrics metrics =
                            msg->ResourceValues;
                        network += metrics.GetNetwork();
                    }
                }
                return false;
            });

        // First metrics submission simply sets the submission time, but does not provide any metrics.
        // So we wait for the initial submission before generating the load.
        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(reportInterval));
        env.GetRuntime().DispatchEvents({}, TDuration::Seconds(reportInterval));

        tablet.WriteData(handle, 0, sz, 'a');

        env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(reportInterval));
        {
            NActors::TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvIndexTabletPrivate::EvUpdateCounters);
            env.GetRuntime().DispatchEvents(options);
        }

        NActors::TDispatchOptions options;
        options.FinalEvents.emplace_back(NKikimr::TEvLocal::EvTabletMetrics);
        env.GetRuntime().DispatchEvents(
            NActors::TDispatchOptions{
                .CustomFinalCondition = [&]()
                {
                    return reportCount;
                }
            }, TDuration::Seconds(reportInterval));

        UNIT_ASSERT_DOUBLES_EQUAL(sz, (network * reportInterval), sz / 100);
    }

    Y_UNIT_TEST(ShouldReportCompressionMetricsForCompaction)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetBlobCompressionRate(1);
        storageConfig.SetWriteBlobThreshold(1);

        TTestEnv env({}, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        tablet.WriteData(handle, 0, 100_KB, 'a');

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {
                    {
                        {"sensor", "UncompressedBytesWritten"},
                        {"filesystem", "test"}
                    },
                    0 // expected
                },
                {
                    {
                        {"sensor", "CompressedBytesWritten"},
                        {"filesystem", "test"}
                    },
                    0 // expected
                },
                {
                    {
                        {"sensor", "ZeroBytesWritten"},
                        {"filesystem", "test"}
                    },
                    0 // expected
                },
            });
        }

        tablet.Compaction(GetMixedRangeIndex(nodeId, 0));

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {
                    {
                        {"sensor", "UncompressedBytesWritten"},
                        {"filesystem", "test"}
                    },
                    100_KB // expected
                },
                {
                    {
                        {"sensor", "CompressedBytesWritten"},
                        {"filesystem", "test"}
                    },
                    532 // expected
                },
                {
                    {
                        {"sensor", "ZeroBytesWritten"},
                        {"filesystem", "test"}
                    },
                    0 // expected
                },
            });
        }
    }

    Y_UNIT_TEST(ShouldNotReportCompressionMetricsForNonCompactionBlobs)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetBlobCompressionRate(1);

        TTestEnv env({}, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        // direct blob path
        tablet.WriteData(handle, 0, 256_KB, 'a');
        // fresh blocks + flush path
        tablet.WriteData(handle, 256_KB, 4_KB, 'a');
        tablet.Flush();

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {
                {
                    {"sensor", "UncompressedBytesWritten"},
                    {"filesystem", "test"}
                },
                0 // expected
            },
            {
                {
                    {"sensor", "CompressedBytesWritten"},
                    {"filesystem", "test"}
                },
                0 // expected
            },
            {
                {
                    {"sensor", "ZeroBytesWritten"},
                    {"filesystem", "test"}
                },
                0 // expected
            },
        });
    }

    Y_UNIT_TEST(ShouldReportCompressionMetricsForIncompressibleData)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetBlobCompressionRate(1);
        storageConfig.SetWriteBlobThreshold(1);

        TTestEnv env({}, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        TString data(100_KB, 0);
        TReallyFastRng32 rng(42);
        for (auto& c: data) {
            c = rng.Uniform(256);
        }

        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(GetMixedRangeIndex(nodeId, 0));

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCountersWithPredicate({
            {
                {
                    {"sensor", "UncompressedBytesWritten"},
                    {"filesystem", "test"}
                },
                [](i64 val) { return val == static_cast<i64>(100_KB); }
            },
            {
                {
                    {"sensor", "CompressedBytesWritten"},
                    {"filesystem", "test"},
                },
                [](i64 val) { return val >= static_cast<i64>(100_KB); }
            },
            {
                {
                    {"sensor", "ZeroBytesWritten"},
                    {"filesystem", "test"},
                },
                // random data contains ~0.4% of zero bytes
                [](i64 val) { return val >= 0 && val < 4096; }
            },
        });
    }

    Y_UNIT_TEST(ShouldReportZeroBytesWrittenForCompactedBlobs)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetBlobCompressionRate(1);
        storageConfig.SetWriteBlobThreshold(1);

        TTestEnv env({}, std::move(storageConfig));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");
        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);

        const TString data = TString(40_KB, '\0') + TString(60_KB, 'a');
        tablet.WriteData(handle, 0, data.size(), data.data());
        tablet.Compaction(GetMixedRangeIndex(nodeId, 0));

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {
                {
                    {"sensor", "UncompressedBytesWritten"},
                    {"filesystem", "test"}
                },
                100_KB // expected
            },
            {
                {
                    {"sensor", "ZeroBytesWritten"},
                    {"filesystem", "test"}
                },
                40_KB // expected
            },
        });
        visitor.ValidateExpectedCountersWithPredicate({
            {
                {
                    {"sensor", "CompressedBytesWritten"},
                    {"filesystem", "test"},
                },
                [](i64 val) { return val > 0 && val < 4096; }
            },
        });
    }

    Y_UNIT_TEST(ShouldReportTabletInfo)
    {
        TTestEnv env;
        auto registry = env.GetRegistry();

        auto startTime = env.GetRuntime().GetCurrentTime().MicroSeconds();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.RebootTablet();
        tablet.InitSession("client", "session");


        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCountersWithPredicate({
            {{{"sensor", "TabletStartTimestamp"}, {"filesystem", "test"}},
             [startTime](i64 val)
             {
                 return val > static_cast<i64>(startTime);
             }},
            {{{"sensor", "TabletId"}, {"filesystem", "test"}},
             [tabletId](i64 val)
             {
                 return val == static_cast<i64>(tabletId);
             }},
            {{{"sensor", "TabletGeneration"}, {"filesystem", "test"}},
             [](i64 val)
             {
                 return val > 0;
             }},
            {{{"sensor", "HasOverrides"}, {"filesystem", "test"}},
             [](i64 val)
             {
                 return val == 0;
             }},
            {{{"sensor", "ShardsCount"}, {"filesystem", "test"}},
             [](i64 val)
             {
                 return val == 0;
             }},
        });
    }

    Y_UNIT_TEST(ShouldReportHasOverrides)
    {
        TTestEnv env;
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "HasOverrides"}, {"filesystem", "test"}}, 0},
            });
        }

        NProto::TStorageConfig patch;
        patch.SetNewCleanupEnabled(true);
        tablet.ChangeStorageConfig(std::move(patch));
        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "HasOverrides"}, {"filesystem", "test"}}, 1},
            });
        }
    }

    Y_UNIT_TEST(ShouldReportShardsCount)
    {
        TTestEnv env;
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.RebootTablet();
        tablet.InitSession("client", "session");

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "ShardsCount"}, {"filesystem", "test"}}, 0},
            });
        }

        tablet.ConfigureShards(true, TVector<TString>{"shard1", "shard2"});
        tablet.RebootTablet();

        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "ShardsCount"}, {"filesystem", "test"}}, 2},
            });
        }
    }

    Y_UNIT_TEST(ShouldReportDirectHandleMetrics)
    {
        TTestEnv env;
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto advanceTime = [&]()
        {
            env.GetRuntime().AdvanceCurrentTime(TDuration::Seconds(15));
            NActors::TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvIndexTabletPrivate::EvUpdateCounters);
            env.GetRuntime().DispatchEvents(options);
        };

        auto checkHandlesCounters =
            [&](i64 expectedDirectHandles, i64 expectedUsedHandles)
        {
            TTestRegistryVisitor visitor;
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "UsedDirectHandlesCount"}, {"filesystem", "test"}},
                 expectedDirectHandles},
                {{{"sensor", "UsedHandlesCount"}, {"filesystem", "test"}},
                 expectedUsedHandles},
            });
        };

        advanceTime();
        checkHandlesCounters(0, 0);

        const auto handleWithoutDirect =
            CreateHandle(tablet, nodeId, {}, TCreateHandleArgs::RDWR);

        advanceTime();
        checkHandlesCounters(0, 1);

        const auto handleWithDirect = CreateHandle(
            tablet,
            nodeId,
            {},
            TCreateHandleArgs::RDWR | TCreateHandleArgs::DIRECT);

        advanceTime();
        checkHandlesCounters(1, 2);

        const auto anotherDirectHandle = CreateHandle(
            tablet,
            nodeId,
            {},
            TCreateHandleArgs::RDWR | TCreateHandleArgs::DIRECT);

        advanceTime();
        checkHandlesCounters(2, 3);

        tablet.DestroyHandle(handleWithoutDirect);

        advanceTime();
        checkHandlesCounters(2, 2);

        tablet.DestroyHandle(handleWithDirect);

        advanceTime();
        checkHandlesCounters(1, 1);

        tablet.DestroyHandle(anotherDirectHandle);

        advanceTime();
        checkHandlesCounters(0, 0);
    }

    Y_UNIT_TEST_F(ShouldReportCollectCommitId, TEnv)
    {
        auto registry = Env->GetRegistry();

        auto advanceTime = [&]()
        {
            Tablet->AdvanceTime(TDuration::Seconds(15));
            NActors::TDispatchOptions options;
            options.FinalEvents.emplace_back(
                TEvIndexTabletPrivate::EvUpdateCounters);
            Env->GetRuntime().DispatchEvents(options);
        };

        Tablet->InitSession("client", "session");

        auto moveBarrier = [&]()
        {
            const auto nodeId =
                CreateNode(*Tablet, TCreateNodeArgs::File(RootNodeId, "test"));
            const auto handle = CreateHandle(*Tablet, nodeId);
            Tablet->WriteData(handle, 0, 256_KB, 'a');
            Tablet->Flush();
            Tablet->DestroyHandle(handle);
            Tablet->UnlinkNode(RootNodeId, "test", false);
            Tablet->CollectGarbage();
        };

        const TVector<TTestRegistryVisitor::TLabel> sensorLabels{
            {"sensor", "CollectCommitId"},
            {"filesystem", "test"},
        };

        moveBarrier();
        advanceTime();

        i64 first = 0;
        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCountersWithPredicate({
            {sensorLabels,
             [&first](i64 val)
             {
                 first = val;
                 return val > 0;
             }},
        });

        moveBarrier();
        advanceTime();

        registry->Visit(TInstant::Zero(), Visitor);
        Visitor.ValidateExpectedCountersWithPredicate({
            {sensorLabels, [&first](i64 val) { return val > first; }},
        });
    }

    Y_UNIT_TEST(ShouldPersistUsedDirectHandlesCountAfterRestart)
    {
        TTestEnv env;
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));

        auto checkHandlesCounters =
            [&](i64 expectedDirectHandles, i64 expectedUsedHandles)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters({
                {{{"sensor", "UsedDirectHandlesCount"}, {"filesystem", "test"}},
                 expectedDirectHandles},
                {{{"sensor", "UsedHandlesCount"}, {"filesystem", "test"}},
                 expectedUsedHandles},
            });
        };

        checkHandlesCounters(0, 0);

        const auto handle1 = CreateHandle(
            tablet,
            nodeId,
            {},
            TCreateHandleArgs::RDWR | TCreateHandleArgs::DIRECT);

        const auto handle2 = CreateHandle(
            tablet,
            nodeId,
            {},
            TCreateHandleArgs::RDWR | TCreateHandleArgs::DIRECT);
        checkHandlesCounters(2, 2);

        tablet.RebootTablet();
        tablet.RecoverSession();

        checkHandlesCounters(2, 2);

        tablet.DestroyHandle(handle1);
        checkHandlesCounters(1, 1);

        tablet.DestroyHandle(handle2);
        checkHandlesCounters(0, 0);
    }

    Y_UNIT_TEST(ShouldReportAggregateUsedCountersRightAfterRestart)
    {
        TTestEnv env;
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        const auto nodeId =
            CreateNode(tablet, TCreateNodeArgs::File(RootNodeId, "test"));
        const auto handle = CreateHandle(tablet, nodeId);
        tablet.WriteData(handle, 0, 2 * DefaultBlockSize, 'a');

        const auto restartTs = env.GetRuntime().GetCurrentTime();
        tablet.RebootTablet();
        tablet.RecoverSession();

        // The restarted tablet updates its counters right after the load. The
        // next TEvUpdateCounters is scheduled UpdateCountersInterval later,
        // and the test runtime delivers a scheduled event only by moving the
        // time to its deadline. So the counters checked below can't have been
        // set by a scheduled update.
        UNIT_ASSERT_LT(
            env.GetRuntime().GetCurrentTime() - restartTs,
            UpdateCountersInterval);

        TTestRegistryVisitor visitor;
        registry->Visit(TInstant::Zero(), visitor);
        visitor.ValidateExpectedCounters({
            {{{"sensor", "AggregateUsedBytesCount"}, {"filesystem", "test"}},
             2 * DefaultBlockSize},
            {{{"sensor", "AggregateUsedNodesCount"}, {"filesystem", "test"}},
             1},
        });
    }

    Y_UNIT_TEST(ShouldReportWriteBackCacheConfig)
    {
        NProto::TStorageConfig config;
        config.SetServerWriteBackCacheEnabled(false);
        config.SetServerWriteBackCacheFlushWritesInParallelEnabled(false);

        TTestEnv env({}, std::move(config));
        auto registry = env.GetRegistry();

        ui32 nodeIdx = env.AddDynamicNode();
        ui64 tabletId = env.BootIndexTablet(nodeIdx);

        TIndexTabletClient tablet(env.GetRuntime(), nodeIdx, tabletId);
        tablet.InitSession("client", "session");

        auto checkWriteBackCacheConfig =
            [&](i64 expectedEnabled, i64 expectedParallelWritesEnabled)
        {
            TTestRegistryVisitor visitor;
            tablet.SendRequest(tablet.CreateUpdateCounters());
            env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
            registry->Visit(TInstant::Zero(), visitor);
            visitor.ValidateExpectedCounters(
                {{{{"sensor", "ServerWriteBackCacheEnabled"}}, expectedEnabled},
                 {{{"sensor",
                    "ServerWriteBackCacheFlushWritesInParallelEnabled"}},
                  expectedParallelWritesEnabled}});
        };

        NProto::TStorageConfig config1;
        config1.SetServerWriteBackCacheEnabled(true);

        tablet.ChangeStorageConfig(std::move(config1));
        tablet.RebootTablet();

        checkWriteBackCacheConfig(1, 0);

        NProto::TStorageConfig config2;
        config2.SetServerWriteBackCacheEnabled(true);
        config2.SetServerWriteBackCacheFlushWritesInParallelEnabled(true);

        tablet.ChangeStorageConfig(std::move(config2));
        tablet.RebootTablet();

        checkWriteBackCacheConfig(1, 1);

        NProto::TStorageConfig config3;
        config3.SetServerWriteBackCacheEnabled(false);
        config3.SetServerWriteBackCacheFlushWritesInParallelEnabled(false);

        tablet.ChangeStorageConfig(std::move(config3));
        tablet.RebootTablet();

        checkWriteBackCacheConfig(0, 0);
    }
}

}   // namespace NCloud::NFileStore::NStorage
