#include "service_ut.h"

#include <cloud/blockstore/libs/storage/api/stats_service.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServiceStatsTest)
{
    Y_UNIT_TEST(ShouldReportSelfPingMaxUsSensor)
    {
        TTestEnv env;
        auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();

        TServiceClient service {runtime, nodeIdx};

        auto counter = runtime.GetAppData(nodeIdx).Counters
            ->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "service")
            ->GetCounter("SelfPingMaxUs", false);

        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back(TEvServicePrivate::EvSelfPing, 4);
            runtime.DispatchEvents(opts);
        }

        runtime.AdvanceCurrentTime(TDuration::Seconds(15));
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_UNEQUAL(0, counter->Val());
    }

    Y_UNIT_TEST(ShouldReportBlobLoadForHiveVolumeWithoutLocalMount)
    {
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume();

        // Start a new statistics interval after the tablet is ready.
        service.GetVolumeStats();

        auto counters = CreatePartitionDiskCounters(
            EPublishingPolicy::Repl,
            *CreateTestDiagnosticsConfig());
        counters->RequestCounters.ReadBlob.Count = 2;
        counters->RequestCounters.ReadBlob.RequestBytes = 8_KB;
        counters->RequestCounters.WriteBlob.Count = 3;
        counters->RequestCounters.WriteBlob.RequestBytes = 24_KB;
        service.SendRequest(
            MakeStorageStatsServiceId(),
            std::make_unique<TEvStatsService::TEvVolumePartCounters>(
                DefaultDiskId,
                std::move(counters),
                0,       // volumeSystemCpu
                0,       // volumeUserCpu
                false,   // hasCheckpoint
                NBlobMetrics::TBlobLoadMetrics{},
                NKikimrTabletBase::TMetrics{}));

        const auto response = service.GetVolumeStats();
        UNIT_ASSERT_VALUES_EQUAL(1, response->VolumeStats.size());
        const auto& stats = response->VolumeStats.front();
        UNIT_ASSERT_VALUES_EQUAL(DefaultDiskId, stats.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            NProto::BINDING_REMOTE,
            stats.GetBindingType());
        UNIT_ASSERT(stats.GetIsLocal());
        UNIT_ASSERT(stats.GetHost().empty());
        UNIT_ASSERT_VALUES_EQUAL(2, stats.GetReadBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(8_KB, stats.GetReadBlobBytes());
        UNIT_ASSERT_VALUES_EQUAL(3, stats.GetWriteBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(24_KB, stats.GetWriteBlobBytes());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
