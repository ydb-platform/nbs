#include "service_ut.h"

#include <cloud/blockstore/libs/storage/testlib/volume_stats.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/size_literals.h>
#include <util/system/hostname.h>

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

    Y_UNIT_TEST(ShouldReportBalancerStatsForLocallyBoundAndHiveManagedVolumes)
    {
        TTestEnv env;
        const auto nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        THashMap<TString, NActors::TActorId> actors;
        auto observer = runtime.AddObserver<TEvService::TEvRegisterVolume>(
            [&](auto& ev) { actors[ev->Get()->DiskId] = ev->Sender; });

        service.CreateVolume("local");
        service.MountVolume("local");
        service.CreateVolume("hive");
        service.GetVolumeStats();

        UNIT_ASSERT(actors.contains("local") && actors.contains("hive"));

        const THashMap<TString, TBlobIoCounters> loads{
            {"local", {{2, 8_KB}, {3, 24_KB}}},
            {"hive", {{5, 20_KB}, {7, 56_KB}}}};
        for (const auto& [id, load]: loads) {
            ReportBlobLoad(service, id, load);
        }

        const auto response = service.GetVolumeStats();
        UNIT_ASSERT_VALUES_EQUAL(loads.size(), response->VolumeStats.size());
        for (const auto& [id, load]: loads) {
            const auto* stats = FindIfPtr(
                response->VolumeStats,
                [&](const auto& disk) { return disk.GetDiskId() == id; });

            UNIT_ASSERT_C(stats, id);
            const bool local = id == "local";

            const TString host = local ? FQDNHostName() : TString();
            UNIT_ASSERT_VALUES_EQUAL(local, stats->GetIsLocal());
            UNIT_ASSERT_VALUES_EQUAL(host, stats->GetHost());
            UNIT_ASSERT(stats->GetPreemptionSource() == NProto::SOURCE_NONE);

            AssertDiskBlobLoad(*stats, id, load);
        }

        runtime.Send(
            MakeStorageServiceId(),
            actors.at("local"),
            new TEvService::TEvUnregisterVolume("local"),
            nodeIdx);

        const auto after = service.GetVolumeStats();
        UNIT_ASSERT_VALUES_EQUAL(loads.size(), after->VolumeStats.size());
        UNIT_ASSERT(AnyOf(
            after->VolumeStats,
            [](const auto& disk)
            {
                return disk.GetDiskId() == "local" && !disk.GetIsLocal() &&
                       disk.GetHost() == FQDNHostName();
            }));
    }
}

}   // namespace NCloud::NBlockStore::NStorage
