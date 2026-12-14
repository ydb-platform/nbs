#include "external_endpoint_stats.cpp"

#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/dumpable.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/diagnostics/request_stats.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>

#include <cloud/storage/core/libs/common/media.h>
#include <cloud/storage/core/libs/common/timer_test.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <library/cpp/json/json_value.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

#include <chrono>

namespace NCloud::NBlockStore::NServer {

using namespace std::chrono_literals;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestDumpable
    : public IDumpable
{
    void Dump(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    };

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TReqStats
{
    ui64 Count = 0;
    ui64 Bytes = 0;
    ui64 Errors = 0;

    TVector<std::pair<ui64, ui64>> Times;
    TVector<std::pair<ui64, ui64>> Sizes;
};

struct TVolumeStats
{
    TReqStats Read;
    TReqStats Write;
};

auto Dump(const TReqStats& stats)
{
    auto value = NJson::TJsonMap {
        {"count", stats.Count}, {"bytes", stats.Bytes}
    };

    auto hist = [] (auto& h) {
        NJson::TJsonArray hist;
        for (auto [value, count]: h) {
            hist.AppendValue(NJson::TJsonArray {{value, count}});
        }
        return hist;
    };

    if (stats.Sizes) {
        value["sizes"] = hist(stats.Sizes);
    }

    if (stats.Times) {
        value["times"] = hist(stats.Times);
    }

    return value;
}

auto Dump(TDuration elapsed, const TVolumeStats& stats)
{
    NJson::TJsonMap value {
        {"elapsed_ms", elapsed.MilliSeconds()},
        {"read", Dump(stats.Read)},
        {"write", Dump(stats.Write)}
    };

    return value;
}

////////////////////////////////////////////////////////////////////////////////

struct TFixture
    : public NUnitTest::TBaseFixture
{
    IMonitoringServicePtr Monitoring = CreateMonitoringServiceStub();
    std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();
    IServerStatsPtr ServerStats;

    TString ClientId = "client";
    TString DiskId = "volume";

    TFixture()
        : TFixture(false)
    {}

    explicit TFixture(bool latencySli)
    {
        auto monitoring = CreateMonitoringServiceStub();

        auto serverGroup = Monitoring->GetCounters()
            ->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "server");

        NProto::TLatencySliConfig proto;
        proto.SetEnabled(latencySli);
        auto* media = proto.AddMedia();
        media->SetMediaKind(NProto::STORAGE_MEDIA_SSD_LOCAL);
        auto* thresholds = media->AddThresholds();
        thresholds->SetOperation(NProto::TLatencySli::READ);
        auto* row = thresholds->AddRanges();
        row->SetStartBytes(1);
        row->SetEndBytes(8193);
        row->SetThresholdUs(1000);
        auto config = std::make_shared<TDiagnosticsConfig>();
        auto latencyConfig =
            std::make_shared<TLatencySliConfig>(std::move(proto));
        auto volumeStats = CreateVolumeStats(
            Monitoring,
            config,
            latencyConfig,
            {},
            EVolumeStatsType::EServerStats,
            CreateWallClockTimer());

        ServerStats = CreateServerStats(
            std::make_shared<TTestDumpable>(),
            config,
            latencyConfig,
            Monitoring,
            CreateProfileLogStub(),
            CreateServerRequestStats(
                serverGroup,
                Timer,
                EHistogramCounterOption::ReportMultipleCounters,
                {}),
            std::move(volumeStats));

        NProto::TVolume volume;
        volume.SetDiskId(DiskId);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD_LOCAL);

        ServerStats->MountVolume(volume, ClientId, "instance");
    }

    NMonitoring::TDynamicCountersPtr GetLatencyRoot()
    {
        return Monitoring->GetCounters()->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "sli_volume")
            ->GetSubgroup("host", "cluster")
            ->GetSubgroup("volume", DiskId)->GetSubgroup("instance", "instance")
            ->GetSubgroup("cloud", "")->GetSubgroup("folder", "")
            ->GetSubgroup(
                "type",
                MediaKindToComputeType(NProto::STORAGE_MEDIA_SSD_LOCAL));
    }

    NMonitoring::TDynamicCountersPtr GetLatencyCounters(bool write)
    {
        return GetLatencyRoot()->GetSubgroup(
            "request",
            write ? "WriteBlocks" : "ReadBlocks");
    }

    void UpdateStats(
        TEndpointStats& stats,
        const TVolumeStats& volumeStats)
    {
        Timer->AdvanceTime(1s);

        stats.Update(Dump(1s, volumeStats));
        ServerStats->UpdateStats(true);
    }
};

auto LatencySnapshot(ui64 good, ui64 bad)
{
    const auto table = TLatencySliTable::Deserialize("1;0:1:8193:1000");
    UNIT_ASSERT(table);
    return NJson::TJsonMap{
        {"latency_sli",
         NJson::TJsonMap{
             {"version", ui64(3)},
             {"fresh", ui64(1)},
             {"config_id", table->GetFingerprint()}}},
        {"read", NJson::TJsonMap{{"latency_good", good}, {"latency_bad", bad},
                                 {"latency_unknown", ui64(0)}}},
        {"write",
         NJson::TJsonMap{{"latency_good", ui64(0)}, {"latency_bad", ui64(0)},
                         {"latency_unknown", ui64(0)}}}};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TEndpointStatsTest)
{
    Y_UNIT_TEST_F(ShouldCalcMaxValues, TFixture)
    {
        TEndpointStats stats {ClientId, DiskId, ServerStats};

        auto writeBlocks = Monitoring->GetCounters()
            ->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "server")
            ->GetSubgroup("type", "ssd_local")
            ->GetSubgroup("request", "WriteBlocks");

        auto count = writeBlocks->GetCounter("Count");
        auto maxCount = writeBlocks->GetCounter("MaxCount");

        auto requestBytes = writeBlocks->GetCounter("RequestBytes");
        auto maxRequestBytes = writeBlocks->GetCounter("MaxRequestBytes");

        {
            TVolumeStats volumeStats {
                .Write = {
                    .Count = 42,
                    .Bytes = 1_MB,
                }
            };

            UpdateStats(stats, volumeStats);

            UNIT_ASSERT_VALUES_EQUAL(42, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(42, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(1_MB, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(1_MB, maxRequestBytes->Val());
        }

        {
            TVolumeStats volumeStats {
                .Write = {
                    .Count = 20,
                    .Bytes = 5_MB,
                }
            };

            UpdateStats(stats, volumeStats);

            UNIT_ASSERT_VALUES_EQUAL(62, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(42, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(6_MB, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(5_MB, maxRequestBytes->Val());
        }

        {
            TVolumeStats volumeStats {
                .Write = {
                    .Count = 1,
                    .Bytes = 5_KB,
                }
            };

            UpdateStats(stats, volumeStats);

            UNIT_ASSERT_VALUES_EQUAL(63, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(42, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(6_MB + 5_KB, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(5_MB, maxRequestBytes->Val());
        }

        for (int i = 0; i != 12; ++i) {
            const ui64 prevСount = count->Val();
            const ui64 prevRequestBytes = requestBytes->Val();

            UpdateStats(stats, {});

            UNIT_ASSERT_VALUES_EQUAL(prevСount, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(42, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(prevRequestBytes, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(5_MB, maxRequestBytes->Val());
        }

        {
            const ui64 prevСount = count->Val();
            const ui64 prevRequestBytes = requestBytes->Val();

            UpdateStats(stats, {});

            UNIT_ASSERT_VALUES_EQUAL(prevСount, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(20, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(prevRequestBytes, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(5_MB, maxRequestBytes->Val());
        }

        {
            const ui64 prevСount = count->Val();
            const ui64 prevRequestBytes = requestBytes->Val();

            UpdateStats(stats, {});

            UNIT_ASSERT_VALUES_EQUAL(prevСount, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(1, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(prevRequestBytes, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(5_KB, maxRequestBytes->Val());
        }

        {
            const ui64 prevСount = count->Val();
            const ui64 prevRequestBytes = requestBytes->Val();

            UpdateStats(stats, {});

            UNIT_ASSERT_VALUES_EQUAL(prevСount, count->Val());
            UNIT_ASSERT_VALUES_EQUAL(0, maxCount->Val());

            UNIT_ASSERT_VALUES_EQUAL(prevRequestBytes, requestBytes->Val());
            UNIT_ASSERT_VALUES_EQUAL(0, maxRequestBytes->Val());
        }
    }

    Y_UNIT_TEST_F(ShouldCalcHists, TFixture)
    {
        TEndpointStats stats {ClientId, DiskId, ServerStats};

        auto writeBlocks = Monitoring->GetCounters()
            ->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "server")
            ->GetSubgroup("type", "ssd_local")
            ->GetSubgroup("request", "WriteBlocks");

        auto sizes = writeBlocks->FindSubgroup("histogram", "Size");
        UNIT_ASSERT(sizes);
        sizes = sizes->FindSubgroup("units", "KB");
        UNIT_ASSERT(sizes);

        auto times = writeBlocks->FindSubgroup("histogram", "Time");
        times = times->FindSubgroup("units", "usec");
        UNIT_ASSERT(times);

        {
            TVolumeStats volumeStats {
                .Write = {
                    .Count = 10,
                    .Bytes = 40_KB,
                    .Times = {{30, 7}, {100, 2}, {200, 1}},
                    .Sizes = {{4_KB, 10}},
                }
            };

            UpdateStats(stats, volumeStats);

            UNIT_ASSERT_VALUES_EQUAL(10, sizes->GetCounter("4KB")->Val());
            UNIT_ASSERT_VALUES_EQUAL(9, times->GetCounter("100")->Val());
            UNIT_ASSERT_VALUES_EQUAL(1, times->GetCounter("200")->Val());
        }
    }

    Y_UNIT_TEST(ShouldPreserveFailuresAfterIdleSnapshots)
    {
        TFixture f(true);
        TEndpointStats reader{f.ClientId, f.DiskId, f.ServerStats};
        auto group = f.GetLatencyCounters(false);
        reader.Update(LatencySnapshot(0, 0)); // idle before the first request
        reader.Update(LatencySnapshot(0, 1));
        reader.Update(LatencySnapshot(0, 1)); // idle between failures
        reader.Update(LatencySnapshot(0, 2));
        reader.Update(LatencySnapshot(0, 2)); // idle after the last failure
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            group->GetCounter("LatencyBadOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            group->GetCounter("LatencyTotalOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            group->GetCounter("LatencyUnknownOps", true)->Val());
    }

    Y_UNIT_TEST(ShouldReportAllLegacyOutcomesAsUnknown)
    {
        for (bool finalOutcomes: {false, true}) {
            TFixture f(true);
            TEndpointStats reader{f.ClientId, f.DiskId, f.ServerStats};
            auto snapshot = LatencySnapshot(0, 0);
            snapshot["latency_sli"]["version"] = ui64(0);
            snapshot["encryptor_errors"] = ui64(3);
            // Five reads reached decryption; two failed. One write failed
            // encryption before submission. Legacy errors contain neither.
            snapshot["read"]["count"] = ui64(5);
            snapshot["read"]["errors"] = ui64(1);
            NJson::TJsonArray times;
            times.AppendValue(NJson::TJsonArray{{ui64(500), ui64(3)}});
            snapshot["read"]["times"] = std::move(times);
            snapshot["write"]["count"] = ui64(4);
            snapshot["write"]["errors"] = ui64(2);
            if (finalOutcomes) {
                snapshot["read"]["final_count"] = ui64(3);
                snapshot["read"]["final_errors"] = ui64(3);
                snapshot["write"]["final_count"] = ui64(4);
                snapshot["write"]["final_errors"] = ui64(3);
            }
            reader.Update(snapshot);
            for (bool write: {false, true}) {
                auto group = f.GetLatencyCounters(write);
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    group->GetCounter("LatencyTotalOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    write ? 7 : 6,
                    group->GetCounter("LatencyUnknownOps", true)->Val());
            }
        }
    }

    Y_UNIT_TEST(ShouldProtectLatencyBatches)
    {
        TFixture f(true);
        TEndpointStats reader{f.ClientId, f.DiskId, f.ServerStats};
        auto group = f.GetLatencyCounters(false);
        reader.Update(LatencySnapshot(5, 0));
        reader.Update(LatencySnapshot(5, 0)); // duplicate
        reader.Update(LatencySnapshot(7, 0));
        // regression: retain the old baseline
        reader.Update(LatencySnapshot(5, 0));
        reader.Update(LatencySnapshot(8, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            8,
            group->GetCounter("LatencyGoodOps", true)->Val());

        auto delayed = LatencySnapshot(11, 0);
        delayed["elapsed_ms"] = ui64(60000);
        // cumulative counts preserve decisions across gaps
        reader.Update(delayed);
        UNIT_ASSERT_VALUES_EQUAL(
            11,
            group->GetCounter("LatencyGoodOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            group->GetCounter("LatencyUnknownOps", true)->Val());
        auto mismatched = LatencySnapshot(12, 0);
        mismatched["latency_sli"]["config_id"] = "different-config";
        mismatched["read"]["count"] = ui64(1);
        reader.Update(mismatched);
        auto matching = LatencySnapshot(13, 0);
        matching["read"]["count"] = ui64(1);
        reader.Update(matching);
        reader.Update(LatencySnapshot(0, 0)); // no unsigned underflow or replay
        reader.Update(LatencySnapshot(13, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            12,
            group->GetCounter("LatencyGoodOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            group->GetCounter("LatencyUnknownOps", true)->Val());

        // A restarted child owns a fresh stats pipe and a new reader.
        TEndpointStats restarted{f.ClientId, f.DiskId, f.ServerStats};
        restarted.Update(LatencySnapshot(3, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            15,
            group->GetCounter("LatencyGoodOps", true)->Val());
        auto legacy = NJson::TJsonMap{{"read", NJson::TJsonMap{
            {"count", ui64(2)}, {"errors", ui64(1)}}}};
        restarted.Update(legacy);
        UNIT_ASSERT_VALUES_EQUAL(
            4,
            group->GetCounter("LatencyUnknownOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            group->GetCounter("LatencyBadOps", true)->Val());
        auto baseline = LatencySnapshot(5, 0);
        baseline["read"]["count"] = ui64(1);
        restarted.Update(baseline); // do not replay legacy operations as Good
        restarted.Update(LatencySnapshot(6, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            16,
            group->GetCounter("LatencyGoodOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            5,
            group->GetCounter("LatencyUnknownOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            group->GetCounter("LatencyBadOps", true)->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            16,
            group->GetCounter("LatencyTotalOps", true)->Val());
    }

    Y_UNIT_TEST(ShouldTreatAllIncompatibleOutcomesAsUnknown)
    {
        for (const auto* operation: {"read", "write"}) {
            for (const char* configId: {"", "different-config"}) {
                TFixture f(true);
                TEndpointStats reader{f.ClientId, f.DiskId, f.ServerStats};
                auto snapshot = LatencySnapshot(0, 0);
                snapshot["latency_sli"]["config_id"] = configId;
                snapshot[operation]["count"] = ui64(3);
                snapshot[operation]["errors"] = ui64(2);
                snapshot[operation]["latency_bad"] = ui64(5);
                reader.Update(snapshot);
                auto group =
                    f.GetLatencyCounters(TStringBuf(operation) == "write");
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    group->GetCounter("LatencyGoodOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    group->GetCounter("LatencyBadOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    group->GetCounter("LatencyTotalOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    5,
                    group->GetCounter("LatencyUnknownOps", true)->Val());
            }
        }
    }

    Y_UNIT_TEST(ShouldReportIncompleteExternalStreamsAcrossRestarts)
    {
        TFixture f(true);
        auto endpoint = f.GetLatencyRoot()->GetSubgroup("endpoint", "socket");
        auto last = endpoint->GetCounter("LatencyLastFreshSnapshotSeconds");
        auto gaps = endpoint->GetCounter("LatencyIncompleteStreams", true);
        TEndpointStats first{f.ClientId, f.DiskId, f.ServerStats, "socket"};
        first.RegisterExternalStats();

        auto old = LatencySnapshot(2, 1);
        old["latency_sli"]["version"] = ui64(2);
        first.Update(old);
        first.Update(old);
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            f.GetLatencyCounters(false)
                ->GetCounter("LatencyUnknownOps", true)
                ->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, last->Val());

        auto stale = LatencySnapshot(2, 1);
        stale["latency_sli"]["fresh"] = ui64(0);
        first.Update(stale);
        UNIT_ASSERT_VALUES_EQUAL(0, last->Val());

        first.Update(LatencySnapshot(4, 1));
        UNIT_ASSERT_GT(last->Val(), 0);
        first.FinishExternalStats();
        UNIT_ASSERT_VALUES_EQUAL(1, gaps->Val());

        TEndpointStats next{f.ClientId, f.DiskId, f.ServerStats, "socket"};
        next.RegisterExternalStats();
        auto final = LatencySnapshot(1, 0);
        final["final"] = ui64(1);
        next.Update(final);
        next.FinishExternalStats();
        UNIT_ASSERT_VALUES_EQUAL(1, gaps->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            f.GetLatencyCounters(false)
                ->GetCounter("LatencyGoodOps", true)
                ->Val());
    }

    Y_UNIT_TEST(ShouldKeepExternalDecisionsWithEndpointMediaType)
    {
        TFixture f(true);
        TEndpointStats endpoint{f.ClientId, f.DiskId, f.ServerStats, "socket"};
        endpoint.RegisterExternalStats();
        auto first = endpoint;
        first.Update(LatencySnapshot(1, 0));

        NProto::TVolume volume;
        volume.SetDiskId(f.DiskId);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_HDD);
        f.ServerStats->MountVolume(volume, f.ClientId, "instance");
        first.Update(LatencySnapshot(2, 0));
        auto restarted = endpoint;
        restarted.Update(LatencySnapshot(1, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            f.GetLatencyCounters(false)
                ->GetCounter("LatencyGoodOps", true)
                ->Val());
    }

    Y_UNIT_TEST(ShouldRecoverFromMalformedLatencyCounts)
    {
        for (const auto* field:
             {"latency_good", "latency_bad", "latency_unknown"})
        {
            for (const NJson::TJsonValue& invalid: {
                     NJson::TJsonValue{}, NJson::TJsonValue(i64(-1)),
                     NJson::TJsonValue("invalid")})
            {
                TFixture f(true);
                TEndpointStats reader{f.ClientId, f.DiskId, f.ServerStats};
                auto group = f.GetLatencyCounters(false);
                reader.Update(LatencySnapshot(2, 0));
                auto malformed = LatencySnapshot(3, 1);
                malformed["read"][field] = invalid;
                malformed["read"]["count"] = ui64(1);
                malformed["read"]["errors"] = ui64(1);
                reader.Update(malformed);
                auto baseline = LatencySnapshot(4, 2);
                baseline["read"]["count"] = ui64(1);
                baseline["read"]["errors"] = ui64(1);
                reader.Update(baseline);
                auto next = LatencySnapshot(5, 2);
                // nonnegative signed JSON is valid
                next["read"]["latency_good"] = i64(5);
                reader.Update(next);
                UNIT_ASSERT_VALUES_EQUAL(
                    5,
                    group->GetCounter("LatencyGoodOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    group->GetCounter("LatencyUnknownOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    2,
                    group->GetCounter("LatencyBadOps", true)->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    7,
                    group->GetCounter("LatencyTotalOps", true)->Val());
            }
        }
    }
}

}   // namespace NCloud::NBlockStore::NServer
