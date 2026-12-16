#include "file_io_stats_publisher.h"

#include "max_calculator.h"
#include "stats_handler.h"

#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/file_io_stats.h>
#include <cloud/storage/core/libs/common/timer_test.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/cputimer.h>
#include <util/generic/size_literals.h>

#include <utility>

namespace NCloud {

using namespace NMonitoring;

namespace {

struct TFixture: public NUnitTest::TBaseFixture
{
    std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();
    TFileIOStatsRegistryPtr Registry =
        std::make_shared<TFileIOStatsRegistry>();
    TDynamicCountersPtr Counters = MakeIntrusive<TDynamicCounters>();
    IStatsHandlerPtr Publisher =
        CreateFileIOStatsPublisher(Timer, Registry, Counters);

    TDynamicCountersPtr FindRequestGroup(
        const TString& request,
        const TString& backend = "aio",
        const TString& serviceId = "0") const
    {
        auto group = Counters->FindSubgroup("component", "file_io");
        for (const auto& [label, value]:
             {std::pair<TString, TString>{"backend", backend},
              {"io_service", serviceId},
              {"request", request}})
        {
            if (group) {
                group = group->FindSubgroup(label, value);
            }
        }
        return group;
    }

    i64 Get(
        const TString& request,
        const TString& name,
        const TString& backend = "aio",
        const TString& serviceId = "0") const
    {
        auto group = FindRequestGroup(request, backend, serviceId);
        UNIT_ASSERT_C(group, backend << "/" << serviceId << "/" << request);
        auto counter = group->FindCounter(name);
        UNIT_ASSERT_C(counter, "no counter " << name);
        return counter->Val();
    }

    void Tick(TDuration delay = TDuration::Seconds(1))
    {
        Timer->AdvanceTime(delay);
        Publisher->UpdateStats(false);
    }

    // The first creates the counters, the second one publishes values
    void PublishNewServices()
    {
        Tick();
        Tick();
    }

    // Idle updates until the peaks (MaxTime, MaxRequestBytes) age out
    void AgeOutPeaks()
    {
        for (size_t i = 0; i != DEFAULT_BUCKET_COUNT; ++i) {
            Tick();
        }
    }
};

void Complete(
    TFileIOStats& stats,
    EFileIORequest request,
    ui64 bytes,
    bool failed = false,
    TDuration time = {})
{
    TFileIOCompletion completion;
    stats.RequestStarted(request, completion);

    if (failed) {
        stats.RequestFailed(request);
        return;
    }

    stats.RequestCompleted(
        request,
        completion.StartCycles - DurationToCycles(time),
        bytes);
}

}   // namespace

Y_UNIT_TEST_SUITE(TFileIOStatsPublisherTest)
{
    Y_UNIT_TEST_F(ShouldPublishCumulativeCounters, TFixture)
    {
        auto stats = Registry->Register("aio", 0);

        Complete(*stats, EFileIORequest::Read, 4096);
        Complete(*stats, EFileIORequest::Read, 8192, true);
        Complete(*stats, EFileIORequest::Write, 1024);
        TFileIOCompletion inFlight;
        stats->RequestStarted(EFileIORequest::Write, inFlight);

        // the first update only creates the counters of a new service
        Tick();
        UNIT_ASSERT_VALUES_EQUAL(0, Get("ReadBlocks", "Count"));

        // repeated publication should not double-count cumulative values
        for (int i = 0; i != 3; ++i) {
            Tick();

            UNIT_ASSERT_VALUES_EQUAL(1, Get("ReadBlocks", "Count"));
            UNIT_ASSERT_VALUES_EQUAL(1, Get("ReadBlocks", "Errors"));
            // failed operations transfer no bytes
            UNIT_ASSERT_VALUES_EQUAL(4096, Get("ReadBlocks", "RequestBytes"));
            UNIT_ASSERT_VALUES_EQUAL(0, Get("ReadBlocks", "InProgress"));

            UNIT_ASSERT_VALUES_EQUAL(1, Get("WriteBlocks", "Count"));
            UNIT_ASSERT_VALUES_EQUAL(0, Get("WriteBlocks", "Errors"));
            UNIT_ASSERT_VALUES_EQUAL(1024, Get("WriteBlocks", "RequestBytes"));
            UNIT_ASSERT_VALUES_EQUAL(1, Get("WriteBlocks", "InProgress"));
        }
    }

    Y_UNIT_TEST_F(ShouldPublishRequestBytesRate, TFixture)
    {
        auto stats = Registry->Register("aio", 0);

        // traffic before the start of the collection is not included in the
        // rate
        Complete(*stats, EFileIORequest::Write, 1_MB);
        Tick();
        // traffic is averaged over the whole update interval
        Complete(*stats, EFileIORequest::Write, 1_MB);
        Tick();
        UNIT_ASSERT_VALUES_EQUAL(2_MB, Get("WriteBlocks", "RequestBytes"));
        UNIT_ASSERT_VALUES_EQUAL(1_MB, Get("WriteBlocks", "MaxRequestBytes"));

        AgeOutPeaks();
        UNIT_ASSERT_VALUES_EQUAL(0, Get("WriteBlocks", "MaxRequestBytes"));

        Complete(*stats, EFileIORequest::Write, 1000);
        Tick();
        UNIT_ASSERT_VALUES_EQUAL(1000, Get("WriteBlocks", "MaxRequestBytes"));

        // the rate is calculated from the traffic since the previous update
        Complete(*stats, EFileIORequest::Write, 500);
        Tick();
        UNIT_ASSERT_VALUES_EQUAL(1000, Get("WriteBlocks", "MaxRequestBytes"));

        AgeOutPeaks();
        UNIT_ASSERT_VALUES_EQUAL(0, Get("WriteBlocks", "MaxRequestBytes"));
    }

    Y_UNIT_TEST_F(ShouldPublishMaxTime, TFixture)
    {
        auto stats = Registry->Register("aio", 0);

        const auto time = TDuration::Seconds(10);
        Complete(*stats, EFileIORequest::Read, 4096, false, time);
        PublishNewServices();

        const i64 maxTime = Get("ReadBlocks", "MaxTime");
        UNIT_ASSERT_LE(10'000'000, maxTime);
        UNIT_ASSERT_LE(maxTime, Get("ReadBlocks", "Time"));
        UNIT_ASSERT_VALUES_EQUAL(0, Get("WriteBlocks", "MaxTime"));

        // the peak ages out during idle periods
        AgeOutPeaks();
        UNIT_ASSERT_VALUES_EQUAL(0, Get("ReadBlocks", "MaxTime"));
    }

    Y_UNIT_TEST_F(ShouldPublishLateRegisteredServices, TFixture)
    {
        auto aio0 = Registry->Register("aio", 0);
        Tick();

        // only registered services are published
        UNIT_ASSERT(FindRequestGroup("ReadBlocks"));
        UNIT_ASSERT(!FindRequestGroup("ReadBlocks", "aio", "1"));

        auto aio1 = Registry->Register("aio", 1);
        auto uring0 = Registry->Register("io_uring", 0);

        Complete(*aio1, EFileIORequest::Read, 100);
        Complete(*uring0, EFileIORequest::Write, 200);
        PublishNewServices();

        // services are told apart by backend and id
        UNIT_ASSERT_VALUES_EQUAL(0, Get("ReadBlocks", "Count"));
        UNIT_ASSERT_VALUES_EQUAL(1, Get("ReadBlocks", "Count", "aio", "1"));
        UNIT_ASSERT_VALUES_EQUAL(1, Get("WriteBlocks", "Count", "io_uring"));
        UNIT_ASSERT_VALUES_EQUAL(
            200,
            Get("WriteBlocks", "RequestBytes", "io_uring"));
    }
}

}   // namespace NCloud
