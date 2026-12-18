#include "critical_events.h"

#include "stats_handler.h"
#include "stats_updater.h"

#include <cloud/storage/core/libs/common/scheduler_test.h>
#include <cloud/storage/core/libs/common/timer_test.h>
#include <cloud/storage/core/libs/diagnostics/testlib/critical_events_helpers.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

#include <atomic>
#include <thread>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NMonitoring;

TVector<TString> GetTestSensors()
{
    return {
        GetCriticalEventForDynamicConfigError(),
        GetImpossibleEventForUnexpectedEvent(),
        "DiskAgentCriticalEvents/DiskAgentConfigMismatch",
        "PreconditionFailed"};
}

// Check values and RATE type for counters from each process-event family.
void CheckCounters(const TDynamicCountersPtr& root, i64 expected)
{
    for (const auto& sensor: GetTestSensors()) {
        auto counter = root->FindCounter(sensor);
        UNIT_ASSERT_C(counter, sensor);
        UNIT_ASSERT_C(counter->ForDerivative(), sensor);
        UNIT_ASSERT_VALUES_EQUAL_C(expected, counter->Val(), sensor);
    }
}

void ReportEvents(ui32 count)
{
    for (const auto& sensor: GetTestSensors()) {
        for (ui32 i = 0; i != count; ++i) {
            ReportCriticalEventWithoutLogging(sensor);
        }
    }
}

// Isolated reporting state with controlled time and ordinary stats updaters.
// Create the fixture per test; release updater callbacks before clearing state.
struct TFixture: public NUnitTest::TBaseFixture
{
    // Clock used by both the reporting state and test statistics scheduling.
    const std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();
    // Reporting cleanup after updater callbacks finish, using the test clock.
    TCriticalEventsReportingGuard CriticalEventsTestGuard{Timer};
    // Scheduler owned by this test; callbacks are drained during teardown.
    const std::shared_ptr<TTestScheduler> Scheduler =
        std::make_shared<TTestScheduler>(TInstant::Zero());
    // Updaters kept alive until teardown, where their weak callbacks expire.
    TVector<IStatsUpdaterPtr> Updaters;
    // Monitoring tree for this test, including application-owned counters.
    const TDynamicCountersPtr Root = MakeIntrusive<TDynamicCounters>();

    // Register application-owned counters before attaching the root.
    void SetUp(NUnitTest::TTestContext&) override;

    // Release scheduled updaters before the reporting guard resets state.
    void TearDown(NUnitTest::TTestContext&) override;

    // Start an ordinary updater without a critical-event-specific handler.
    void StartUpdater();

    // Advance the clock and execute callbacks due at the new time.
    void AdvanceTime(TDuration elapsed);
};

void TFixture::SetUp(NUnitTest::TTestContext&)
{
    // Application-specific families register their own sensors before core
    // init.
    Root->GetCounter(
        "DiskAgentCriticalEvents/DiskAgentConfigMismatch",
        /*derivative=*/true);
}

void TFixture::TearDown(NUnitTest::TTestContext&)
{
    // Invalidate weak callbacks; Stop alone does not cancel scheduled work.
    for (auto& updater: Updaters) {
        updater->Stop();
    }
    Updaters.clear();
    Scheduler->RunAllScheduledTasks();
}

void TFixture::StartUpdater()
{
    Updaters.push_back(
        CreateStatsUpdater(Timer, Scheduler, CreateStatsHandlerStub()));
    Updaters.back()->Start();
}

void TFixture::AdvanceTime(TDuration elapsed)
{
    Timer->AdvanceTime(elapsed);
    Scheduler->AdvanceTime(elapsed);
    Scheduler->RunAllScheduledTasksUntilNow();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TProcessCriticalEventsTest)
{
    // Check eager registration and direct counting without a configured delay.
    Y_UNIT_TEST_F(ShouldInitializeKnownCountersAndCountEvents, TFixture)
    {
        InitCriticalEventsCounter(Root);
        CheckCounters(Root, 0);

        ReportEvents(1);
        CheckCounters(Root, 1);

        UpdateCriticalEventsCounters();
        CheckCounters(Root, 1);
    }

    // Check that an event reported before monitoring is retained at root init.
    Y_UNIT_TEST_F(ShouldKeepEarlyEventsUntilRootAttached, TFixture)
    {
        ReportEvents(2);
        UpdateCriticalEventsCounters();
        ReportEvents(1);

        // Publish all early counts before returning, without an updater tick.
        InitCriticalEventsCounter(Root);
        CheckCounters(Root, 3);

        ReportEvents(1);
        CheckCounters(Root, 4);
    }

    // Check that explicitly disabling the delay publishes early events at init.
    Y_UNIT_TEST_F(ShouldPublishImmediatelyWithZeroDelay, TFixture)
    {
        SetCriticalEventsInitialPublishDelay(TDuration::Zero());
        ReportEvents(1);

        InitCriticalEventsCounter(Root);
        CheckCounters(Root, 1);

        ReportEvents(1);
        CheckCounters(Root, 2);
    }

    // Check that ordinary updates publish once after the initial delay, then
    // keep cumulative counts and immediately count later reports.
    Y_UNIT_TEST_F(ShouldPublishInitialCountsAfterDelay, TFixture)
    {
        SetCriticalEventsInitialPublishDelay(TDuration::Seconds(15));
        InitCriticalEventsCounter(Root);
        ReportEvents(2);
        StartUpdater();

        // Start the delay on the first statistics update.
        AdvanceTime(TDuration::Seconds(1));
        CheckCounters(Root, 0);

        // Keep counts unpublished until the configured deadline.
        AdvanceTime(TDuration::Seconds(14));
        CheckCounters(Root, 0);

        // Publish on an ordinary update without a new report.
        AdvanceTime(TDuration::Seconds(2));
        CheckCounters(Root, 2);

        ReportEvents(1);
        CheckCounters(Root, 3);
        AdvanceTime(TDuration::Seconds(15));
        CheckCounters(Root, 3);
    }

    // Check that startup time before the first update does not shorten the
    // publication delay.
    Y_UNIT_TEST_F(ShouldMeasureDelayFromFirstStatsUpdate, TFixture)
    {
        SetCriticalEventsInitialPublishDelay(TDuration::Seconds(15));
        ReportEvents(1);
        UpdateCriticalEventsCounters();
        AdvanceTime(TDuration::Seconds(16));

        // Keep counts unpublished while startup continues without updates.
        InitCriticalEventsCounter(Root);
        AdvanceTime(TDuration::Seconds(16));
        CheckCounters(Root, 0);

        // Start a full delay even though root attachment was much earlier.
        StartUpdater();
        AdvanceTime(TDuration::Seconds(1));
        CheckCounters(Root, 0);
        AdvanceTime(TDuration::Seconds(14));
        CheckCounters(Root, 0);

        AdvanceTime(TDuration::Seconds(2));
        CheckCounters(Root, 1);
    }

    // Check that an empty initial buffer still switches to direct counting.
    Y_UNIT_TEST_F(ShouldFinishInitialDelayWithNoEarlyEvents, TFixture)
    {
        SetCriticalEventsInitialPublishDelay(TDuration::Seconds(15));
        InitCriticalEventsCounter(Root);
        StartUpdater();

        // Start the delay with no pending events.
        AdvanceTime(TDuration::Seconds(1));
        CheckCounters(Root, 0);

        AdvanceTime(TDuration::Seconds(14));
        CheckCounters(Root, 0);

        // Complete the delay before reporting the first event.
        AdvanceTime(TDuration::Seconds(2));
        CheckCounters(Root, 0);

        ReportEvents(1);
        CheckCounters(Root, 1);
    }

    // Check that multiple ordinary updaters add the initial counts only once.
    Y_UNIT_TEST_F(ShouldPublishCountsOnceWithMultipleUpdaters, TFixture)
    {
        SetCriticalEventsInitialPublishDelay(TDuration::Seconds(15));
        ReportEvents(2);
        InitCriticalEventsCounter(Root);
        StartUpdater();
        StartUpdater();

        AdvanceTime(TDuration::Seconds(1));
        CheckCounters(Root, 0);
        AdvanceTime(TDuration::Seconds(14));
        CheckCounters(Root, 0);
        AdvanceTime(TDuration::Seconds(2));
        CheckCounters(Root, 2);
        AdvanceTime(TDuration::Seconds(1));
        CheckCounters(Root, 2);

        ReportEvents(1);
        CheckCounters(Root, 3);
    }

    // Check that reinitialization resets counters and directs later reports to
    // the current root.
    Y_UNIT_TEST_F(ShouldResetCountersOnReinitialization, TFixture)
    {
        // Count an event before reinitializing the root.
        const auto sensor = GetCriticalEventForDynamicConfigError();
        InitCriticalEventsCounter(Root);
        const auto counter = Root->FindCounter(sensor);
        UNIT_ASSERT(counter);
        ReportCriticalEventWithoutLogging(sensor);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());

        // Reset counts when the same root is attached again.
        InitCriticalEventsCounter(Root);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());
        ReportCriticalEventWithoutLogging(sensor);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());

        // Reset an existing count in the replacement root.
        const auto replacementRoot = MakeIntrusive<TDynamicCounters>();
        const auto replacementCounter =
            replacementRoot->GetCounter(sensor, /*derivative=*/true);
        *replacementCounter = 5;
        InitCriticalEventsCounter(replacementRoot);
        UNIT_ASSERT_VALUES_EQUAL(0, replacementCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());

        // Keep the detached root unchanged when reporting new events.
        ReportCriticalEventWithoutLogging(sensor);
        UNIT_ASSERT_VALUES_EQUAL(1, replacementCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
    }

    // Check that reinitialization keeps pending events and the original
    // publication deadline, then preserves direct counting after publication.
    Y_UNIT_TEST_F(
        ShouldKeepPendingEventsAndDeadlineOnReinitialization,
        TFixture)
    {
        // Start the delay with an event reported before root initialization.
        const auto sensor = GetCriticalEventForDynamicConfigError();
        SetCriticalEventsInitialPublishDelay(TDuration::Seconds(15));
        ReportCriticalEventWithoutLogging(sensor);
        InitCriticalEventsCounter(Root);
        const auto counter = Root->FindCounter(sensor);
        UNIT_ASSERT(counter);
        StartUpdater();
        AdvanceTime(UpdateStatsInterval);
        AdvanceTime(TDuration::Seconds(14));
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());

        // Reuse the root and then attach a different root during the delay.
        ReportCriticalEventWithoutLogging(sensor);
        InitCriticalEventsCounter(Root);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());
        const auto replacementRoot = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(replacementRoot);
        const auto replacementCounter = replacementRoot->FindCounter(sensor);
        UNIT_ASSERT(replacementCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, replacementCounter->Val());

        // Publish after the original delay without restarting it.
        AdvanceTime(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(2, replacementCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());

        // Keep direct counting when reinitializing after publication.
        InitCriticalEventsCounter(replacementRoot);
        UNIT_ASSERT_VALUES_EQUAL(0, replacementCounter->Val());
        ReportCriticalEventWithoutLogging(sensor);
        UNIT_ASSERT_VALUES_EQUAL(1, replacementCounter->Val());
        AdvanceTime(TDuration::Seconds(16));
        UNIT_ASSERT_VALUES_EQUAL(1, replacementCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());

        // Keep direct counting when returning to the original root.
        InitCriticalEventsCounter(Root);
        ReportCriticalEventWithoutLogging(sensor);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, replacementCounter->Val());
    }

    // Check that reports concurrent with initial publication are counted once.
    Y_UNIT_TEST_F(ShouldCountConcurrentEventsDuringInitialPublication, TFixture)
    {
        SetCriticalEventsInitialPublishDelay(TDuration::Seconds(15));
        const auto sensor = GetCriticalEventForDynamicConfigError();
        ReportCriticalEventWithoutLogging(sensor);
        InitCriticalEventsCounter(Root);
        StartUpdater();
        AdvanceTime(TDuration::Seconds(1));
        AdvanceTime(TDuration::Seconds(14));
        CheckCounters(Root, 0);

        // Start producers together with the publication tick.
        constexpr ui32 ProducerCount = 4;
        constexpr ui32 EventsPerProducer = 1000;
        std::atomic<bool> start = false;
        TVector<std::thread> workers;
        for (ui32 i = 0; i != ProducerCount; ++i) {
            workers.emplace_back(
                [&]
                {
                    while (!start.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    for (ui32 j = 0; j != EventsPerProducer; ++j) {
                        ReportCriticalEventWithoutLogging(sensor);
                    }
                });
        }
        start.store(true, std::memory_order_release);
        AdvanceTime(TDuration::Seconds(2));
        for (auto& worker: workers) {
            worker.join();
        }

        // Check the early event and all producers after the transition.
        auto counter = Root->FindCounter(sensor);
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(
            1 + ProducerCount * EventsPerProducer,
            counter->Val());
        UpdateCriticalEventsCounters();
        UNIT_ASSERT_VALUES_EQUAL(
            1 + ProducerCount * EventsPerProducer,
            counter->Val());
    }
}

}   // namespace NCloud
