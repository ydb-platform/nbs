#include "critical_events.h"

#include "critical_events_init.h"
#include "critical_events_ut_helpers.h"

#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/stats_handler.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/logger/stream.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/vector.h>
#include <util/stream/null.h>
#include <util/stream/str.h>

#include <atomic>
#include <memory>
#include <thread>

#if defined(_unix_) && !defined(NDEBUG)
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#endif

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NMonitoring;

constexpr TStringBuf ProcessCriticalEventsComponent = "server";
constexpr TStringBuf VolumeCriticalEventsComponent = "critical_events";

////////////////////////////////////////////////////////////////////////////////

TIntrusivePtr<TDynamicCounters> FindNestedGroup(
    TDynamicCountersPtr root,
    std::initializer_list<std::pair<TString, TString>> path)
{
    auto group = root;
    for (const auto& [key, value]: path) {
        group = group->FindSubgroup(key, value);
        if (!group) {
            return nullptr;
        }
    }
    return group;
}

// Find the counter group for the volume's disk, cloud and folder IDs.
TIntrusivePtr<TDynamicCounters> FindVolumeGroup(
    TDynamicCountersPtr volumeCriticalEventsGroup,
    const TVolumeLabels& v)
{
    return FindNestedGroup(
        volumeCriticalEventsGroup,
        {{"volume", v.DiskId}, {"cloud", v.CloudId}, {"folder", v.FolderId}});
}

// Find a volume counter without creating it or its label groups.
TDynamicCounters::TCounterPtr FindVolumeCounter(
    const TDynamicCountersPtr& root,
    const TVolumeLabels& labels,
    const TString& sensor)
{
    const auto group = FindVolumeGroup(root, labels);
    return group ? group->FindCounter(sensor) : TDynamicCounters::TCounterPtr{};
}

TString GetTestVolumeSensorName()
{
    return GetVolumeCriticalEventForBlockDigestMismatchInBlob();
}

TString GetTestAppSensorName()
{
    return GetAppCriticalEventForBlockDigestMismatchInBlob();
}

TVolumeLabels GetTestVolumeLabels()
{
    return {.DiskId = "disk-1", .CloudId = "cloud-1", .FolderId = "folder-1"};
}

// Check that repeated initialization keeps counts for the same root and
// discards unpublished events for a new root.
template <typename TInitFn, typename TReportFn, typename TFindCounterFn>
void CheckCounterReinitialization(
    const TString& sensor,
    bool counterCreatedAtInit,
    const TInitFn& initFn,
    const TReportFn& reportFn,
    const TFindCounterFn& findCounterFn)
{
    auto root = MakeIntrusive<TDynamicCounters>();
    auto handler = CreateCriticalEventsStatsHandler();

    // Check whether initialization creates the counter with value zero.
    initFn(root);
    auto counter = findCounterFn(root);
    UNIT_ASSERT_VALUES_EQUAL_C(counterCreatedAtInit, !!counter, sensor);
    if (counter) {
        UNIT_ASSERT_VALUES_EQUAL_C(0, counter->Val(), sensor);
    }

    // Publish counts before calling initialization again.
    reportFn();
    reportFn();
    handler->UpdateStats(true);
    counter = findCounterFn(root);
    UNIT_ASSERT_C(counter, sensor);
    UNIT_ASSERT_C(!counter->ForDerivative(), sensor);
    UNIT_ASSERT_VALUES_EQUAL_C(2, counter->Val(), sensor);

    // Keep the counter value and unpublished events when reusing the same root.
    reportFn();
    initFn(root);
    UNIT_ASSERT_VALUES_EQUAL_C(2, counter->Val(), sensor);
    handler->UpdateStats(true);
    UNIT_ASSERT_VALUES_EQUAL_C(1, counter->Val(), sensor);

    // Discard unpublished events for a new root and keep the old counter value.
    reportFn();
    reportFn();
    auto newRoot = MakeIntrusive<TDynamicCounters>();
    initFn(newRoot);
    handler->UpdateStats(true);
    auto newCounter = findCounterFn(newRoot);
    UNIT_ASSERT_VALUES_EQUAL_C(counterCreatedAtInit, !!newCounter, sensor);
    if (newCounter) {
        UNIT_ASSERT_VALUES_EQUAL_C(0, newCounter->Val(), sensor);
    }
    UNIT_ASSERT_VALUES_EQUAL_C(1, counter->Val(), sensor);

    // Count only events reported after the new root was attached.
    reportFn();
    reportFn();
    handler->UpdateStats(true);
    newCounter = findCounterFn(newRoot);
    UNIT_ASSERT_C(newCounter, sensor);
    UNIT_ASSERT_C(!newCounter->ForDerivative(), sensor);
    UNIT_ASSERT_VALUES_EQUAL_C(2, newCounter->Val(), sensor);
    UNIT_ASSERT_VALUES_EQUAL_C(1, counter->Val(), sensor);
}

// Check that reports are counted exactly once during concurrent publication.
template <typename TReportFn, typename TReadCountFn>
void CheckConcurrentEventCounts(
    const TReportFn& reportFn,
    const TReadCountFn& readCountFn)
{
    // Discard event logs to avoid thousands of messages in stderr.
    TNullOutput log;
    Y_DEFER
    {
        SetCriticalEventsLog(TLog());
    };
    SetCriticalEventsLog(TLog(MakeHolder<TStreamLogBackend>(&log)));

    constexpr ui32 ProducerCount = 4;
    constexpr ui32 EventsPerProducer = 1000;
    auto handler = CreateCriticalEventsStatsHandler();
    std::atomic<ui32> remaining{ProducerCount};
    TVector<std::thread> workers;

    // Report events from several threads while publishing their counts.
    for (ui32 i = 0; i != ProducerCount; ++i) {
        workers.emplace_back(
            [&]
            {
                for (ui32 j = 0; j != EventsPerProducer; ++j) {
                    reportFn();
                }
                --remaining;
            });
    }
    ui64 published = 0;
    while (remaining.load()) {
        handler->UpdateStats(true);
        published += readCountFn();
        std::this_thread::yield();
    }

    // Publish remaining events after all reporting threads finish.
    for (auto& worker: workers) {
        worker.join();
    }
    handler->UpdateStats(true);
    published += readCountFn();
    UNIT_ASSERT_VALUES_EQUAL(ProducerCount * EventsPerProducer, published);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TProcessCriticalEventsTest)
{
    void CheckProcessEventsPerInterval(
        const TString& sensorName,
        TString (*reportFn)(const TString&))
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto counters = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        auto handler = CreateCriticalEventsStatsHandler();
        auto counter = counters->FindCounter(sensorName);
        UNIT_ASSERT_C(counter, sensorName);
        UNIT_ASSERT(!counter->ForDerivative());

        // Keep reported events unpublished until UpdateStats(true).
        reportFn("first event");
        reportFn("second event");
        handler->UpdateStats(false);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());

        // Keep the published value while new events await the next publication.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(2, counter->Val());
        reportFn("next interval");
        handler->UpdateStats(false);
        UNIT_ASSERT_VALUES_EQUAL(2, counter->Val());

        // Publish new events, then zero when there are no new events.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());
    }

    // Check counter updates at publication and zero counts without new events.
    Y_UNIT_TEST(ShouldPublishEventsPerInterval)
    {
        CheckProcessEventsPerInterval(
            GetCriticalEventForRdmaError(),
            ReportRdmaError);
        CheckProcessEventsPerInterval(
            GetCriticalEventForGetConfigsFromCmsYamlParseError(),
            ReportGetConfigsFromCmsYamlParseError);
    }

    void CheckEarlyProcessEvents(
        const TString& sensorName,
        TString (*reportFn)(const TString&))
    {
        TStringStream log;

        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        SetCriticalEventsLog(TLog(MakeHolder<TStreamLogBackend>(&log)));

        auto handler = CreateCriticalEventsStatsHandler();

        // Log events immediately and retain counts until a root is attached.
        reportFn("first startup event");
        reportFn("second startup event");
        const auto message = reportFn("third startup event");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), "first startup event");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), "second startup event");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), message);
        const TString logged = log.Str();
        handler->UpdateStats(true);
        handler->UpdateStats(true);

        // Attach a root and publish all earlier events without logging again.
        auto counters = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        handler->UpdateStats(true);
        auto counter = counters->FindCounter(sensorName);
        UNIT_ASSERT_C(counter, sensorName);
        UNIT_ASSERT(!counter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(3, counter->Val());
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());

        // Publish zero without new reports or repeated logging.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());
    }

    // Check that events reported before root initialization are logged
    // immediately and published once.
    Y_UNIT_TEST(ShouldKeepEarlyEventsUntilRootAttached)
    {
        CheckEarlyProcessEvents(
            GetCriticalEventForGetConfigsFromCmsYamlParseError(),
            ReportGetConfigsFromCmsYamlParseError);
        CheckEarlyProcessEvents(
            GetCriticalEventForRdmaError(),
            ReportRdmaError);

        // Report the precondition event without aborting debug builds.
        CheckEarlyProcessEvents(
            "PreconditionFailed",
            [](const TString& message)
            {
                return ReportCriticalEvent(
                    "PreconditionFailed",
                    message,
                    /*verifyDebug=*/false);
            });
    }

    // Check separate counts for each sensor and zero for sensors with no
    // reports.
    Y_UNIT_TEST(ShouldKeepIndependentCounters)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(root);
        auto handler = CreateCriticalEventsStatsHandler();
        const TVector<std::pair<TString, ui64>> events = {
            {GetCriticalEventForRdmaError(), 2},
            {GetCriticalEventForGetConfigsFromCmsYamlParseError(), 1},
            {GetCriticalEventForBug(), 3},
            {"PreconditionFailed", 5},
            {GetCriticalEventForDiskAgentConfigMismatch(), 4},
            {GetCriticalEventForDiskAgentSessionCacheRestoreError(), 0}};

        // Count Impossible events without aborting debug builds.
        for (const auto& [sensor, count]: events) {
            for (ui64 i = 0; i != count; ++i) {
                ReportCriticalEventWithoutLogging(sensor);
            }
        }
        handler->UpdateStats(true);
        for (const auto& [sensor, count]: events) {
            auto counter = root->FindCounter(sensor);
            UNIT_ASSERT_C(counter, sensor);
            UNIT_ASSERT_C(!counter->ForDerivative(), sensor);
            UNIT_ASSERT_VALUES_EQUAL_C(count, counter->Val(), sensor);
        }

        // Count only new events and reset counters with no new reports to zero.
        ReportCriticalEventWithoutLogging(events.front().first);
        handler->UpdateStats(true);
        for (const auto& [sensor, count]: events) {
            auto counter = root->FindCounter(sensor);
            UNIT_ASSERT_C(counter, sensor);
            UNIT_ASSERT_VALUES_EQUAL_C(
                sensor == events.front().first ? 1 : 0,
                counter->Val(),
                sensor);
        }
    }

    // Check that repeated initialization keeps counts for the same root and
    // discards unpublished events for a new root.
    Y_UNIT_TEST(ShouldReinitializeCountersOnlyOnRootChange)
    {
        // Apply the same reinitialization checks to each process event family.
        for (const auto& sensor:
             {GetCriticalEventForRdmaError(),
              GetCriticalEventForBug(),
              GetCriticalEventForDiskAgentConfigMismatch()})
        {
            // Reset counters and unpublished events before checking the next
            // family.
            INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

            // Use ReportCriticalEventWithoutLogging() to count Impossible
            // events without aborting debug builds.
            CheckCounterReinitialization(
                sensor,
                /*counterCreatedAtInit=*/true,
                /*initFn=*/
                [](const TDynamicCountersPtr& root)
                { InitCriticalEventsCounter(root); },
                /*reportFn=*/[&] { ReportCriticalEventWithoutLogging(sensor); },
                /*findCounterFn=*/
                [&](const TDynamicCountersPtr& root)
                { return root->FindCounter(sensor); });
        }
    }

    // Check that replacing one root preserves the other group's published and
    // unpublished counts.
    Y_UNIT_TEST(ShouldPreserveOtherGroupOnRootReplacement)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        auto processRoot = MakeIntrusive<TDynamicCounters>();
        auto volumeRoot = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(processRoot);
        InitVolumeCriticalEventsCounter(volumeRoot);
        const auto labels = GetTestVolumeLabels();
        auto handler = CreateCriticalEventsStatsHandler();

        // Publish Process and Volume counts, then report more events.
        ReportRdmaError("published process event");
        ReportRdmaError("published process event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        handler->UpdateStats(true);
        auto oldProcessCounter =
            processRoot->FindCounter(GetCriticalEventForRdmaError());
        UNIT_ASSERT(oldProcessCounter);
        auto volumeCounter =
            FindVolumeCounter(volumeRoot, labels, GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter);
        UNIT_ASSERT_VALUES_EQUAL(2, oldProcessCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, volumeCounter->Val());
        ReportRdmaError("pending process event");
        ReportBlockDigestMismatchInBlob(labels, "pending volume event");
        ReportBlockDigestMismatchInBlob(labels, "pending volume event");

        // Replace the Process root and keep the existing Volume counter and
        // value.
        auto newProcessRoot = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(newProcessRoot);
        auto processCounter =
            newProcessRoot->FindCounter(GetCriticalEventForRdmaError());
        UNIT_ASSERT(processCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, processCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, volumeCounter->Val());
        UNIT_ASSERT(
            FindVolumeCounter(volumeRoot, labels, GetTestVolumeSensorName()) ==
            volumeCounter);

        // Publish Volume events and discard Process events reported before
        // replacement.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, processCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, volumeCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, oldProcessCounter->Val());

        // Count new events in the new Process root and the original Volume
        // root.
        ReportRdmaError("new process event");
        ReportBlockDigestMismatchInBlob(labels, "new volume event");
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, processCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(2, oldProcessCounter->Val());
    }

    // Check that reports are counted exactly once during concurrent
    // publication.
    Y_UNIT_TEST(ShouldCountConcurrentEventsExactlyOnce)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(root);
        const auto sensor =
            GetCriticalEventForGetConfigsFromCmsYamlParseError();
        auto counter = root->FindCounter(sensor);
        UNIT_ASSERT(counter);

        CheckConcurrentEventCounts(
            /*reportFn=*/[&] { ReportCriticalEventWithoutLogging(sensor); },
            /*readCountFn=*/[&] { return counter->Val(); });
    }

#ifdef NDEBUG

    // Check counter updates at publication and zero counts without new events.
    Y_UNIT_TEST(ShouldPublishAppImpossibleEventsPerInterval)
    {
        CheckProcessEventsPerInterval(GetCriticalEventForBug(), ReportBug);
        CheckProcessEventsPerInterval(
            GetImpossibleEventForUnexpectedEvent(),
            ReportUnexpectedEvent);
    }

    // Check that events reported before root initialization are logged
    // immediately and published once.
    Y_UNIT_TEST(ShouldKeepEarlyAppImpossibleEvents)
    {
        CheckEarlyProcessEvents(GetCriticalEventForBug(), ReportBug);
        CheckEarlyProcessEvents(
            GetImpossibleEventForUnexpectedEvent(),
            ReportUnexpectedEvent);
    }

#endif

    // Check counter updates at publication and zero counts without new events.
    Y_UNIT_TEST(ShouldPublishDiskAgentCriticalEventsPerInterval)
    {
        CheckProcessEventsPerInterval(
            GetCriticalEventForDiskAgentConfigMismatch(),
            ReportDiskAgentConfigMismatch);
        CheckProcessEventsPerInterval(
            GetCriticalEventForDiskAgentSessionCacheRestoreError(),
            ReportDiskAgentSessionCacheRestoreError);
    }

    // Check that events reported before root initialization are logged
    // immediately and published once.
    Y_UNIT_TEST(ShouldKeepEarlyDiskAgentCriticalEvents)
    {
        CheckEarlyProcessEvents(
            GetCriticalEventForDiskAgentConfigMismatch(),
            ReportDiskAgentConfigMismatch);
        CheckEarlyProcessEvents(
            GetCriticalEventForDiskAgentSessionCacheRestoreError(),
            ReportDiskAgentSessionCacheRestoreError);
    }

    // Check default RATE counters without Blockstore-specific initialization.
    Y_UNIT_TEST(ShouldUseRateCountersWithoutBlockstoreInitialization)
    {
        Y_DEFER
        {
            ResetCriticalEventsReporting();
        };
        ResetCriticalEventsReporting();
        auto root = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(root);
        auto handler = CreateCriticalEventsStatsHandler();

        // Check immediate RATE counting without Process reporting
        // initialization.
        for (const auto& sensor:
             {GetCriticalEventForRdmaError(),
              GetCriticalEventForGetConfigsFromCmsYamlParseError(),
              GetCriticalEventForBug(),
              GetCriticalEventForDiskAgentConfigMismatch(),
              TString("PreconditionFailed")})
        {
            auto counter = root->FindCounter(sensor);
            UNIT_ASSERT_C(counter, sensor);
            UNIT_ASSERT_C(counter->ForDerivative(), sensor);
            ReportCriticalEventWithoutLogging(sensor);
            UNIT_ASSERT_VALUES_EQUAL_C(1, counter->Val(), sensor);
            handler->UpdateStats(true);
            UNIT_ASSERT_VALUES_EQUAL_C(1, counter->Val(), sensor);
        }
    }

    // Check that RATE counters increment immediately and ignore publications.
    Y_UNIT_TEST(ShouldPreserveStorageRateReporting)
    {
        Y_DEFER
        {
            ResetCriticalEventsReporting();
        };
        ResetCriticalEventsReporting();

        auto counters = MakeIntrusive<TDynamicCounters>();

        NCloud::InitCriticalEventsCounter(counters, /*derivative=*/true);

        // Check immediate counting through the shared storage reporters.
        for (const auto& sensor:
             {GetCriticalEventForGetConfigsFromCmsYamlParseError(),
              GetImpossibleEventForUnexpectedEvent()})
        {
            ReportCriticalEventWithoutLogging(sensor);
            auto counter = counters->FindCounter(sensor);
            UNIT_ASSERT_C(counter, sensor);
            UNIT_ASSERT(counter->ForDerivative());
            UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
            CreateCriticalEventsStatsHandler()->UpdateStats(true);
            UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
        }
    }

    // Check that Process initialization leaves unrelated events as RATE
    // counters.
    Y_UNIT_TEST(ShouldUseRateCountersForUnrelatedEvents)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(root);
        const TString sensor = "OtherCriticalEvents/TestEvent";

        // Check immediate counting of events outside the supported families.
        ReportCriticalEventWithoutLogging(sensor);
        auto counter = root->FindCounter(sensor);
        UNIT_ASSERT(counter);
        UNIT_ASSERT(counter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
        CreateCriticalEventsStatsHandler()->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
    }

    template <typename TReportWithoutArgsFn>
    void CheckProcessReportOverloads(
        const TString& sensor,
        const TReportWithoutArgsFn& reportWithoutArgsFn,
        TString (*reportMessageFn)(const TString&),
        TString (*reportParamsFn)(const TCritEventParams&),
        TString (
            *reportMessageAndParamsFn)(const TString&, const TCritEventParams&))
    {
        TStringStream log;

        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        SetCriticalEventsLog(TLog(MakeHolder<TStreamLogBackend>(&log)));
        auto root = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(root);
        auto counter = root->FindCounter(sensor);
        UNIT_ASSERT_C(counter, sensor);
        const auto params = TCritEventParams{{"key", "test-param-value"}};

        // Call with no arguments, a message, parameters, and both a message and
        // parameters.
        reportWithoutArgsFn();
        const auto message = reportMessageFn("test message");
        const auto parameters = reportParamsFn(params);
        const auto combined = reportMessageAndParamsFn("test message", params);
        UNIT_ASSERT_STRING_CONTAINS(message, "test message");
        UNIT_ASSERT_STRING_CONTAINS(parameters, "test-param-value");
        UNIT_ASSERT_STRING_CONTAINS(combined, "test message");
        UNIT_ASSERT_STRING_CONTAINS(combined, "test-param-value");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), combined);
        UNIT_ASSERT_VALUES_EQUAL_C(0, counter->Val(), sensor);
        const TString logged = log.Str();

        // Publish the reports without logging them again.
        CreateCriticalEventsStatsHandler()->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL_C(4, counter->Val(), sensor);
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());
    }

    // Check that all report overloads format logs and count each call once.
    Y_UNIT_TEST(ShouldReportUsingAllOverloads)
    {
        CheckProcessReportOverloads(
            GetCriticalEventForRdmaError(),
            [] { return ReportRdmaError(); },
            ReportRdmaError,
            ReportRdmaError,
            ReportRdmaError);
        CheckProcessReportOverloads(
            GetCriticalEventForDiskAgentConfigMismatch(),
            [] { return ReportDiskAgentConfigMismatch(); },
            ReportDiskAgentConfigMismatch,
            ReportDiskAgentConfigMismatch,
            ReportDiskAgentConfigMismatch);
    }

#ifdef NDEBUG
    // Check that all report overloads format logs and count each call once.
    Y_UNIT_TEST(ShouldReportImpossibleEventsUsingAllOverloads)
    {
        CheckProcessReportOverloads(
            GetCriticalEventForBug(),
            [] { return ReportBug(); },
            ReportBug,
            ReportBug,
            ReportBug);
    }
#endif

    // Check logging and counting when a report includes both a message and
    // parameters.
    Y_UNIT_TEST(ShouldReportImpossibleEventsWithMessageAndParameters)
    {
        TStringStream log;

        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        SetCriticalEventsLog(TLog(MakeHolder<TStreamLogBackend>(&log)));
        auto root = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(root);
        auto counter = root->FindCounter(GetCriticalEventForBug());
        UNIT_ASSERT(counter);

        // Disable debug aborts while checking logging and counting.
        const auto abortGuard = DisableImpossibleEventsAbortForCurrentTest();
        const auto message = ReportBug(
            "test message",
            TCritEventParams{{"key", "test-param-value"}});
        UNIT_ASSERT_STRING_CONTAINS(message, "test message");
        UNIT_ASSERT_STRING_CONTAINS(message, "test-param-value");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), message);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());

        // Count the reported event at the next publication.
        CreateCriticalEventsStatsHandler()->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
    }

    // Check that reset detaches both roots and the logger, drops unpublished
    // events and restores reporting defaults.
    Y_UNIT_TEST(ShouldResetAllReportingState)
    {
        TStringStream log;

        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        SetCriticalEventsLog(TLog(MakeHolder<TStreamLogBackend>(&log)));
        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        const auto labels = GetTestVolumeLabels();
        auto oldProcessRoot = MakeIntrusive<TDynamicCounters>();
        auto oldVolumeRoot = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(oldProcessRoot);
        InitVolumeCriticalEventsCounter(oldVolumeRoot);
        auto handler = CreateCriticalEventsStatsHandler();

        // Publish Process and Volume counts, then report more events.
        ReportRdmaError("published process event");
        ReportRdmaError("published process event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        handler->UpdateStats(true);
        auto oldProcessCounter =
            oldProcessRoot->FindCounter(GetCriticalEventForRdmaError());
        UNIT_ASSERT(oldProcessCounter);
        auto oldVolumeCounter =
            FindVolumeCounter(oldVolumeRoot, labels, GetTestVolumeSensorName());
        UNIT_ASSERT(oldVolumeCounter);
        ReportRdmaError("pending process event");
        ReportBlockDigestMismatchInBlob(labels, "pending volume event");
        const TString logged = log.Str();

        // Reset reporting and check that the old counters and log no longer
        // change.
        ResetCriticalEventsReporting();
        ReportRdmaError("process event after reset");
        ReportBlockDigestMismatchInBlob(labels, "volume event after reset");
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(2, oldProcessCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, oldVolumeCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());

        // Check default RATE and APP_ONLY reporting after attaching new roots.
        auto processRoot = MakeIntrusive<TDynamicCounters>();
        auto volumeRoot = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(processRoot);
        InitVolumeCriticalEventsCounter(volumeRoot);
        auto processCounter =
            processRoot->FindCounter(GetCriticalEventForRdmaError());
        UNIT_ASSERT(processCounter);
        UNIT_ASSERT(processCounter->ForDerivative());
        ReportRdmaError("new process event");
        ReportBlockDigestMismatchInBlob(labels, "new volume event");
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, processCounter->Val());
        auto appCounter = processRoot->FindCounter(GetTestAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, appCounter->Val());
        UNIT_ASSERT(!FindVolumeGroup(volumeRoot, labels));
        UNIT_ASSERT_VALUES_EQUAL(2, oldProcessCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, oldVolumeCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());
    }

    // Check that publishing one root keeps events whose root is not yet
    // attached.
    Y_UNIT_TEST(ShouldKeepPendingEventsWhileOtherRootIsReady)
    {
        for (bool processFirst: {true, false}) {
            INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

            InitVolumeCriticalEventsReportingMode(NProto::ALL);
            auto processRoot = MakeIntrusive<TDynamicCounters>();
            auto volumeRoot = MakeIntrusive<TDynamicCounters>();
            const auto labels = GetTestVolumeLabels();
            auto handler = CreateCriticalEventsStatsHandler();

            // Report Process and Volume events before attaching either counter
            // root.
            ReportRdmaError("early process event");
            ReportRdmaError("early process event");
            ReportBlockDigestMismatchInBlob(labels, "early volume event");
            ReportBlockDigestMismatchInBlob(labels, "early volume event");
            ReportBlockDigestMismatchInBlob(labels, "early volume event");
            if (processFirst) {
                InitCriticalEventsCounter(processRoot);
            } else {
                InitVolumeCriticalEventsCounter(volumeRoot);
            }
            handler->UpdateStats(true);

            // Publish the attached root and keep events for the root that is
            // not attached.
            if (processFirst) {
                auto counter =
                    processRoot->FindCounter(GetCriticalEventForRdmaError());
                UNIT_ASSERT(counter);
                UNIT_ASSERT_VALUES_EQUAL(2, counter->Val());
                UNIT_ASSERT(!FindVolumeGroup(volumeRoot, labels));
                ReportBlockDigestMismatchInBlob(labels, "next volume event");
                InitVolumeCriticalEventsCounter(volumeRoot);
            } else {
                auto counter = FindVolumeCounter(
                    volumeRoot,
                    labels,
                    GetTestVolumeSensorName());
                UNIT_ASSERT(counter);
                UNIT_ASSERT_VALUES_EQUAL(3, counter->Val());
                UNIT_ASSERT(
                    !processRoot->FindCounter(GetCriticalEventForRdmaError()));
                ReportRdmaError("next process event");
                InitCriticalEventsCounter(processRoot);
            }
            handler->UpdateStats(true);

            // Attach the second root and publish all events retained for it.
            auto processCounter =
                processRoot->FindCounter(GetCriticalEventForRdmaError());
            UNIT_ASSERT(processCounter);
            auto volumeCounter = FindVolumeCounter(
                volumeRoot,
                labels,
                GetTestVolumeSensorName());
            UNIT_ASSERT(volumeCounter);
            UNIT_ASSERT_VALUES_EQUAL(
                processFirst ? 0 : 3,
                processCounter->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                processFirst ? 4 : 0,
                volumeCounter->Val());
        }
    }

    Y_UNIT_TEST(ShouldDisableImpossibleEventCrashesOnlyWithinTestScope)
    {
        auto counters = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(counters);
        {
            const auto outerAbortGuard =
                DisableImpossibleEventsAbortForCurrentTest();
            {
                const auto abortGuard =
                    DisableImpossibleEventsAbortForCurrentTest();

                const auto message = ReportBug(
                    "Expected impossible event",
                    {{"test", "expected"}});
                UNIT_ASSERT_STRING_CONTAINS(message, GetCriticalEventForBug());
                UNIT_ASSERT_STRING_CONTAINS(
                    message,
                    "Expected impossible event");
                UNIT_ASSERT_VALUES_EQUAL(
                    1,
                    counters->GetCounter(GetCriticalEventForBug(), true)
                        ->Val());
            }

            ReportBug(
                "Expected event after nested guard",
                {{"test", "expected"}});
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                counters->GetCounter(GetCriticalEventForBug(), true)->Val());
        }
    }

    Y_UNIT_TEST(ShouldKeepAbortsDisabledUntilLastGuardIsDestroyed)
    {
        auto counters = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(counters);

        auto firstGuard = std::unique_ptr<TImpossibleEventsAbortGuard>(
            new TImpossibleEventsAbortGuard(
                DisableImpossibleEventsAbortForCurrentTest()));
        const auto secondGuard = DisableImpossibleEventsAbortForCurrentTest();

        firstGuard.reset();
        ReportBug("Expected event while second guard is active");
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            counters->GetCounter(GetCriticalEventForBug(), true)->Val());
    }

#if defined(_unix_) && !defined(NDEBUG)
    Y_UNIT_TEST(ShouldAbortOnImpossibleEventWithMessageAndParams)
    {
        const pid_t child = fork();
        UNIT_ASSERT(child >= 0);
        if (!child) {
            const rlimit coreLimit = {0, 0};
            if (setrlimit(RLIMIT_CORE, &coreLimit) != 0) {
                _exit(1);
            }
            std::signal(SIGABRT, SIG_DFL);
            {
                const auto abortGuard =
                    DisableImpossibleEventsAbortForCurrentTest();
                ReportBug("Expected impossible event", {{"test", "expected"}});
            }
            ReportBug("Impossible event", {{"key", "value"}});
            _exit(0);
        }

        int status = 0;
        pid_t waited;
        do {
            waited = waitpid(child, &status, 0);
        } while (waited == -1 && errno == EINTR);
        UNIT_ASSERT_VALUES_EQUAL(child, waited);
        UNIT_ASSERT(WIFSIGNALED(status));
        UNIT_ASSERT_VALUES_EQUAL(SIGABRT, WTERMSIG(status));
    }
#endif
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeCriticalEventsTest)
{
    // Check counter updates at publication and zero counts without new events.
    Y_UNIT_TEST(ShouldPublishEventsPerInterval)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        auto root = MakeIntrusive<TDynamicCounters>();
        InitVolumeCriticalEventsCounter(root);
        const auto labels = GetTestVolumeLabels();
        auto handler = CreateCriticalEventsStatsHandler();

        // Keep events unpublished and create no counter before
        // UpdateStats(true).
        ReportBlockDigestMismatchInBlob(labels, "first event");
        ReportBlockDigestMismatchInBlob(labels, "second event");
        handler->UpdateStats(false);
        UNIT_ASSERT(
            !FindVolumeCounter(root, labels, GetTestVolumeSensorName()));

        // Keep the published counter value while new events remain unpublished.
        handler->UpdateStats(true);
        auto counter =
            FindVolumeCounter(root, labels, GetTestVolumeSensorName());
        UNIT_ASSERT(counter);
        UNIT_ASSERT(!counter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(2, counter->Val());
        ReportBlockDigestMismatchInBlob(labels, "next interval");
        UNIT_ASSERT_VALUES_EQUAL(2, counter->Val());
        handler->UpdateStats(false);
        UNIT_ASSERT_VALUES_EQUAL(2, counter->Val());

        // Publish new events, then zero when there are no new events.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());
    }

    // Check that events reported before root initialization are logged
    // immediately and published once.
    Y_UNIT_TEST(ShouldKeepEarlyEventsUntilRootAttached)
    {
        TStringStream log;

        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        SetCriticalEventsLog(TLog(MakeHolder<TStreamLogBackend>(&log)));
        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        const auto labels = GetTestVolumeLabels();
        auto handler = CreateCriticalEventsStatsHandler();

        // Log events immediately and retain counts until a root is attached.
        ReportBlockDigestMismatchInBlob(labels, "first startup event");
        ReportBlockDigestMismatchInBlob(labels, "second startup event");
        const auto message =
            ReportBlockDigestMismatchInBlob(labels, "third startup event");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), "first startup event");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), "second startup event");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), message);
        const TString logged = log.Str();
        handler->UpdateStats(true);
        handler->UpdateStats(true);

        // Attach a root and publish all earlier events without logging again.
        auto root = MakeIntrusive<TDynamicCounters>();
        InitVolumeCriticalEventsCounter(root);
        UNIT_ASSERT(
            !FindVolumeCounter(root, labels, GetTestVolumeSensorName()));
        handler->UpdateStats(true);
        auto counter =
            FindVolumeCounter(root, labels, GetTestVolumeSensorName());
        UNIT_ASSERT(counter);
        UNIT_ASSERT(!counter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(3, counter->Val());
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());

        // Publish zero without new reports or repeated logging.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, counter->Val());
        UNIT_ASSERT_VALUES_EQUAL(logged, log.Str());
    }

    // Check separate counts for each sensor and create no counters for
    // unreported sensors.
    Y_UNIT_TEST(ShouldKeepIndependentCounters)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        auto root = MakeIntrusive<TDynamicCounters>();
        InitVolumeCriticalEventsCounter(root);
        const auto labels = GetTestVolumeLabels();
        auto handler = CreateCriticalEventsStatsHandler();

        // Publish different counts for different sensors on the same volume.
        ReportBlockDigestMismatchInBlob(labels, "digest event");
        ReportBlockDigestMismatchInBlob(labels, "digest event");
        ReportMigrationFailed(labels, "migration event");
        handler->UpdateStats(true);
        auto digest =
            FindVolumeCounter(root, labels, GetTestVolumeSensorName());
        auto migration = FindVolumeCounter(
            root,
            labels,
            GetVolumeCriticalEventForMigrationFailed());
        UNIT_ASSERT(digest);
        UNIT_ASSERT(migration);
        UNIT_ASSERT_VALUES_EQUAL(2, digest->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, migration->Val());
        UNIT_ASSERT(!FindVolumeCounter(
            root,
            labels,
            GetVolumeCriticalEventForOverlappingRequestsDetected()));

        // Reset sensors with no new reports to zero and count new reports
        // separately.
        ReportMigrationFailed(labels, "next migration event");
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, digest->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, migration->Val());
        UNIT_ASSERT(!FindVolumeCounter(
            root,
            labels,
            GetVolumeCriticalEventForOverlappingRequestsDetected()));
    }

    // Check that repeated initialization keeps counts for the same root and
    // discards unpublished events for a new root.
    Y_UNIT_TEST(ShouldReinitializeCountersOnlyOnRootChange)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        // Disable App reports to check per-volume counts separately.
        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        const TVolumeLabels labels{"disk", "cloud", "folder"};
        const auto sensor = GetTestVolumeSensorName();

        // Check counts after repeated initialization with the same and a new
        // root.
        CheckCounterReinitialization(
            sensor,
            /*counterCreatedAtInit=*/false,
            /*initFn=*/InitVolumeCriticalEventsCounter,
            /*reportFn=*/
            [&] { ReportBlockDigestMismatchInBlob(labels, "test event"); },
            /*findCounterFn=*/
            [&](const TDynamicCountersPtr& root)
            {
                const auto group = FindVolumeGroup(root, labels);
                return group ? group->FindCounter(sensor)
                             : TDynamicCounters::TCounterPtr{};
            });
    }

    // Check that replacing one root preserves the other group's published and
    // unpublished counts.
    Y_UNIT_TEST(ShouldPreserveOtherGroupOnRootReplacement)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        auto processRoot = MakeIntrusive<TDynamicCounters>();
        auto volumeRoot = MakeIntrusive<TDynamicCounters>();
        InitCriticalEventsCounter(processRoot);
        InitVolumeCriticalEventsCounter(volumeRoot);
        const auto labels = GetTestVolumeLabels();
        auto handler = CreateCriticalEventsStatsHandler();

        // Publish Process and Volume counts, then report more events.
        ReportRdmaError("published process event");
        ReportRdmaError("published process event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        ReportBlockDigestMismatchInBlob(labels, "published volume event");
        handler->UpdateStats(true);
        auto processCounter =
            processRoot->FindCounter(GetCriticalEventForRdmaError());
        UNIT_ASSERT(processCounter);
        auto oldVolumeCounter =
            FindVolumeCounter(volumeRoot, labels, GetTestVolumeSensorName());
        UNIT_ASSERT(oldVolumeCounter);
        UNIT_ASSERT_VALUES_EQUAL(2, processCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, oldVolumeCounter->Val());
        ReportRdmaError("pending process event");
        ReportBlockDigestMismatchInBlob(labels, "pending volume event");
        ReportBlockDigestMismatchInBlob(labels, "pending volume event");

        // Replace the Volume root and keep the existing Process counter and
        // value.
        auto newVolumeRoot = MakeIntrusive<TDynamicCounters>();
        InitVolumeCriticalEventsCounter(newVolumeRoot);
        UNIT_ASSERT(!FindVolumeCounter(
            newVolumeRoot,
            labels,
            GetTestVolumeSensorName()));
        UNIT_ASSERT_VALUES_EQUAL(2, processCounter->Val());
        UNIT_ASSERT(
            processRoot->FindCounter(GetCriticalEventForRdmaError()) ==
            processCounter);

        // Publish Process events and discard Volume events reported before
        // replacement.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, processCounter->Val());
        UNIT_ASSERT(!FindVolumeCounter(
            newVolumeRoot,
            labels,
            GetTestVolumeSensorName()));
        UNIT_ASSERT_VALUES_EQUAL(3, oldVolumeCounter->Val());

        // Count new events in the original Process root and the new Volume
        // root.
        ReportRdmaError("new process event");
        ReportBlockDigestMismatchInBlob(labels, "new volume event");
        handler->UpdateStats(true);
        auto volumeCounter =
            FindVolumeCounter(newVolumeRoot, labels, GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, processCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(3, oldVolumeCounter->Val());
    }

    // Check that reports are counted exactly once during concurrent
    // publication.
    Y_UNIT_TEST(ShouldCountConcurrentEventsExactlyOnce)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        auto root = MakeIntrusive<TDynamicCounters>();
        InitVolumeCriticalEventsCounter(root);
        const auto labels = GetTestVolumeLabels();

        CheckConcurrentEventCounts(
            /*reportFn=*/[&]
            { ReportBlockDigestMismatchInBlob(labels, "concurrent event"); },
            /*readCountFn=*/
            [&]
            {
                // Let UpdateStats(true) create the counter after the first
                // report.
                // Return zero until the counter exists.
                auto counter =
                    FindVolumeCounter(root, labels, GetTestVolumeSensorName());
                return counter ? counter->Val() : 0;
            });
        UNIT_ASSERT(FindVolumeCounter(root, labels, GetTestVolumeSensorName()));
    }

    // Check that initialization creates known counters at zero before any
    // report.
    Y_UNIT_TEST(
        ShouldCreateKnownCountersWhenRootIsAttachedInEveryVolumeReportingMode)
    {
        for (const auto mode:
             {NProto::APP_ONLY, NProto::ALL, NProto::VOLUME_ONLY})
        {
            INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

            InitVolumeCriticalEventsReportingMode(mode);
            auto root = MakeIntrusive<TDynamicCounters>();
            InitCriticalEventsCounter(root);

            // Check that initialization creates known counters at zero before
            // any report.
            for (const auto& sensor:
                 {GetCriticalEventForRdmaError(),
                  GetCriticalEventForGetConfigsFromCmsYamlParseError(),
                  GetCriticalEventForBug(),
                  GetImpossibleEventForUnexpectedEvent(),
                  GetCriticalEventForDiskAgentConfigMismatch(),
                  TString("PreconditionFailed")})
            {
                auto counter = root->FindCounter(sensor);
                UNIT_ASSERT_C(counter, sensor);
                UNIT_ASSERT_C(!counter->ForDerivative(), sensor);
                UNIT_ASSERT_VALUES_EQUAL_C(0, counter->Val(), sensor);
            }
        }
    }

    void DoShouldEagerlyInitAppCriticalEventsCounters(
        NProto::EVolumeCriticalEventsReportingMode reportingMode,
        bool shouldInit)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(reportingMode);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        // Check initial counters before reporting any events.

        auto assertInitialized = [&](const TString& sensorName)
        {
            auto msg = Sprintf(
                "reportingMode=%s, sensor=%s",
                NProto::EVolumeCriticalEventsReportingMode_Name(reportingMode)
                    .c_str(),
                sensorName.c_str());

            auto counter = criticalEventsGroup->FindCounter(sensorName);
            if (shouldInit) {
                UNIT_ASSERT_C(counter, msg);
                UNIT_ASSERT_C(!counter->ForDerivative(), msg);
                UNIT_ASSERT_VALUES_EQUAL_C(0, counter->Val(), msg);
            } else {
                UNIT_ASSERT_C(!counter, msg);
            }
        };

#define ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED(name)                    \
    assertInitialized(GetAppCriticalEventFor##name());
        // ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED

        BLOCKSTORE_VOLUME_CRITICAL_EVENTS(
            ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED)

#undef ASSERT_APP_CRITICAL_EVENT_COUNTER_INITIALIZED
    }

    // Check that App counters are created unless the mode is VOLUME_ONLY.
    Y_UNIT_TEST(ShouldEagerlyInitAppCriticalEventsCounters)
    {
        DoShouldEagerlyInitAppCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::APP_ONLY,
            /*shouldInit=*/true);
        DoShouldEagerlyInitAppCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::ALL,
            /*shouldInit=*/true);
        DoShouldEagerlyInitAppCriticalEventsCounters(
            NProto::EVolumeCriticalEventsReportingMode::VOLUME_ONLY,
            /*shouldInit=*/false);
    }

    void DoShouldReportCriticalEventsAccordingToVolumeReportingMode(
        NProto::EVolumeCriticalEventsReportingMode volumeReportingMode,
        bool shouldReportApp,
        bool shouldReportVolume)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(volumeReportingMode);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v, "some msg");

        auto msg = Sprintf(
            "reportingMode=%s",
            NProto::EVolumeCriticalEventsReportingMode_Name(volumeReportingMode)
                .c_str());

        handler->UpdateStats(true);

        auto appCounter =
            criticalEventsGroup->FindCounter(GetTestAppSensorName());
        if (shouldReportApp) {
            UNIT_ASSERT_C(appCounter, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(1, appCounter->Val(), msg);
        } else {
            UNIT_ASSERT_C(!appCounter, msg);
        }

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        auto volumeCounter =
            volumeGroup ? volumeGroup->FindCounter(GetTestVolumeSensorName())
                        : nullptr;
        if (shouldReportVolume) {
            UNIT_ASSERT_C(volumeCounter, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(1, volumeCounter->Val(), msg);
        } else {
            UNIT_ASSERT_C(!volumeCounter, msg);
        }
    }

    // Check App or Volume reporting separately, and both in ALL mode.
    Y_UNIT_TEST(ShouldReportCriticalEventsAccordingToVolumeReportingMode)
    {
        DoShouldReportCriticalEventsAccordingToVolumeReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::APP_ONLY,
            /*shouldReportApp=*/true,
            /*shouldReportVolume=*/false);
        DoShouldReportCriticalEventsAccordingToVolumeReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL,
            /*shouldReportApp=*/true,
            /*shouldReportVolume=*/true);
        DoShouldReportCriticalEventsAccordingToVolumeReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::VOLUME_ONLY,
            /*shouldReportApp=*/false,
            /*shouldReportVolume=*/true);
    }

    // Check that one publication updates Process and Volume counters according
    // to the reporting mode.
    Y_UNIT_TEST(ShouldPublishProcessAndVolumeEventsTogether)
    {
        for (const auto mode:
             {NProto::APP_ONLY, NProto::ALL, NProto::VOLUME_ONLY})
        {
            INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

            InitVolumeCriticalEventsReportingMode(mode);

            auto app = MakeIntrusive<TDynamicCounters>();
            auto volume = MakeIntrusive<TDynamicCounters>();
            InitCriticalEventsCounter(app);
            InitVolumeCriticalEventsCounter(volume);

            // Report process and volume events before publishing their counts.
            ReportGetConfigsFromCmsYamlParseError("config event");
            ReportDiskAgentConfigMismatch("agent event");
            const TVolumeLabels labels{"disk", "cloud", "folder"};
            ReportBlockDigestMismatchInBlob(labels, "disk event");
            CreateCriticalEventsStatsHandler()->UpdateStats(true);

            // Check Process counts and the Volume event's counters enabled by
            // the mode.
            auto configCounter = app->FindCounter(
                GetCriticalEventForGetConfigsFromCmsYamlParseError());
            UNIT_ASSERT(configCounter);
            UNIT_ASSERT_VALUES_EQUAL(1, configCounter->Val());
            auto agent =
                app->FindCounter(GetCriticalEventForDiskAgentConfigMismatch());
            UNIT_ASSERT(agent);
            UNIT_ASSERT(!agent->ForDerivative());
            UNIT_ASSERT_VALUES_EQUAL(1, agent->Val());
            auto compatibility = app->FindCounter(GetTestAppSensorName());
            UNIT_ASSERT_VALUES_EQUAL(
                mode != NProto::VOLUME_ONLY,
                !!compatibility);
            if (compatibility) {
                UNIT_ASSERT(!compatibility->ForDerivative());
                UNIT_ASSERT_VALUES_EQUAL(1, compatibility->Val());
            }
            auto group = FindVolumeGroup(volume, labels);
            UNIT_ASSERT_VALUES_EQUAL(mode != NProto::APP_ONLY, !!group);
            if (group) {
                auto counter = group->FindCounter(GetTestVolumeSensorName());
                UNIT_ASSERT(counter);
                UNIT_ASSERT_VALUES_EQUAL(1, counter->Val());
            }
        }
    }

    // Check that one publication counts reported events in both App and
    // per-volume counters.
    Y_UNIT_TEST(ShouldEmitPerDiskCountersForVolumeCriticalEvents)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        auto ret1 = ReportBlockDigestMismatchInBlob(v, "some msg");

        ReportBlockDigestMismatchInBlob(v, "some msg");

        // Check that the returned log message includes all volume labels.
        UNIT_ASSERT_STRING_CONTAINS(ret1, "disk-1");
        UNIT_ASSERT_STRING_CONTAINS(ret1, "cloud-1");
        UNIT_ASSERT_STRING_CONTAINS(ret1, "folder-1");

        // Check that reporting does not create per-volume counters before
        // publication.
        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(
            !volumeGroup ||
            !volumeGroup->FindCounter(GetTestVolumeSensorName()));

        // Keep the App counter at zero until publication.
        auto appCounter =
            criticalEventsGroup->FindCounter(GetTestAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT(!appCounter->ForDerivative());

        UNIT_ASSERT_VALUES_EQUAL(0, appCounter->Val());

        // Publish the reported events in both App and per-volume counters.
        handler->UpdateStats(true);

        volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter =
            volumeGroup->FindCounter(GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter);
        UNIT_ASSERT(!volumeCounter->ForDerivative());

        UNIT_ASSERT_VALUES_EQUAL(2, volumeCounter->Val());

        // Check the same count in the per-host App counter.
        UNIT_ASSERT_VALUES_EQUAL(2, appCounter->Val());
    }

    // Check that publication creates counters only for reported volume events.
    Y_UNIT_TEST(ShouldNotCreateUnaffectedVolumeCriticalEventsMetricsOnPublish)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::VOLUME_ONLY);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v, "some msg");

        // Publish the reported event and create its counter.
        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter =
            volumeGroup->FindCounter(GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter);
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter->Val());

        // Check that unreported events have no counters.
        UNIT_ASSERT(!volumeGroup->FindCounter(
            GetVolumeCriticalEventForMigrationFailed()));
        UNIT_ASSERT(!volumeGroup->FindCounter(
            GetVolumeCriticalEventForMirroredDiskMajorityChecksumMismatch()));
        UNIT_ASSERT(!volumeGroup->FindCounter(
            GetVolumeCriticalEventForOverlappingRequestsDetected()));
    }

    // Check separate per-volume counts and their sum in the App counter for
    // each interval.
    Y_UNIT_TEST(ShouldKeepDistinctCountersPerDisk)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TVolumeLabels v1{
            .DiskId = "disk-1",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        const TVolumeLabels v2{
            .DiskId = "disk-2",
            .CloudId = "cloud-1",
            .FolderId = "folder-1"};

        ReportBlockDigestMismatchInBlob(v1, "some msg 1");
        ReportBlockDigestMismatchInBlob(v1, "some msg 1");
        ReportBlockDigestMismatchInBlob(v2, "some msg 2");

        auto appCounter =
            criticalEventsGroup->FindCounter(GetTestAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT(!appCounter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(0, appCounter->Val());
        handler->UpdateStats(true);

        auto volumeGroup1 = FindVolumeGroup(volumeCriticalEventsGroup, v1);
        UNIT_ASSERT(volumeGroup1);
        auto volumeCounter1 =
            volumeGroup1->FindCounter(GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter1);
        UNIT_ASSERT_VALUES_EQUAL(2, volumeCounter1->Val());

        auto volumeGroup2 = FindVolumeGroup(volumeCriticalEventsGroup, v2);
        UNIT_ASSERT(volumeGroup2);
        auto volumeCounter2 =
            volumeGroup2->FindCounter(GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter2);
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter2->Val());

        // Check that the App counter contains the sum across volumes.
        UNIT_ASSERT_VALUES_EQUAL(3, appCounter->Val());

        // Sum only new events and set counters with no new reports to zero.
        ReportBlockDigestMismatchInBlob(v2, "next disk event");
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, volumeCounter1->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, volumeCounter2->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, appCounter->Val());
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(0, volumeCounter1->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, volumeCounter2->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, appCounter->Val());
    }

    // Check that changing a cloud or folder ID creates a separate counter.
    Y_UNIT_TEST(ShouldKeepCountersForDifferentVolumeLabelsSeparate)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        InitVolumeCriticalEventsReportingMode(NProto::VOLUME_ONLY);
        auto root = MakeIntrusive<TDynamicCounters>();
        InitVolumeCriticalEventsCounter(root);
        const TVector<TVolumeLabels> labels = {
            {"disk-1", "cloud-1", "folder-1"},
            {"disk-1", "cloud-2", "folder-1"},
            {"disk-1", "cloud-1", "folder-2"}};

        // Check separate counts for each combination of volume labels.
        for (size_t i = 0; i != labels.size(); ++i) {
            for (size_t j = 0; j <= i; ++j) {
                ReportBlockDigestMismatchInBlob(labels[i], "labelled event");
            }
        }
        CreateCriticalEventsStatsHandler()->UpdateStats(true);
        for (size_t i = 0; i != labels.size(); ++i) {
            auto counter =
                FindVolumeCounter(root, labels[i], GetTestVolumeSensorName());
            UNIT_ASSERT(counter);
            UNIT_ASSERT_VALUES_EQUAL(i + 1, counter->Val());
        }
    }

#ifdef NDEBUG

    // Check that missing volume labels report a bug without creating per-volume
    // counters.
    Y_UNIT_TEST(ShouldGracefullyReportNullVolumeLabels)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        auto bugCounter =
            criticalEventsGroup->FindCounter(GetCriticalEventForBug());
        UNIT_ASSERT(bugCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, bugCounter->Val());

        const TVolumeLabelsConstPtr volumeLabels;
        const auto logMessage =
            ReportBlockDigestMismatchInBlob(volumeLabels, "some msg");

        UNIT_ASSERT_VALUES_EQUAL(0, bugCounter->Val());

        auto appCounter =
            criticalEventsGroup->FindCounter(GetTestAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, appCounter->Val());

        UNIT_ASSERT_STRING_CONTAINS(logMessage, "disk:<nullptr>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "cloud:<empty>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "folder:<empty>");

        // Publish Bug and App counts without creating counters for invalid
        // labels.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, bugCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, appCounter->Val());

        // Check that an empty disk ID creates no per-volume counters.
        UNIT_ASSERT(volumeCriticalEventsGroup->ReadSnapshot().empty());
    }

    // Check that an empty disk ID reports a bug without creating per-volume
    // counters.
    Y_UNIT_TEST(ShouldGracefullyReportEmptyDiskId)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        auto bugCounter =
            criticalEventsGroup->FindCounter(GetCriticalEventForBug());
        UNIT_ASSERT(bugCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, bugCounter->Val());

        const TVolumeLabels volumeLabels;
        const auto logMessage =
            ReportBlockDigestMismatchInBlob(volumeLabels, "some msg");

        UNIT_ASSERT_VALUES_EQUAL(0, bugCounter->Val());

        auto appCounter =
            criticalEventsGroup->FindCounter(GetTestAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, appCounter->Val());

        UNIT_ASSERT_STRING_CONTAINS(logMessage, "disk:<empty>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "cloud:<empty>");
        UNIT_ASSERT_STRING_CONTAINS(logMessage, "folder:<empty>");

        // Publish Bug and App counts without creating counters for invalid
        // labels.
        handler->UpdateStats(true);
        UNIT_ASSERT_VALUES_EQUAL(1, bugCounter->Val());
        UNIT_ASSERT_VALUES_EQUAL(1, appCounter->Val());

        // Check that an empty disk ID creates no per-volume counters.
        UNIT_ASSERT(volumeCriticalEventsGroup->ReadSnapshot().empty());
    }

#endif

    // Check that all report overloads count one event in both App and
    // per-volume counters.
    Y_UNIT_TEST(ShouldReportUsingAllOverloads)
    {
        INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST();

        auto root = MakeIntrusive<TDynamicCounters>();
        auto criticalEventsGroup = root->GetSubgroup(
            "component",
            ProcessCriticalEventsComponent.data());
        auto volumeCriticalEventsGroup = root->GetSubgroup(
            "component",
            VolumeCriticalEventsComponent.data());

        InitVolumeCriticalEventsReportingMode(
            NProto::EVolumeCriticalEventsReportingMode::ALL);
        InitCriticalEventsCounter(criticalEventsGroup);
        InitVolumeCriticalEventsCounter(volumeCriticalEventsGroup);

        auto handler = CreateCriticalEventsStatsHandler();

        const TString diskId = "disk-1";
        const TString cloudId = "cloud-1";
        const TString folderId = "folder-1";

        const TString msg = "some msg";
        const auto params = TCritEventParams{{"a", "1"}, {"b", "2"}};

        // Report...(TString, TString, TString, ...)
        {
            ReportBlockDigestMismatchInBlob(diskId, cloudId, folderId);
            ReportBlockDigestMismatchInBlob(diskId, cloudId, folderId, msg);
            ReportBlockDigestMismatchInBlob(diskId, cloudId, folderId, params);
            ReportBlockDigestMismatchInBlob(
                diskId,
                cloudId,
                folderId,
                msg,
                params);
        }

        // Report...(TVolumeLabels, ...)
        {
            const auto v = TVolumeLabels{
                .DiskId = diskId,
                .CloudId = cloudId,
                .FolderId = folderId};

            ReportBlockDigestMismatchInBlob(v);
            ReportBlockDigestMismatchInBlob(v, msg);
            ReportBlockDigestMismatchInBlob(v, params);
            ReportBlockDigestMismatchInBlob(v, msg, params);
        }

        // Report...(TVolumeLabelsConstPtr, ...)
        {
            const auto v = MakeVolumeLabels(diskId, cloudId, folderId);

            ReportBlockDigestMismatchInBlob(v);
            ReportBlockDigestMismatchInBlob(v, msg);
            ReportBlockDigestMismatchInBlob(v, params);
            ReportBlockDigestMismatchInBlob(v, msg, params);
        }

        const auto v = TVolumeLabels{
            .DiskId = diskId,
            .CloudId = cloudId,
            .FolderId = folderId};

        // Keep the App counter at zero until publication.
        auto appCounter =
            criticalEventsGroup->FindCounter(GetTestAppSensorName());
        UNIT_ASSERT(appCounter);
        UNIT_ASSERT_VALUES_EQUAL(0, appCounter->Val());

        handler->UpdateStats(true);

        auto volumeGroup = FindVolumeGroup(volumeCriticalEventsGroup, v);
        UNIT_ASSERT(volumeGroup);
        auto volumeCounter =
            volumeGroup->FindCounter(GetTestVolumeSensorName());
        UNIT_ASSERT(volumeCounter);

        UNIT_ASSERT_VALUES_EQUAL(12, volumeCounter->Val());

        // Check that App and per-volume counters contain the same total.
        UNIT_ASSERT_VALUES_EQUAL(12, appCounter->Val());
    }
}

}   // namespace NCloud::NBlockStore
