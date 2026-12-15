#include "critical_events.h"

#include "logging.h"
#include "public.h"

#include "critical_events_ut_helpers.h"

#include <cloud/storage/core/libs/common/timer.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/yexception.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/system/guard.h>
#include <util/system/spinlock.h>

#include <optional>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

using namespace NMonitoring;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Process-wide RATE counters with startup event accumulation.
// Initialize known counters to zero when attaching the root.
// For a positive InitialPublishDelay, start the delay on the first statistics
// update after attaching the root. Publish accumulated counts once, on the
// first update at least InitialPublishDelay later. With zero delay, publish
// them during root initialization.
// Subsequent reports after initial publication increment counters immediately.
// Access all fields under Lock.
struct TCriticalEvents
{
    TAdaptiveLock Lock;
    // Monitoring tree owned by the module; null until counters are attached.
    TDynamicCountersPtr CountersRoot;
    // Event counts retained before initial publication, keyed by full event
    // name.
    THashMap<TString, i64> Unpublished;
    // Delay from the first statistics update after root attachment; zero
    // publishes during initialization.
    TDuration InitialPublishDelay;
    // First statistics update time after root attachment; unset until then.
    std::optional<TInstant> InitialTime;
    // Initial publication state; true until buffered counts have been added.
    bool InitialPublicationPending = true;
    // Clock used by publication checks; tests replace it before attaching
    // counters. Production time advances with CPU cycles.
    ITimerPtr Timer = CreateCpuCycleTimer();
};

TLog Log;

TCriticalEvents& GetCriticalEvents()
{
    static TCriticalEvents criticalEvents;
    return criticalEvents;
}

// Add pending counts and complete initial publication under the state lock.
void PublishInitialCriticalEvents(TCriticalEvents& criticalEvents)
{
    for (const auto& [sensor, count]: criticalEvents.Unpublished) {
        *criticalEvents.CountersRoot->GetCounter(sensor, /*derivative=*/true) +=
            count;
    }
    criticalEvents.Unpublished.clear();
    criticalEvents.InitialPublicationPending = false;
}

}  // namespace

////////////////////////////////////////////////////////////////////////////////

std::atomic<ui32> TImpossibleEventsAbortGuard::ActiveGuardCount{0};

TImpossibleEventsAbortGuard::TImpossibleEventsAbortGuard()
{
    ActiveGuardCount.fetch_add(1, std::memory_order_relaxed);
}

TImpossibleEventsAbortGuard::~TImpossibleEventsAbortGuard()
{
    ActiveGuardCount.fetch_sub(1, std::memory_order_relaxed);
}

TImpossibleEventsAbortGuard DisableImpossibleEventsAbortForCurrentTest()
{
    return TImpossibleEventsAbortGuard();
}

void SetCriticalEventsLog(TLog log)
{
    Log = std::move(log);
}

void SetCriticalEventsInitialPublishDelay(TDuration initialPublishDelay)
{
    auto& criticalEvents = GetCriticalEvents();
    with_lock (criticalEvents.Lock) {
        criticalEvents.InitialPublishDelay = initialPublishDelay;
    }
}

TDuration GetCriticalEventsInitialPublishDelay()
{
    auto& criticalEvents = GetCriticalEvents();
    with_lock (criticalEvents.Lock) {
        return criticalEvents.InitialPublishDelay;
    }
}

void InitCriticalEventsCounter(NMonitoring::TDynamicCountersPtr counters)
{
    auto& criticalEvents = GetCriticalEvents();
    TGuard<TAdaptiveLock> guard(criticalEvents.Lock);

    criticalEvents.CountersRoot = std::move(counters);

#define STORAGE_INIT_CRITICAL_EVENT_COUNTER(name)                              \
    *criticalEvents.CountersRoot->GetCounter(                                  \
        GetCriticalEventFor##name(),                                           \
        true) = 0;                                                             \
    // STORAGE_INIT_CRITICAL_EVENT_COUNTER

    STORAGE_CRITICAL_EVENTS(STORAGE_INIT_CRITICAL_EVENT_COUNTER)
#undef STORAGE_INIT_CRITICAL_EVENT_COUNTER

#define STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER(name)                            \
    *criticalEvents.CountersRoot->GetCounter(                                  \
        GetImpossibleEventFor##name(),                                         \
        true) = 0;                                                             \
    // STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER

    STORAGE_IMPOSSIBLE_EVENTS(STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER)
#undef STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER

    *criticalEvents.CountersRoot->GetCounter("PreconditionFailed", true) = 0;

    if (criticalEvents.InitialPublicationPending &&
        criticalEvents.InitialPublishDelay == TDuration::Zero())
    {
        PublishInitialCriticalEvents(criticalEvents);
    }
}

void UpdateCriticalEventsCounters()
{
    auto& criticalEvents = GetCriticalEvents();
    with_lock (criticalEvents.Lock) {
        if (!criticalEvents.InitialPublicationPending ||
            !criticalEvents.CountersRoot)
        {
            return;
        }

        // Keep the full delay after updates start, even if root init was early.
        const auto now = criticalEvents.Timer->Now();
        if (!criticalEvents.InitialTime) {
            criticalEvents.InitialTime = now;
            return;
        }

        if (now <
            *criticalEvents.InitialTime + criticalEvents.InitialPublishDelay)
        {
            return;
        }
        PublishInitialCriticalEvents(criticalEvents);
    }
}

TCriticalEventsReportingGuard::TCriticalEventsReportingGuard()
    : TCriticalEventsReportingGuard(CreateCpuCycleTimer())
{}

TCriticalEventsReportingGuard::TCriticalEventsReportingGuard(ITimerPtr timer)
{
    auto& criticalEvents = GetCriticalEvents();
    with_lock (criticalEvents.Lock) {
        criticalEvents.Timer = std::move(timer);
    }
}

TCriticalEventsReportingGuard::~TCriticalEventsReportingGuard()
{
    auto& criticalEvents = GetCriticalEvents();
    with_lock (criticalEvents.Lock) {
        criticalEvents.CountersRoot.Reset();
        criticalEvents.Unpublished.clear();
        criticalEvents.InitialPublishDelay = TDuration::Zero();
        criticalEvents.InitialTime.reset();
        criticalEvents.InitialPublicationPending = true;
        criticalEvents.Timer = CreateCpuCycleTimer();
        Log = TLog();
    }
}

TString GetCriticalEventFullName(const TString& name)
{
    return "AppCriticalEvents/" + name;
}

TString GetImpossibleEventFullName(const TString& name)
{
    return "AppImpossibleEvents/" + name;
}

TString ReportCriticalEvent(
    const TString& sensorName,
    const TString& message,
    bool verifyDebug)
{
    if (verifyDebug && TImpossibleEventsAbortGuard::ActiveGuardCount.load(
                           std::memory_order_relaxed) == 0)
    {
        Y_DEBUG_ABORT_UNLESS(
            false,
            "sensorName: \"%s\"; message: \"%s\"",
            sensorName.c_str(),
            message.c_str());
    }

    ReportCriticalEventWithoutLogging(sensorName);

    return LogCriticalEvent(sensorName, message);
}

void ReportCriticalEventWithoutLogging(const TString& sensorName)
{
    auto& criticalEvents = GetCriticalEvents();
    with_lock (criticalEvents.Lock) {
        if (criticalEvents.InitialPublicationPending) {
            ++criticalEvents.Unpublished[sensorName];
            return;
        }
        criticalEvents.CountersRoot->GetCounter(sensorName, true)->Inc();
    }
}

TString LogCriticalEvent(const TString& sensorName, const TString& message)
{
    TStringBuilder fullMessage;
    fullMessage << "CRITICAL_EVENT:" << sensorName;
    if (message) {
        fullMessage << ": " << message;
    }

    if (Log.IsNotNullLog()) {
        Log.AddLog("%s", fullMessage.c_str());
    } else {
        // Write message and \n in one call. This will reduce the chance of
        // shuffling with writings of other threads.
        Cerr << fullMessage + '\n';
        Cerr.Flush();
    }

    return fullMessage;
}

#define STORAGE_DEFINE_CRITICAL_EVENT_ROUTINE(name)                            \
    TString Report##name(const TString& message)                               \
    {                                                                          \
        return ReportCriticalEvent(                                            \
            GetCriticalEventFor##name(),                                       \
            message,                                                           \
            false); /* verifyDebug */                                          \
    }                                                                          \
                                                                               \
    const TString GetCriticalEventFor##name()                                  \
    {                                                                          \
        return "AppCriticalEvents/"#name;                                      \
    }                                                                          \
// STORAGE_DEFINE_CRITICAL_EVENT_ROUTINE

    STORAGE_CRITICAL_EVENTS(STORAGE_DEFINE_CRITICAL_EVENT_ROUTINE)
#undef STORAGE_DEFINE_CRITICAL_EVENT_ROUTINE

#define STORAGE_DEFINE_IMPOSSIBLE_EVENT_ROUTINE(name)                          \
    TString Report##name(const TString& message)                               \
    {                                                                          \
        return ReportCriticalEvent(                                            \
            GetImpossibleEventFor##name(),                                     \
            message,                                                           \
            true);  /* verifyDebug */                                          \
    }                                                                          \
                                                                               \
    const TString GetImpossibleEventFor##name()                                \
    {                                                                          \
        return "AppImpossibleEvents/"#name;                                    \
    }                                                                          \
// STORAGE_DEFINE_IMPOSSIBLE_EVENT_ROUTINE

    STORAGE_IMPOSSIBLE_EVENTS(STORAGE_DEFINE_IMPOSSIBLE_EVENT_ROUTINE)
#undef STORAGE_DEFINE_CRITICAL_EVENT_ROUTINE

////////////////////////////////////////////////////////////////////////////////

void HandleLogWriteError()
{
    // Without logging: the record would get back to the failing logger
    ReportCriticalEventWithoutLogging(GetCriticalEventForLogWriteError());

    // stderr may be a pipe nobody reads: a write would block the caller,
    // so report at most once per period
    static TLogThrottler throttler(TDuration::Minutes(1));
    if (throttler.Kick()) {
        Cerr << "CRITICAL_EVENT:" << GetCriticalEventForLogWriteError() << ": "
             << CurrentExceptionMessage() << Endl;
    }
}

////////////////////////////////////////////////////////////////////////////////

void ReportPreconditionFailed(
    TStringBuf file,
    int line,
    TStringBuf func,
    TStringBuf expr,
    TStringBuf message)
{
    ReportCriticalEvent(
        "PreconditionFailed",
        TStringBuilder()
            << file << ":" << line
            << " " << func << "(): requirement " << expr
            << " failed. " << message,
        true    // verifyDebug
    );
}

}   // namespace NCloud
