#include "critical_events.h"

#include "public.h"

#include "critical_events_private.h"
#include "logging.h"

#include <cloud/storage/core/libs/common/timer.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/yexception.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/system/atexit.h>
#include <util/system/compiler.h>
#include <util/system/guard.h>
#include <util/system/spinlock.h>

#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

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
// Access only through GetCriticalEventsLocked() under CriticalEventsOwner.Lock.
struct TCriticalEvents
{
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
    // Destination of event messages; a null log writes to Cerr.
    TLog Log;
};

// Ownership and synchronization for process-wide reporting state.
// The owner is constant-initialized and trivially destructible so shutdown
// can be checked during static destruction.
struct TCriticalEventsOwner
{
    TAdaptiveLock Lock;
    TCriticalEvents* Events = nullptr;
    bool Shutdown = false;
    // Event accumulation before root attachment.
    // Enabled by default.
    // Disabled by default in unit tests and preserved when reporting state is
    // reset.
    bool AccumulateEventsBeforeInit = true;
};

static_assert(std::is_trivially_destructible_v<TCriticalEventsOwner>);

////////////////////////////////////////////////////////////////////////////////

constinit TCriticalEventsOwner CriticalEventsOwner;

////////////////////////////////////////////////////////////////////////////////

// Return reporting state, creating it on first use.
// After shutdown, nullptr is returned.
// CriticalEventsOwner.Lock must be held during the call and while using
// the returned pointer.
TCriticalEvents* GetCriticalEventsLocked()
{
    if (!CriticalEventsOwner.Events && !CriticalEventsOwner.Shutdown) {
        auto events = std::make_unique<TCriticalEvents>();
        // Cleanup is registered with the highest priority so the log backend
        // registry and standard streams remain alive while state is released.
        AtExit(NPrivate::ShutdownCriticalEventsReporting);
        CriticalEventsOwner.Events = events.release();
    }
    return CriticalEventsOwner.Events;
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

void SetCriticalEventsLog(TLog log)
{
    with_lock (CriticalEventsOwner.Lock) {
        if (auto* criticalEvents = GetCriticalEventsLocked()) {
            std::swap(criticalEvents->Log, log);
        }
    }
    // The previous logger is released here, outside the lock, because errors
    // while finishing queued writes may invoke HandleLogWriteError(), which
    // reports a critical event.
}

void SetCriticalEventsInitialPublishDelay(TDuration initialPublishDelay)
{
    with_lock (CriticalEventsOwner.Lock) {
        if (auto* criticalEvents = GetCriticalEventsLocked()) {
            criticalEvents->InitialPublishDelay = initialPublishDelay;
        }
    }
}

TDuration GetCriticalEventsInitialPublishDelay()
{
    with_lock (CriticalEventsOwner.Lock) {
        if (auto* criticalEvents = GetCriticalEventsLocked()) {
            return criticalEvents->InitialPublishDelay;
        }
    }
    return TDuration::Zero();
}

void InitCriticalEventsCounter(NMonitoring::TDynamicCountersPtr counters)
{
    TGuard<TAdaptiveLock> guard(CriticalEventsOwner.Lock);
    auto* criticalEvents = GetCriticalEventsLocked();
    if (!criticalEvents) {
        return;
    }

    criticalEvents->CountersRoot = std::move(counters);

#define STORAGE_INIT_CRITICAL_EVENT_COUNTER(name)                              \
    *criticalEvents->CountersRoot->GetCounter(                                 \
        GetCriticalEventFor##name(),                                           \
        true) = 0;                                                             \
    // STORAGE_INIT_CRITICAL_EVENT_COUNTER

    STORAGE_CRITICAL_EVENTS(STORAGE_INIT_CRITICAL_EVENT_COUNTER)
#undef STORAGE_INIT_CRITICAL_EVENT_COUNTER

#define STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER(name)                            \
    *criticalEvents->CountersRoot->GetCounter(                                 \
        GetImpossibleEventFor##name(),                                         \
        true) = 0;                                                             \
    // STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER

    STORAGE_IMPOSSIBLE_EVENTS(STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER)
#undef STORAGE_INIT_IMPOSSIBLE_EVENT_COUNTER

    *criticalEvents->CountersRoot->GetCounter("PreconditionFailed", true) = 0;

    if (criticalEvents->InitialPublicationPending &&
        criticalEvents->InitialPublishDelay == TDuration::Zero())
    {
        PublishInitialCriticalEvents(*criticalEvents);
    }
}

void UpdateCriticalEventsCounters()
{
    with_lock (CriticalEventsOwner.Lock) {
        auto* criticalEvents = GetCriticalEventsLocked();
        if (!criticalEvents || !criticalEvents->InitialPublicationPending ||
            !criticalEvents->CountersRoot)
        {
            return;
        }

        // Keep the full delay after updates start, even if root init was early.
        const auto now = criticalEvents->Timer->Now();
        if (!criticalEvents->InitialTime) {
            criticalEvents->InitialTime = now;
            return;
        }

        if (now <
            *criticalEvents->InitialTime + criticalEvents->InitialPublishDelay)
        {
            return;
        }
        PublishInitialCriticalEvents(*criticalEvents);
    }
}

void NPrivate::SetCriticalEventsAccumulationBeforeInit(bool enabled)
{
    with_lock (CriticalEventsOwner.Lock) {
        if (CriticalEventsOwner.Shutdown) {
            return;
        }
        CriticalEventsOwner.AccumulateEventsBeforeInit = enabled;
        if (!enabled && CriticalEventsOwner.Events &&
            !CriticalEventsOwner.Events->CountersRoot)
        {
            CriticalEventsOwner.Events->Unpublished.clear();
        }
    }
}

void NPrivate::SetCriticalEventsTimer(ITimerPtr timer)
{
    Y_ABORT_UNLESS(timer);

    with_lock (CriticalEventsOwner.Lock) {
        if (auto* criticalEvents = GetCriticalEventsLocked()) {
            criticalEvents->Timer.swap(timer);
        }
    }
}

void NPrivate::ResetCriticalEventsReporting()
{
    auto fresh = std::make_unique<TCriticalEvents>();
    std::unique_ptr<TCriticalEvents> previous;
    with_lock (CriticalEventsOwner.Lock) {
        if (!GetCriticalEventsLocked()) {
            return;
        }
        previous.reset(
            std::exchange(CriticalEventsOwner.Events, fresh.release()));
    }
    // The previous state is destroyed outside the lock because releasing its
    // logger may report a critical event.
}

void NPrivate::ShutdownCriticalEventsReporting()
{
    std::unique_ptr<TCriticalEvents> previous;
    with_lock (CriticalEventsOwner.Lock) {
        CriticalEventsOwner.Shutdown = true;
        previous.reset(std::exchange(CriticalEventsOwner.Events, nullptr));
    }
    // The previous state is destroyed outside the lock because releasing its
    // logger may report a critical event.
}

// Keep only this definition weak so the test library can override it.
Y_WEAK bool NPrivate::ShouldAbortOnImpossibleEvent()
{
    return true;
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
    if (verifyDebug && NPrivate::ShouldAbortOnImpossibleEvent()) {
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
    with_lock (CriticalEventsOwner.Lock) {
        auto* criticalEvents = GetCriticalEventsLocked();
        if (!criticalEvents) {
            // Ignore counter updates after reporting shutdown.
            return;
        }
        if (criticalEvents->InitialPublicationPending) {
            if (criticalEvents->CountersRoot ||
                CriticalEventsOwner.AccumulateEventsBeforeInit)
            {
                ++criticalEvents->Unpublished[sensorName];
            }
            return;
        }
        criticalEvents->CountersRoot->GetCounter(sensorName, true)->Inc();
    }
}

TString LogCriticalEvent(const TString& sensorName, const TString& message)
{
    TStringBuilder fullMessage;
    fullMessage << "CRITICAL_EVENT:" << sensorName;
    if (message) {
        fullMessage << ": " << message;
    }

    // Keep the logger alive while writing outside the lock, even if the
    // configured logger is replaced or reporting state is destroyed.
    std::optional<TLog> log;
    with_lock (CriticalEventsOwner.Lock) {
        if (auto* criticalEvents = GetCriticalEventsLocked()) {
            log.emplace(criticalEvents->Log);
        }
    }
    if (!log) {
        // Skip logging after reporting shutdown because Cerr may already be
        // destroyed.
        return fullMessage;
    }

    if (log->IsNotNullLog()) {
        log->AddLog("%s", fullMessage.c_str());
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

    with_lock (CriticalEventsOwner.Lock) {
        if (CriticalEventsOwner.Shutdown) {
            // Cerr and the throttler's dependencies may already be destroyed.
            return;
        }
    }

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
