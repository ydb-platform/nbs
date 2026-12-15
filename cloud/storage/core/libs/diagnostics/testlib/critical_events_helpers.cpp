#include "critical_events_helpers.h"

#include <cloud/storage/core/libs/diagnostics/critical_events_private.h>

#include <utility>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

TCriticalEventsReportingGuard::TCriticalEventsReportingGuard()
{
    NPrivate::ResetCriticalEventsReporting();
}

TCriticalEventsReportingGuard::TCriticalEventsReportingGuard(ITimerPtr timer)
    : TCriticalEventsReportingGuard()
{
    NPrivate::SetCriticalEventsTimer(std::move(timer));
}

TCriticalEventsReportingGuard::~TCriticalEventsReportingGuard()
{
    NPrivate::ResetCriticalEventsReporting();
}

////////////////////////////////////////////////////////////////////////////////

std::atomic<ui32> TImpossibleEventsAbortGuard::ActiveGuardCount{0};

bool NPrivate::ShouldAbortOnImpossibleEvent()
{
    return TImpossibleEventsAbortGuard::ActiveGuardCount.load(
               std::memory_order_relaxed) == 0;
}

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
    return {};
}

}   // namespace NCloud
