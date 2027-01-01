#include "critical_events_helpers.h"

#include <cloud/storage/core/libs/diagnostics/critical_events_private.h>

#include <library/cpp/testing/hook/hook.h>

#include <utility>

namespace NCloud {

namespace {

// Disable event accumulation before root attachment in ordinary unit tests.
Y_TEST_HOOK_BEFORE_INIT(DisableEarlyCriticalEventsAccumulation)
{
    NPrivate::SetCriticalEventsAccumulationBeforeInit(false);
}

}   // namespace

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

TCriticalEventsEarlyAccumulationGuard::TCriticalEventsEarlyAccumulationGuard()
{
    NPrivate::SetCriticalEventsAccumulationBeforeInit(true);
}

TCriticalEventsEarlyAccumulationGuard::TCriticalEventsEarlyAccumulationGuard(
    ITimerPtr timer)
    : CriticalEventsTestGuard(std::move(timer))
{
    NPrivate::SetCriticalEventsAccumulationBeforeInit(true);
}

TCriticalEventsEarlyAccumulationGuard::~TCriticalEventsEarlyAccumulationGuard()
{
    NPrivate::SetCriticalEventsAccumulationBeforeInit(false);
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
