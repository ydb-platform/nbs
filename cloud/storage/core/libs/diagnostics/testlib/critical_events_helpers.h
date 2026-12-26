#pragma once

#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/diagnostics/critical_events_private.h>

#include <util/system/types.h>

#include <atomic>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

// Test-only lifetime guard for process-wide critical-event reporting.
// Construction and destruction reset reporting to startup defaults.
// Create the guard before configuring reporting or reporting any events.
// Use the default CPU-cycle clock or supply a non-null clock for process
// reporting. Reporting scopes must not overlap or nest.
// Destroy test statistics updaters and wait for all reports and updates to
// finish before destroying the guard. Logger resources must outlive the guard.
// No previous state is saved.
class TCriticalEventsReportingGuard
{
public:
    // Use CPU-cycle time for process reporting.
    TCriticalEventsReportingGuard();

    // Use the supplied clock for process reporting.
    explicit TCriticalEventsReportingGuard(ITimerPtr timer);

    TCriticalEventsReportingGuard(
        const TCriticalEventsReportingGuard&) = delete;
    TCriticalEventsReportingGuard& operator=(
        const TCriticalEventsReportingGuard&) = delete;
    TCriticalEventsReportingGuard(TCriticalEventsReportingGuard&&) = delete;
    TCriticalEventsReportingGuard& operator=(
        TCriticalEventsReportingGuard&&) = delete;

    // Clear process reporting and restore defaults when the scope ends.
    ~TCriticalEventsReportingGuard();
};

////////////////////////////////////////////////////////////////////////////////

// Test-only guard for tests that intentionally trigger impossible events.
// Suppresses aborts while logging and counters remain active.
// Reenables aborts when the last guard is destroyed.
// The override affects the whole process; tests must run sequentially within
// it.
class TImpossibleEventsAbortGuard
{
private:
    static std::atomic<ui32> ActiveGuardCount;

    TImpossibleEventsAbortGuard();

    friend TImpossibleEventsAbortGuard
    DisableImpossibleEventsAbortForCurrentTest();

    friend bool NPrivate::ShouldAbortOnImpossibleEvent();

public:
    TImpossibleEventsAbortGuard(const TImpossibleEventsAbortGuard&) = delete;
    TImpossibleEventsAbortGuard& operator=(
        const TImpossibleEventsAbortGuard&) = delete;

    ~TImpossibleEventsAbortGuard();
};

[[nodiscard]] TImpossibleEventsAbortGuard
DisableImpossibleEventsAbortForCurrentTest();

}   // namespace NCloud
