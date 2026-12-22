#pragma once

#include <cloud/storage/core/libs/diagnostics/testlib/critical_events_helpers.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Test-only lifetime guard for Blockstore process and volume critical events.
// Construction and destruction reset reporting to startup defaults.
// Create the guard before configuring reporting or reporting any events.
// Use the default CPU-cycle clock or supply a non-null clock for process
// reporting. Reporting scopes must not overlap or nest.
// Destroy test statistics updaters and wait for all reports and updates to
// finish before destroying the guard. Logger resources must outlive the guard.
// No previous state is saved.
class TBlockstoreCriticalEventsReportingGuard
{
public:
    TBlockstoreCriticalEventsReportingGuard();

    // Use the supplied clock for process reporting.
    explicit TBlockstoreCriticalEventsReportingGuard(ITimerPtr timer);

    TBlockstoreCriticalEventsReportingGuard(
        const TBlockstoreCriticalEventsReportingGuard&) = delete;
    TBlockstoreCriticalEventsReportingGuard& operator=(
        const TBlockstoreCriticalEventsReportingGuard&) = delete;
    TBlockstoreCriticalEventsReportingGuard(
        TBlockstoreCriticalEventsReportingGuard&&) = delete;
    TBlockstoreCriticalEventsReportingGuard& operator=(
        TBlockstoreCriticalEventsReportingGuard&&) = delete;

    ~TBlockstoreCriticalEventsReportingGuard();

private:
    // Process reporting cleanup after the volume state has been cleared.
    NCloud::TCriticalEventsReportingGuard CriticalEventsTestGuard;
};

}   // namespace NCloud::NBlockStore
