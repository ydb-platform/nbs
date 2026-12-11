/*******************************************************************************

Test-only lifetime guard for Blockstore critical-event reporting.
Select the clock before attaching roots. Finish reporters and statistics
updates before leaving the scope, and keep logger resources alive until then.

*******************************************************************************/

#pragma once

#include <cloud/storage/core/libs/diagnostics/critical_events_ut_helpers.h>

namespace NCloud::NBlockStore {

// Process reporting clock initialization and process/volume cleanup for a test.
// Use CPU-cycle time by default, or supply a non-null clock. Initialize roots
// explicitly. Scopes must not overlap or nest; startup state is restored, not
// previous.
class TBlockstoreCriticalEventsReportingGuard
{
public:
    TBlockstoreCriticalEventsReportingGuard() = default;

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
