/*******************************************************************************

Test-only lifetime guard for process-wide critical-event reporting.
Select the clock before attaching counters. Destroy test statistics updaters
before leaving the reporting scope.

*******************************************************************************/

#pragma once

#include <cloud/storage/core/libs/common/public.h>

namespace NCloud {

// Process reporting clock initialization and cleanup for one test scope.
// Use CPU-cycle time by default, or supply a non-null clock. Construct before
// attaching roots and configure other settings explicitly. Scopes must not
// overlap or nest.
// Finish reporters and statistics updates before destruction; resources used
// by the logger must outlive the guard. Previous state is not restored.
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

}   // namespace NCloud
