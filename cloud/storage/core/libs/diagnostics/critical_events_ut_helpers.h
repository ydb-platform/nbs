/*******************************************************************************

Test-only controls for the process-wide critical-event reporting state.
Set controlled time before attaching counters. Destroy test statistics updaters
before resetting reporting or restoring the clock.

*******************************************************************************/

#pragma once

#include <cloud/storage/core/libs/common/public.h>

namespace NCloud {

// Set the clock for initial publication before attaching counters.
void SetCriticalEventsTimerForTest(ITimerPtr timer);

// Clear counters, pending events and the logger, and restore default settings.
// Call without concurrent reporting, initialization or statistics updates.
void ResetCriticalEventsReporting();

}   // namespace NCloud
