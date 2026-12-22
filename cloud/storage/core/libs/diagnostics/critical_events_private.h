#pragma once

#include <cloud/storage/core/libs/common/public.h>

namespace NCloud::NPrivate {

////////////////////////////////////////////////////////////////////////////////

// Set a non-null clock before attaching the counter root.
void SetCriticalEventsTimer(ITimerPtr timer);

// Detach counters, discard pending events and restore the default delay,
// clock and log. Stop all reporters and statistics updaters first.
void ResetCriticalEventsReporting();

// Return whether an impossible event should abort a debug build.
bool ShouldAbortOnImpossibleEvent();

}   // namespace NCloud::NPrivate
