#pragma once

#include <cloud/storage/core/libs/common/public.h>

namespace NCloud::NPrivate {

////////////////////////////////////////////////////////////////////////////////

// All functions below are intended for tests

// Set event accumulation before root attachment.
// Pending events without a root are discarded when accumulation is disabled.
// The setting is preserved when reporting state is reset.
void SetCriticalEventsAccumulationBeforeInit(bool enabled);

// Set a non-null clock before attaching the counter root.
void SetCriticalEventsTimer(ITimerPtr timer);

// Reset critical event reporting.
// Counters are detached, pending events are discarded, and the default
// delay, clock and log are restored.
// All reporters and statistics updaters must be stopped before this call.
// Reporting is left disabled after shutdown.
void ResetCriticalEventsReporting();

// Release reporting state and prevent its recreation.
// Later calls of the public API are no-ops.
// Log writes already in progress may finish after this call.
// Shutdown is performed automatically during static destruction.
void ShutdownCriticalEventsReporting();

// Return whether an impossible event should abort a debug build.
bool ShouldAbortOnImpossibleEvent();

}   // namespace NCloud::NPrivate
