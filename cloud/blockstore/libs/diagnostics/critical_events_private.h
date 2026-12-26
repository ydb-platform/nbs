#pragma once

namespace NCloud::NBlockStore::NPrivate {

////////////////////////////////////////////////////////////////////////////////

// Detach the volume root, discard counters and restore default reporting mode.
// Stop all reporters and statistics updaters first.
void ResetVolumeCriticalEventsReporting();

}   // namespace NCloud::NBlockStore::NPrivate
