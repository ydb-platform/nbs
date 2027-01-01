#include "critical_events_helpers.h"

#include <cloud/blockstore/libs/diagnostics/critical_events_private.h>

#include <utility>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

TBlockstoreCriticalEventsReportingGuard::
    TBlockstoreCriticalEventsReportingGuard()
{
    NPrivate::ResetVolumeCriticalEventsReporting();
}

TBlockstoreCriticalEventsReportingGuard::
    TBlockstoreCriticalEventsReportingGuard(ITimerPtr timer)
    : CriticalEventsTestGuard(std::move(timer))
{
    NPrivate::ResetVolumeCriticalEventsReporting();
}

TBlockstoreCriticalEventsReportingGuard::
    ~TBlockstoreCriticalEventsReportingGuard()
{
    NPrivate::ResetVolumeCriticalEventsReporting();
}

}   // namespace NCloud::NBlockStore
