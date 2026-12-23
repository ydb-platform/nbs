#include "counters.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

NMonitoring::TDynamicCountersPtr CreateIcV2Counters(
    const NMonitoring::TDynamicCountersPtr& monitoring)
{
    Y_DEBUG_ABORT_UNLESS(monitoring);

    return monitoring->GetSubgroup("counters", "blockstore")
        ->GetSubgroup("component", "icv2");
}

NMonitoring::TDynamicCountersPtr GetCellCounters(
    const NMonitoring::TDynamicCountersPtr& icv2,
    const TString& cellId)
{
    Y_DEBUG_ABORT_UNLESS(icv2 && cellId);

    return icv2->GetSubgroup("cell", cellId);
}

}   // namespace NCloud::NBlockStore::NIcV2
