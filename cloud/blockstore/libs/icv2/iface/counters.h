#pragma once

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <util/generic/string.h>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// The counters of the IC V2 service: counters=blockstore/component=icv2.
NMonitoring::TDynamicCountersPtr CreateIcV2Counters(
    const NMonitoring::TDynamicCountersPtr& monitoring);

// The counters of one remote cell (cell=<cellId>), shared by all endpoints
// bound to it.
NMonitoring::TDynamicCountersPtr GetCellCounters(
    const NMonitoring::TDynamicCountersPtr& icv2,
    const TString& cellId);

}   // namespace NCloud::NBlockStore::NIcV2
