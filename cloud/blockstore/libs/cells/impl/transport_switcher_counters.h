#pragma once

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

// Counters of one cell, shared by its bindings.
struct TTransportSwitcherCounters
{
    NMonitoring::TDynamicCounters::TCounterPtr PreferredActivations;
    NMonitoring::TDynamicCounters::TCounterPtr FallbackActivations;
    NMonitoring::TDynamicCounters::TCounterPtr SetupFailures;
};

TTransportSwitcherCounters MakeTransportSwitcherCounters(
    const NMonitoring::TDynamicCountersPtr& cellCounters);

}   // namespace NCloud::NBlockStore::NCells
