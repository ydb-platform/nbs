#pragma once

#include "public.h"

#include <cloud/blockstore/libs/common/latency_sli.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NCloud::NBlockStore {

class TLatencySliCounters
{
private:
    const TLatencySliTable Table;
    const NMonitoring::TDynamicCountersPtr Group;
    struct TCounters
    {
        NMonitoring::TDynamicCounters::TCounterPtr Good;
        NMonitoring::TDynamicCounters::TCounterPtr Bad;
        NMonitoring::TDynamicCounters::TCounterPtr Total;
        NMonitoring::TDynamicCounters::TCounterPtr Unknown;
    };

    std::array<TCounters, 2> ByOperation;

public:
    TLatencySliCounters(TLatencySliTable table,
                        NMonitoring::TDynamicCountersPtr group);

    void Add(bool write, ui64 good, ui64 bad, ui64 unknown);
    void Complete(bool write, ui64 bytes, ui64 elapsedUs, bool failed);
};

}   // namespace NCloud::NBlockStore
