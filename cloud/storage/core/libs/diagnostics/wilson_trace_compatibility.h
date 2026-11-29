#pragma once

#include "library/cpp/lwtrace/shuttle.h"
#include <contrib/ydb/library/actors/wilson/wilson_trace.h>

#include <util/system/types.h>

namespace NLWTrace {
class TProbeRegistry;
}

namespace NCloud {

void RegisterWilsonTraceProbes(NLWTrace::TProbeRegistry& registry);

// Compatibility entry point for actors that dispatch BlobStorage requests.
NWilson::TTraceId GetTraceIdForRequestId(
    NLWTrace::TOrbit& orbit, ui64 requestId);

// Each outgoing attempt needs its own parent id: LWTrace shuttles are pooled.
NWilson::TTraceId CreateTraceIdForRequestId(
    NLWTrace::TOrbit& orbit, ui64 requestId);

}   // namespace NCloud
