#include "wilson_trace_compatibility.h"

#include <contrib/ydb/library/actors/wilson/wilson_span.h>

#include <library/cpp/lwtrace/all.h>

namespace NCloud {

#define STORAGE_WILSON_PROVIDER(PROBE, EVENT, GROUPS, TYPES, NAMES)            \
    PROBE(WilsonTraceHandoff, GROUPS(), TYPES(ui64, ui64),                     \
          NAMES("wireRequestId", "wireSpanId"))

LWTRACE_DECLARE_PROVIDER(STORAGE_WILSON_PROVIDER)
LWTRACE_DEFINE_PROVIDER(STORAGE_WILSON_PROVIDER)
LWTRACE_USING(STORAGE_WILSON_PROVIDER)

////////////////////////////////////////////////////////////////////////////////

void RegisterWilsonTraceProbes(NLWTrace::TProbeRegistry& registry)
{
    registry.AddProbesList(LWTRACE_GET_PROBES(STORAGE_WILSON_PROVIDER));
}

NWilson::TTraceId CreateTraceIdForRequestId(NLWTrace::TOrbit& orbit,
                                            ui64 requestId)
{
    if (!requestId || !orbit.HasShuttles()) {
        return {};
    }

    // Multiple requests and sampling sessions can share this physical send.
    // Publish its parent once, then record a link in every participating orbit.
    NWilson::TTraceId root({requestId, 0}, 0, NWilson::TTraceId::MAX_VERBOSITY,
                           NWilson::TTraceId::MAX_TIME_TO_LIVE);
    NWilson::TSpan handoff(0, std::move(root), "NBS.BlobStorage.Dispatch");
    auto wire = handoff.GetTraceId();
    ui64 spanId;
    memcpy(&spanId, wire.GetSpanIdPtr(), sizeof(spanId));
    LWTRACK(WilsonTraceHandoff, orbit, requestId, spanId);
    handoff.End();
    return {{requestId, 0}, spanId, wire.GetVerbosity(),
            NWilson::TTraceId::MAX_TIME_TO_LIVE};
}

NWilson::TTraceId GetTraceIdForRequestId(NLWTrace::TOrbit& orbit,
                                         ui64 requestId)
{
    return CreateTraceIdForRequestId(orbit, requestId);
}

}   // namespace NCloud
