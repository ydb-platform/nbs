#include "trace_convert.h"

#include "helpers.h"
#include "trace_spans.h"

#include <contrib/proto/opentelemetry/opentelemetry/proto/common/v1/common.pb.h>
#include <contrib/proto/opentelemetry/opentelemetry/proto/trace/v1/trace.pb.h>

#include <library/cpp/protobuf/util/pb_io.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/random/random.h>

#include <algorithm>
#include <random>

namespace NCloud {

using namespace opentelemetry::proto::trace::v1;
using namespace opentelemetry::proto::common::v1;

using TTraceId = const std::array<ui64, 2>;

namespace {

////////////////////////////////////////////////////////////////////////////////

AnyValue ConvertToOpenTelemetry(
    const NLWTrace::TParam& param,
    NLWTrace::EParamTypePb type)
{
    AnyValue value;
    switch (type) {
        case NLWTrace::PT_I64:
            value.set_int_value(param.Get<i64>());
            break;
        case NLWTrace::PT_Ui64:
            value.set_int_value(param.Get<ui64>());
            break;
        case NLWTrace::PT_Double:
            value.set_double_value(param.Get<double>());
            break;
        case NLWTrace::PT_Str:
            value.set_string_value(param.Get<TString>());
            break;
        case NLWTrace::PT_Symbol:
            value.set_string_value(*param
                                        .Get<typename NLWTrace::TParamTraits<
                                            NLWTrace::TSymbol>::TStoreType>()
                                        .Str);
            break;
        case NLWTrace::PT_Check:
            value.set_int_value(param
                                    .Get<typename NLWTrace::TParamTraits<
                                        NLWTrace::TCheck>::TStoreType>()
                                    .Value);
            break;
        default:
            value.set_string_value("unknown type");
            break;
    }

    return value;
}

struct TReferenceTimeCycle
{
    TInstant ReferenceTimeStamp;
    ui64 ReferenceTimeCycle = 0;
    const NLWTrace::TTrackLog::TItem* RequestStarted = nullptr;
    ui64 RequestStartTimeNs = 0;
};

TInstant GetTimestampFromCycle(
    const TReferenceTimeCycle& referenceTimeCycle, ui64 timeCycles)
{
    if (referenceTimeCycle.ReferenceTimeCycle >= timeCycles) {
        return referenceTimeCycle.ReferenceTimeStamp -
               CyclesToDurationSafe(
                   referenceTimeCycle.ReferenceTimeCycle - timeCycles);
    }

    return referenceTimeCycle.ReferenceTimeStamp +
           CyclesToDurationSafe(
               timeCycles - referenceTimeCycle.ReferenceTimeCycle);
}

ui64 GetTimestampInNanoSeconds(
    const TReferenceTimeCycle& referenceTimeCycle,
    const NLWTrace::TTrackLog::TItem& item)
{
    // RequestStarted also supplies the exact start recorded in the profile log.
    if (&item == referenceTimeCycle.RequestStarted) {
        return referenceTimeCycle.RequestStartTimeNs;
    }
    return GetTimestampFromCycle(referenceTimeCycle, item.TimestampCycles)
        .NanoSeconds();
}

Span_Event ProcessRegularItem(
    const NLWTrace::TTrackLog::TItem& item,
    const TReferenceTimeCycle& referenceTimeCycle)
{
    Span_Event event;
    event.set_name(item.Probe->Event.Name);
    event.set_time_unix_nano(
        GetTimestampInNanoSeconds(referenceTimeCycle, item));

    Y_ABORT_UNLESS(
        item.SavedParamsCount <= LWTRACE_MAX_PARAMS,
        "Too many params");
    for (size_t paramIdx = 0; paramIdx < item.SavedParamsCount; ++paramIdx) {
        KeyValue kv;
        kv.set_key(item.Probe->Event.Signature.ParamNames[paramIdx]);

        auto type = NLWTrace::ParamTypeToProtobuf(
            item.Probe->Event.Signature.ParamTypes[paramIdx]);
        const auto& param = item.Params.Param[paramIdx];
        *kv.mutable_value() = std::move(ConvertToOpenTelemetry(param, type));

        auto* attributes = event.mutable_attributes();
        attributes->Add(std::move(kv));
    }

    return event;
}

struct TLogItemsIterationContext
{
    ui64 Idx = 0;
    ui64 Count = 0;

    operator bool() const
    {
        return Idx < Count;
    }

    bool Next()
    {
        Idx += 1;
        return Idx < Count;
    }

    // Construct iteration context that will iterate subSpanCount elements from
    // Idx + 1. Skips next subSpanCount elements from idx.
    TLogItemsIterationContext ConstructSubSpanIterationContext(
        ui64 subSpanCount)
    {
        const ui64 size = Min(subSpanCount, Count - Idx - 1);
        TLogItemsIterationContext res{.Idx = Idx + 1, .Count = Idx + 1 + size};
        Idx += size;
        return res;
    }
};

template <typename T>
T FindFirst(
    const NLWTrace::TTrackLog& tl,
    const char* fieldName,
    TLogItemsIterationContext iterationContext)
{
    for (; iterationContext; iterationContext.Next()) {
        const auto& item = tl.Items[iterationContext.Idx];
        if (!item.Probe) {
            continue;
        }
        for (size_t paramIdx = 0; paramIdx < item.SavedParamsCount; ++paramIdx)
        {
            if (strcmp(
                    item.Probe->Event.Signature.ParamNames[paramIdx],
                    fieldName) == 0)
            {
                using TStore = typename NLWTrace::TParamTraits<T>::TStoreType;
                if (strcmp(
                        item.Probe->Event.Signature.ParamTypes[paramIdx],
                        NLWTrace::TParamType<TStore>::NameString) != 0)
                {
                    continue;
                }
                return static_cast<T>(
                    item.Params.Param[paramIdx].Get<TStore>());
            }
        }
    }

    return {};
}

ui64 FindRequestId(
    const NLWTrace::TTrackLog& tl,
    TLogItemsIterationContext iterationContext)
{
    return FindFirst<ui64>(tl, "requestId", iterationContext);
}

TString FindOperationName(
    const NLWTrace::TTrackLog& tl,
    TLogItemsIterationContext iterationContext)
{
    return FindFirst<TString>(tl, "requestType", iterationContext);
}

class TSpanTree
{
private:
    TVector<Span> Spans;
    const TTraceId TraceId;
    const ui64 RootSpanId;

public:
    TSpanTree(TTraceId traceId, ui64 spanId)
        : TraceId(traceId)
        , RootSpanId(spanId)
    {
        Spans.emplace_back();
        GetParentSpan().set_span_id(&spanId, sizeof(spanId));
        GetParentSpan().set_trace_id(TraceId.data(), sizeof(TraceId));
    }

    void AddSpanSubTree(TSpanTree subtree)
    {
        subtree.GetParentSpan().set_parent_span_id(&RootSpanId, sizeof(RootSpanId));
        std::ranges::move(subtree.Spans, std::back_inserter(Spans));
    }

    [[nodiscard]] Span& GetParentSpan()
    {
        return Spans.front();
    }

    [[nodiscard]] const Span& GetParentSpan() const
    {
        return Spans.front();
    }

    static TVector<Span> ExtractSpans(TSpanTree&& spanTree)
    {
        return std::move(spanTree.Spans);
    }
};

class TTraceConverter
{
private:
    const TTraceId TraceId;
    const TReferenceTimeCycle ReferenceTimeCycle;

    THashSet<ui64> ReservedSpanIds;

public:
    TTraceConverter(TTraceId traceId, TReferenceTimeCycle referenceTimeCycle)
        : TraceId(traceId)
        , ReferenceTimeCycle(referenceTimeCycle)
    {}

    TSpanTree ProcessItemsToSpanTree(const NLWTrace::TTrackLog& tl)
    {
        // Reserve source ids so exported spans do not alias pooled shuttles.
        for (const auto& item: tl.Items) {
            if (item.Probe && (TStringBuf(item.Probe->Event.Name) == "Fork" ||
                               TStringBuf(item.Probe->Event.Name) == "Join"))
            {
                ReservedSpanIds.insert(item.Params.Param[0].Get<ui64>());
            }
        }
        return ProcessItemsToSpanTreeImpl(
            tl,
            TakeSpanId(),
            {0, tl.Items.size()}   // iterationContext
        );
    }

private:
    TSpanTree ProcessItemsToSpanTreeImpl(
        const NLWTrace::TTrackLog& tl,
        ui64 currentSpanId,
        TLogItemsIterationContext iterationContext)
    {
        TSpanTree spanTree(TraceId, currentSpanId);

        if (!iterationContext) {
            return spanTree;
        }

        struct TPendingFork
        {
            ui64 Count = 0;
            ui64 Start = 0;
        };

        THashMap<ui64, TPendingFork> pendingForks;

        const auto& firstItem = tl.Items[iterationContext.Idx];
        const auto* lastItem = &firstItem;

        auto operationName = FindOperationName(tl, iterationContext);
        spanTree.GetParentSpan().Setname(operationName);

        for (; iterationContext; iterationContext.Next()) {
            const auto& item = tl.Items[iterationContext.Idx];
            if (!item.Probe) {
                continue;
            }
            const auto& name = item.Probe->Event.Name;
            if (lastItem->TimestampCycles < item.TimestampCycles) {
                lastItem = &item;
            }
            auto curTimeStampNano =
                GetTimestampInNanoSeconds(ReferenceTimeCycle, item);

            if (TStringBuf(name) == "Fork") {
                const auto childSpanId = item.Params.Param[0].Get<ui64>();
                auto& fork = pendingForks[childSpanId];
                // Overlapping forks with the same id cannot be paired reliably.
                fork.Start = ++fork.Count == 1 ? curTimeStampNano : 0;
                continue;
            }

            if (TStringBuf(name) == "Join") {
                const auto sourceSpanId = item.Params.Param[0].Get<ui64>();
                const auto childSpanId = TakeSpanId();
                const auto itemsCount = item.Params.Param[1].Get<ui64>();

                // recursively process child spans
                auto subSpans = ProcessItemsToSpanTreeImpl(
                    tl,
                    childSpanId,
                    iterationContext.ConstructSubSpanIterationContext(
                        itemsCount));

                auto& child = subSpans.GetParentSpan();
                if (const auto fork = pendingForks.find(sourceSpanId);
                    fork != pendingForks.end())
                {
                    if (fork->second.Start) {
                        child.set_start_time_unix_nano(fork->second.Start);
                    }
                    if (--fork->second.Count == 0) {
                        pendingForks.erase(fork);
                    }
                }
                if (!child.start_time_unix_nano()) {
                    child.set_start_time_unix_nano(curTimeStampNano);
                }
                subSpans.GetParentSpan().set_end_time_unix_nano(
                    curTimeStampNano);

                spanTree.AddSpanSubTree(std::move(subSpans));
                continue;
            }

            *spanTree.GetParentSpan().Addevents() =
                ProcessRegularItem(item, ReferenceTimeCycle);
        }

        spanTree.GetParentSpan().set_start_time_unix_nano(
            GetTimestampInNanoSeconds(ReferenceTimeCycle, firstItem));
        spanTree.GetParentSpan().set_end_time_unix_nano(
            GetTimestampInNanoSeconds(ReferenceTimeCycle, *lastItem));

        return spanTree;
    }

    ui64 TakeSpanId()
    {
        for (;;) {
            const ui64 id = RandomNumber<ui64>();
            if (id && ReservedSpanIds.insert(id).second) {
                return id;
            }
        }
    }
};

TReferenceTimeCycle GetReferenceTimeCycle(const NLWTrace::TTrackLog& tl)
{
    TReferenceTimeCycle requestStart;
    for (TLogItemsIterationContext ctx{0, tl.Items.size()}; ctx; ctx.Next()) {
        const auto& item = tl.Items[ctx.Idx];
        if (!item.Probe) {
            continue;
        }
        const TStringBuf name = item.Probe->Event.Name;
        if (name == "Join") {
            // A joined request can carry an independent wall clock.
            ctx.ConstructSubSpanIterationContext(
                item.Params.Param[1].Get<ui64>());
            continue;
        }

        const bool sync = name == "RequestClockSync";
        if (sync ||
            (name == "RequestStarted" && !requestStart.ReferenceTimeCycle))
        {
            const auto value =
                item.GetParam(sync ? "wallTimeUs" : "requestStartTimeUs");
            if (value.GetType() == NLWTrace::PT_Ui64) {
                const ui64 us = value.GetParam().Get<ui64>();
                if (us && us <= Max<ui64>() / 1000) {
                    TReferenceTimeCycle anchor{
                        TInstant::MicroSeconds(us),
                        item.TimestampCycles};
                    if (sync) {
                        anchor.RequestStarted = requestStart.RequestStarted;
                        anchor.RequestStartTimeNs =
                            requestStart.RequestStartTimeNs;
                        return anchor;
                    }
                    requestStart = anchor;
                    requestStart.RequestStarted = &item;
                    requestStart.RequestStartTimeNs = us * 1000;
                }
            }
        }
    }

    if (requestStart.ReferenceTimeCycle) {
        return requestStart;
    }

    // Tracks without either clock sample retain the reader-time fallback.
    return {
        .ReferenceTimeStamp = TInstant::Now(),
        .ReferenceTimeCycle = GetCycleCount()};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TTraceInfo ConvertToOpenTelemetrySpans(const NLWTrace::TTrackLog& tl)
{
    TTraceInfo traceInfo;

    TLogItemsIterationContext traceItCtx{.Idx = 0, .Count = tl.Items.size()};

    traceInfo.RequestId = FindRequestId(tl, traceItCtx);
    traceInfo.DiskId = FindFirst<TString>(tl, "diskId", traceItCtx);
    // Storage media probes use ui32, whose LWTrace storage type is ui64.
    traceInfo.MediaKind = static_cast<NProto::EStorageMediaKind>(
        FindFirst<ui64>(tl, "mediaKind", traceItCtx));
    traceInfo.RequestSize = FindFirst<ui64>(tl, "requestSize", traceItCtx);

    ui64 traceId = traceInfo.RequestId;
    while (!traceId) {
        // An uncorrelated track still needs a valid, independent OTel id.
        traceId = RandomNumber<ui64>();
    }
    auto converter = TTraceConverter(
        {traceId, 0},   // traceId
        GetReferenceTimeCycle(tl));

    traceInfo.Spans =
        TSpanTree::ExtractSpans(converter.ProcessItemsToSpanTree(tl));

    AddDiagnosticSpans(traceInfo.Spans);
    return traceInfo;
}

}   // namespace NCloud
