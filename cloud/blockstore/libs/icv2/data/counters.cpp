#include "counters.h"

namespace NCloud::NBlockStore::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

TRequestCountersPtr MakeRequestCounters(
    const NMonitoring::TDynamicCountersPtr& counters,
    const TString& kind,
    const TRequestCounters& common,
    bool withBytes)
{
    auto result = std::make_shared<TRequestCounters>(common);
    result->Requests = counters->GetCounter(kind + "Requests", true);
    result->Errors = counters->GetCounter(kind + "Errors", true);
    if (withBytes) {
        result->Bytes = counters->GetCounter(kind + "Bytes", true);
    }
    return result;
}

enum class ESide
{
    Outgoing,
    Incoming,
    Stub,
};

TDataPlaneCounters MakeDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters,
    ESide side)
{
    const TString direction = side == ESide::Outgoing ? "Outgoing" : "Incoming";
    const bool incoming = side != ESide::Outgoing;
    const bool outgoing = side != ESide::Incoming;

    TDataPlaneCounters result;
    TRequestCounters common;
    common.Timeouts = counters->GetCounter(direction + "RequestTimeouts", true);
    common.Rejected = counters->GetCounter(direction + "RequestRejected", true);
    common.Unavailable =
        counters->GetCounter(direction + "RequestUnavailable", true);
    if (incoming) {
        common.ReplyErrors = counters->GetCounter("IncomingReplyErrors", true);
    }
    result.Read =
        MakeRequestCounters(counters, direction + "Read", common, true);
    result.Write =
        MakeRequestCounters(counters, direction + "Write", common, true);
    result.Zero =
        MakeRequestCounters(counters, direction + "Zero", common, false);

    auto& tracker = result.Tracker;
    tracker.InflightRequests =
        counters->GetCounter(direction + "InflightRequests", false);
    tracker.InflightBytes =
        counters->GetCounter(direction + "InflightBytes", false);
    tracker.ByteBudgetExceeded =
        counters->GetCounter(direction + "ByteBudgetExceeded", true);
    if (incoming) {
        tracker.AdmissionLimitReached =
            counters->GetCounter("IncomingAdmissionLimitReached", true);
    }
    if (outgoing) {
        tracker.PostponedRequests =
            counters->GetCounter("OutgoingPostponedRequests", true);
        tracker.PostponedTimeUs =
            counters->GetCounter("OutgoingPostponedTimeUs", true);
    }
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void CountError(const TRequestCounters& counters, const NProto::TError& error)
{
    ++*counters.Errors;
    switch (error.GetCode()) {
        case E_TIMEOUT:
            ++*counters.Timeouts;
            break;
        case E_REJECTED:
            ++*counters.Rejected;
            break;
        case E_UNAVAILABLE:
            ++*counters.Unavailable;
            break;
        default:
            break;
    }
}

void CountBytes(const TRequestCounters& counters, ui64 bytes)
{
    if (counters.Bytes) {
        counters.Bytes->Add(static_cast<i64>(bytes));
    }
}

TDataPlaneCounters MakeOutgoingDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    return MakeDataCounters(counters, ESide::Outgoing);
}

TDataPlaneCounters MakeIncomingDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    return MakeDataCounters(counters, ESide::Incoming);
}

TDataPlaneCounters CreateDataCountersStub()
{
    return MakeDataCounters(
        MakeIntrusive<NMonitoring::TDynamicCounters>(),
        ESide::Stub);
}

}   // namespace NCloud::NBlockStore::NIcV2
