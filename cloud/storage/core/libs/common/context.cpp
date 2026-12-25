#include "context.h"

#include <cloud/storage/core/protos/throttler.pb.h>

#include <util/datetime/cputimer.h>
#include <util/system/guard.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

TCallContextBase::TCallContextBase(ui64 requestId)
    : RequestId(requestId)
{}

TRequestTime TCallContextBase::CalcRequestTime(ui64 nowCycles) const
{
    const ui64 startCycles = GetRequestStartedCycles();
    if (!startCycles || startCycles >= nowCycles) {
        return TRequestTime {
            .TotalTime = TDuration::Zero(),
            .ExecutionTime = TDuration::Zero(),
        };
    }

    TRequestTime requestTime;
    requestTime.TotalTime = CyclesToDurationSafe(nowCycles - startCycles);

    const ui64 postponeStart = AtomicGet(PostponeTsCycles);
    if (postponeStart && startCycles < postponeStart && postponeStart < nowCycles) {
        nowCycles = postponeStart;
    }

    const auto backoffTime = Time(EProcessingStage::Backoff);

    auto responseSentCycles = GetResponseSentCycles();
    auto responseDuration = CyclesToDurationSafe(
        (responseSentCycles ? responseSentCycles : nowCycles) - startCycles);

    // Take one snapshot across a concurrent reply. Query the volume outside
    // the lock so its predictor cannot block the reply handler.
    TPostponePrediction prediction;
    with_lock (ThrottlerLock) {
        prediction = PostponePrediction;
        requestTime.ExecutionTime =
            responseDuration - Time(EProcessingStage::Postponed) - backoffTime -
            Time(EProcessingStage::Shaping);
    }
    requestTime.ExecutionTime -= prediction.GetDuration();

    return requestTime;
}

TDuration TCallContextBase::TPostponePrediction::GetDuration() const
{
    return Provider ? Provider->GetPossiblePostponeDuration() : FixedDuration;
}

TDuration TCallContextBase::GetPossiblePostponeDuration() const
{
    TPostponePrediction prediction;
    with_lock (ThrottlerLock) {
        prediction = PostponePrediction;
    }
    return prediction.GetDuration();
}

void TCallContextBase::SetPossiblePostponeDuration(TDuration d)
{
    with_lock (ThrottlerLock) {
        PostponePrediction = {.FixedDuration = d};
    }
}

void TCallContextBase::SetPostponeTimeProvider(
    std::shared_ptr<const IPostponeTimeProvider> provider)
{
    with_lock (ThrottlerLock) {
        PostponePrediction = {.Provider = std::move(provider)};
    }
}

void TCallContextBase::ConsumeThrottlerInfo(NProto::TThrottlerInfo& info)
{
    with_lock (ThrottlerLock) {
        AddTime(
            EProcessingStage::Postponed,
            TDuration::MicroSeconds(info.GetDelay()));
        AddTime(
            EProcessingStage::Shaping,
            TDuration::MicroSeconds(info.GetShapingDelay()));
        PostponePrediction = {};
    }
    info.SetDelay(0);
    info.SetShapingDelay(0);
}

ui64 TCallContextBase::GetRequestStartedCycles() const
{
    return AtomicGet(RequestStartedCycles);
}

void TCallContextBase::SetRequestStartedCycles(ui64 cycles)
{
    AtomicSet(RequestStartedCycles, cycles);
}

TInstant TCallContextBase::GetPostponeTs() const
{
    return PostponeTs;
}

void TCallContextBase::SetPostponeTs(TInstant ts)
{
    PostponeTs = ts;
}

ui64 TCallContextBase::GetResponseSentCycles() const
{
    return AtomicGet(ResponseSentCycles);
}

void TCallContextBase::SetResponseSentCycles(ui64 cycles)
{
    AtomicSet(ResponseSentCycles, cycles);
}

void TCallContextBase::Postpone(ui64 nowCycles)
{
    Y_DEBUG_ABORT_UNLESS(
        AtomicGet(PostponeTsCycles) == 0,
        "Request was not advanced.");
    Y_DEBUG_ABORT_UNLESS(nowCycles > 0);
    AtomicSet(PostponeTsCycles, nowCycles);
}

TDuration TCallContextBase::Advance(ui64 nowCycles)
{
    const auto start = AtomicGet(PostponeTsCycles);
    Y_DEBUG_ABORT_UNLESS(start != 0, "Request was not postponed.");

    const auto delay = CyclesToDurationSafe(nowCycles - start);
    AddTime(EProcessingStage::Postponed, delay);
    AtomicSet(PostponeTsCycles, 0);

    return delay;
}

TDuration TCallContextBase::Time(EProcessingStage stage) const
{
    return TDuration::MicroSeconds(AtomicGet(Stage2Time[static_cast<int>(stage)]));
}

void TCallContextBase::AddTime(EProcessingStage stage, TDuration d)
{
    AtomicAdd(Stage2Time[static_cast<int>(stage)], d.MicroSeconds());
}

}   // namespace NCloud
