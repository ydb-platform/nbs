#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/context.h>

#include <atomic>
#include <optional>

namespace NCloud::NBlockStore::NProto {
class TResponseHeaders;
}

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct TCallContext final: public TCallContextBase
{
private:
    static constexpr i64 LatencyTimingIncomplete = -1;
    std::atomic<i64> LatencyThrottleUs{0};
    std::atomic<bool> LatencyTimingRequested{false};
    std::atomic<bool> SilenceRetriableErrors{false};
    std::atomic<bool> HasUncountableRejects{false};

public:
    TCallContext(ui64 requestId = 0);

    // Re-enabling cannot reset accumulated waits or incomplete timing.
    void EnableLatencyTiming();

    bool IsLatencyTimingEnabled() const;

    std::optional<TDuration> GetLatencyThrottleDelay() const;

    void AddLatencyThrottleDelay(TDuration delay);
    void MarkLatencyTimingIncomplete();
    void ConsumeLatencyTiming(NProto::TResponseHeaders& headers);

    bool GetSilenceRetriableErrors() const;
    void SetSilenceRetriableErrors(bool silence);

    bool GetHasUncountableRejects() const;
    void SetHasUncountableRejects();
};

////////////////////////////////////////////////////////////////////////////////

TCallContextPtr CreateCallContext(ui64 requestId = 0);

////////////////////////////////////////////////////////////////////////////////

TCallContextPtr ToBlockStoreCallContext(TCallContextBasePtr callContext);

}   // namespace NCloud::NBlockStore
