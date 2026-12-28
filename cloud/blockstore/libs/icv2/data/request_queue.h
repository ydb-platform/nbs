#pragma once

#include "config.h"
#include "counters.h"
#include "request_sender.h"

#include <library/cpp/threading/future/future.h>
#include <library/cpp/time_provider/monotonic.h>

#include <util/generic/deque.h>
#include <util/system/mutex.h>

#include <atomic>
#include <functional>
#include <memory>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Create one queue per endpoint with make_shared. With no backlog,
// Submit reserves a slot and bytes without taking the queue lock.
// When either limit is full, requests wait in FIFO order. Replies start
// requests until the head no longer fits. A single caller drains the queue,
// so inline replies cannot start a second drain.
// RequestStop cancels waiting requests and closes the sender. Keep the queue
// alive until WhenClosed is ready.
class TRequestQueue final: public std::enable_shared_from_this<TRequestQueue>
{
public:
    struct TRequest
    {
        ui64 Bytes;
        std::unique_ptr<NActors::IEventBase> Event;
        TDuration Timeout;
        TRequestCountersPtr Counters;
    };

private:
    struct TPreparedRequest
    {
        ui64 Bytes;
        std::unique_ptr<NActors::IEventBase> Event;
        TDuration Timeout;
        // An empty future cancels a request that never acquired a slot.
        std::function<void(const TDataResponseFuture&)> Complete;
    };

    struct TPendingRequest
    {
        const TMonotonic EnqueuedAt = TMonotonic::Now();
        TPreparedRequest Request;

        [[nodiscard]] i64 GetWaitTimeUs() const;
    };

    enum class EPhase : ui32
    {
        Ready,
        Queued,
        Stopping,
    };

    struct TState
    {
        ui32 Requests;
        EPhase Phase;
    };

    static_assert(std::atomic<TState>::is_always_lock_free);

    const IDataRequestSenderPtr Sender;
    const TDataConfig Config;
    const TRequestTrackerCounters Counters;

    std::atomic<TState> State{TState{.Requests = 0, .Phase = EPhase::Ready}};
    std::atomic<ui64> Bytes = 0;
    TMutex Mutex;
    TDeque<TPendingRequest> Pending;
    bool Draining = false;
    NThreading::TPromise<void> Idle = NThreading::NewPromise<void>();
    NThreading::TPromise<void> Closed = NThreading::NewPromise<void>();

public:
    TRequestQueue(
        IDataRequestSenderPtr sender,
        TDataConfig config,
        TRequestTrackerCounters counters);

    // Check before copying the payload. Submit only requests that fit.
    [[nodiscard]] NProto::TError CheckRequest(ui64 bytes) const;

    // Process the reply while the budget is held. The queue releases it
    // before making the returned future ready.
    template <typename TResponse>
    NThreading::TFuture<TResponse> Submit(TRequest request, auto decode)
    {
        auto promise = NThreading::NewPromise<TResponse>();
        auto future = promise.GetFuture();
        Enqueue({
            .Bytes = request.Bytes,
            .Event = std::move(request.Event),
            .Timeout = request.Timeout,
            .Complete =
                [queue = shared_from_this(),
                 bytes = request.Bytes,
                 counters = std::move(request.Counters),
                 decode = std::move(decode),
                 promise = std::move(promise)]   //
            (TDataResponseFuture reply) mutable
            {
                auto response = SafeExecute<TResponse>(
                    [&]() -> TResponse
                    {
                        if (!reply.Initialized()) {
                            return TErrorResponse(
                                E_REJECTED,
                                "IC V2 data endpoint is stopping");
                        }
                        auto result = reply.ExtractValue();
                        if (HasError(result.GetError())) {
                            return TErrorResponse(result.GetError());
                        }
                        return decode(result.GetResult());
                    });
                if (HasError(response.GetError())) {
                    CountError(*counters, response.GetError());
                } else {
                    CountBytes(*counters, bytes);
                }
                const bool needDrain =
                    reply.Initialized() && queue->Release(bytes);
                // Drain can complete the entire backlog inline.
                promise.SetValue(std::move(response));
                if (needDrain) {
                    TGuard<TMutex> guard(queue->Mutex);
                    queue->Drain();
                }
            },
        });
        return future;
    }

    NThreading::TFuture<void> RequestStop();
    [[nodiscard]] NThreading::TFuture<void> WhenClosed() const;

private:
    void Enqueue(TPreparedRequest request);
    // Returns true if the caller should drain after publishing the result.
    [[nodiscard]] bool Release(ui64 bytes);
    // Called with Mutex held. May release it temporarily.
    void TryFinishStop();
    void SetPhase(EPhase phase);
    bool TryAcquire(ui64 bytes, EPhase phase);
    void Send(TPreparedRequest request);
    // Called with Mutex held. May release it temporarily.
    void Drain();
};

}   // namespace NCloud::NBlockStore::NIcV2
