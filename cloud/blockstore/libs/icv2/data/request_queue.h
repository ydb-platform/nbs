#pragma once

#include "config.h"
#include "counters.h"
#include "request_sender.h"

#include <library/cpp/threading/future/future.h>

#include <util/generic/deque.h>
#include <util/system/mutex.h>

#include <atomic>
#include <functional>
#include <memory>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// One queue per endpoint. With no backlog, Submit reserves a request slot
// and the data bytes without taking the queue lock. If either limit is full,
// new requests wait in FIFO order. Release returns both resources and starts
// requests until the head no longer fits. A single caller drains the queue,
// so inline replies cannot start a second drain.
// RequestStop cancels waiting requests and closes the sender. Keep the queue
// alive until WhenClosed is ready.
class TRequestQueue final
{
public:
    struct TRequest
    {
        ui64 Bytes;
        std::unique_ptr<NActors::IEventBase> Event;
        TDuration Timeout;
        // An empty future cancels a request that never acquired a slot.
        std::function<void(const TDataResponseFuture&)> Complete;
    };

private:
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
    TDeque<TRequest> Pending;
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
    void Submit(TRequest request);

    // Call once per initialized reply before delivering the result.
    void Release(ui64 bytes);

    NThreading::TFuture<void> RequestStop();
    [[nodiscard]] NThreading::TFuture<void> WhenClosed() const;

private:
    // Called with Mutex held. May release it temporarily.
    void TryFinishStop();
    void SetPhase(EPhase phase);
    bool TryAcquire(ui64 bytes, EPhase phase);
    void Send(TRequest request);
    // Called with Mutex held. May release it temporarily.
    void Drain();
};

}   // namespace NCloud::NBlockStore::NIcV2
