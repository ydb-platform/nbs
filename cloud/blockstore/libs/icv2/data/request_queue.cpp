#include "request_queue.h"

#include <util/generic/utility.h>
#include <util/system/guard.h>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

i64 TRequestQueue::TPendingRequest::GetWaitTimeUs() const
{
    return static_cast<i64>((TMonotonic::Now() - EnqueuedAt).MicroSeconds());
}

////////////////////////////////////////////////////////////////////////////////

TRequestQueue::TRequestQueue(
    IDataRequestSenderPtr sender,
    TDataConfig config,
    TRequestTrackerCounters counters)
    : Sender(std::move(sender))
    , MaxRequests(
          Min<ui64>(config.MaxInflightRequests, RequestsMask / OneRequest))
    , MaxBytes(Min(config.MaxInflightBytes, BytesMask))
    , Counters(std::move(counters))
{}

NProto::TError TRequestQueue::CheckRequest(ui64 bytes) const
{
    if (bytes > MaxBytes) {
        ++*Counters.ByteBudgetExceeded;
        return MakeError(
            E_REJECTED,
            "IC V2 data request exceeds the byte budget");
    }
    if (State.load() & Stopping) {
        return MakeError(E_REJECTED, "IC V2 data endpoint is stopping");
    }
    return {};
}

NThreading::TFuture<void> TRequestQueue::RequestStop()
{
    auto closed = Closed;
    TDeque<TPendingRequest> pending;
    {
        TGuard<TMutex> guard(Mutex);
        if (State.fetch_or(Stopping) & Stopping) {
            return closed.GetFuture();
        }
        pending.swap(Pending);
    }

    for (auto& item: pending) {
        Counters.PostponedTimeUs->Add(item.GetWaitTimeUs());
        item.Request.Complete({});
    }
    Drain();
    NThreading::WaitAll(Idle.GetFuture(), Sender->Close())
        .Subscribe(
            [closed](const NThreading::TFuture<void>& completed) mutable
            {
                Y_UNUSED(completed);
                closed.SetValue();
            });
    return closed.GetFuture();
}

NThreading::TFuture<void> TRequestQueue::WhenClosed() const
{
    return Closed.GetFuture();
}

void TRequestQueue::Enqueue(TPreparedRequest request)
{
    if (TryAcquire(request.Bytes, Queued | Stopping)) {
        Send(std::move(request));
        return;
    }

    TGuard<TMutex> guard(Mutex);
    if (State.load() & Stopping) {
        auto unlock = Unguard(Mutex);
        request.Complete({});
        return;
    }

    // Set Queued before the second attempt. If it fails, the budget is in use,
    // and the reply that returns it will see Queued and drain the queue.
    const bool hasQueue = (State.fetch_or(Queued) & Queued) != 0;
    if (!hasQueue && TryAcquire(request.Bytes, 0)) {
        // Nothing waits. Let new requests skip the lock again.
        State.fetch_and(~Queued);
        auto unlock = Unguard(Mutex);
        Send(std::move(request));
        return;
    }
    Pending.push_back({.Request = std::move(request)});
    ++*Counters.PostponedRequests;
}

bool TRequestQueue::TryAcquire(ui64 bytes, ui64 forbiddenFlags)
{
    auto state = State.load();
    for (;;) {
        if ((state & forbiddenFlags) ||
            (state & RequestsMask) / OneRequest >= MaxRequests ||
            bytes > MaxBytes - (state & BytesMask))
        {
            return false;
        }
        if (State.compare_exchange_weak(state, state + OneRequest + bytes)) {
            break;
        }
    }

    ++*Counters.InflightRequests;
    Counters.InflightBytes->Add(static_cast<i64>(bytes));
    return true;
}

bool TRequestQueue::Release(ui64 bytes)
{
    Counters.InflightBytes->Add(-static_cast<i64>(bytes));
    Counters.InflightRequests->Dec();
    const auto state = State.fetch_sub(OneRequest + bytes);
    return (state & (Queued | Stopping)) != 0;
}

void TRequestQueue::Send(TPreparedRequest request)
{
    TDataResponseFuture reply = SafeAsyncExecute(
        [&]
        { return Sender->Request(std::move(request.Event), request.Timeout); });
    reply.Subscribe(std::move(request.Complete));
}

void TRequestQueue::Drain()
{
    TGuard<TMutex> guard(Mutex);
    // Synchronous completions may reenter Drain while Send runs.
    if (Draining) {
        return;
    }

    Draining = true;
    while (!Pending.empty() && TryAcquire(Pending.front().Request.Bytes, 0)) {
        auto item = std::move(Pending.front());
        Pending.pop_front();
        Counters.PostponedTimeUs->Add(item.GetWaitTimeUs());
        auto unlock = Unguard(Mutex);
        Send(std::move(item.Request));
    }
    Draining = false;

    if (Pending.empty()) {
        State.fetch_and(~Queued);
    }
    const auto state = State.load();
    if ((state & Stopping) && !(state & RequestsMask)) {
        auto unlock = Unguard(Mutex);
        Idle.TrySetValue();
    }
}

}   // namespace NCloud::NBlockStore::NIcV2
