#include "request_queue.h"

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
    , Config(config)
    , Counters(std::move(counters))
{}

NProto::TError TRequestQueue::CheckRequest(ui64 bytes) const
{
    if (bytes > Config.MaxInflightBytes) {
        ++*Counters.ByteBudgetExceeded;
        return MakeError(
            E_REJECTED,
            "IC V2 data request exceeds the byte budget");
    }
    if (State.load().Phase == EPhase::Stopping) {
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
        if (State.load().Phase == EPhase::Stopping) {
            return closed.GetFuture();
        }
        SetPhase(EPhase::Stopping);
        pending.swap(Pending);
        TryFinishStop();
    }

    for (auto& item: pending) {
        Counters.PostponedTimeUs->Add(item.GetWaitTimeUs());
        item.Request.Complete({});
    }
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
    if (TryAcquire(request.Bytes, EPhase::Ready)) {
        Send(std::move(request));
        return;
    }

    TGuard<TMutex> guard(Mutex);
    if (State.load().Phase == EPhase::Stopping) {
        auto unlock = Unguard(Mutex);
        request.Complete({});
        return;
    }

    if (Pending.empty() && !Draining) {
        SetPhase(EPhase::Queued);
    }
    Pending.push_back({.Request = std::move(request)});
    ++*Counters.PostponedRequests;
    Drain();
}

void TRequestQueue::Release(ui64 bytes)
{
    Counters.InflightBytes->Add(-static_cast<i64>(bytes));
    Counters.InflightRequests->Dec();
    Bytes.fetch_sub(bytes);
    auto state = State.load();
    for (;;) {
        auto next = state;
        --next.Requests;
        if (State.compare_exchange_weak(state, next)) {
            if (next.Phase == EPhase::Queued) {
                TGuard<TMutex> guard(Mutex);
                Drain();
            } else if (next.Phase == EPhase::Stopping && !next.Requests) {
                TGuard<TMutex> guard(Mutex);
                TryFinishStop();
            }
            return;
        }
    }
}

// A queued request can complete inline even after Sender->Close().
// Wait for its callback to return before publishing shutdown.
void TRequestQueue::TryFinishStop()
{
    if (!Draining && !State.load().Requests) {
        auto unlock = Unguard(Mutex);
        Idle.TrySetValue();
    }
}

// Only the queue owner changes the phase under Mutex. Concurrent
// completions can still change the number of admitted requests.
void TRequestQueue::SetPhase(EPhase phase)
{
    auto state = State.load();
    while (!State.compare_exchange_weak(
        state,
        TState{.Requests = state.Requests, .Phase = phase}))
    {
    }
}

bool TRequestQueue::TryAcquire(ui64 bytes, EPhase phase)
{
    auto state = State.load();
    if (state.Phase != phase) {
        return false;
    }

    auto used = Bytes.load();
    while (bytes) {
        if (bytes > Config.MaxInflightBytes - used) {
            return false;
        }
        if (Bytes.compare_exchange_weak(used, used + bytes)) {
            break;
        }
    }

    // The phase and slot count must change atomically so a new request
    // cannot bypass the queue. Submit retries the head after a rollback.
    for (;;) {
        if (state.Phase != phase ||
            state.Requests == Config.MaxInflightRequests)
        {
            Bytes.fetch_sub(bytes);
            return false;
        }
        auto next = state;
        ++next.Requests;
        if (State.compare_exchange_weak(state, next)) {
            ++*Counters.InflightRequests;
            Counters.InflightBytes->Add(static_cast<i64>(bytes));
            return true;
        }
    }
}

void TRequestQueue::Send(TPreparedRequest request)
{
    Sender->Request(std::move(request.Event), request.Timeout)
        .Subscribe(std::move(request.Complete));
}

void TRequestQueue::Drain()
{
    if (Draining || Pending.empty()) {
        return;
    }

    // Synchronous completions may reenter Drain while Send runs.
    Draining = true;
    while (!Pending.empty() &&
           TryAcquire(Pending.front().Request.Bytes, EPhase::Queued))
    {
        auto item = std::move(Pending.front());
        Pending.pop_front();
        Counters.PostponedTimeUs->Add(item.GetWaitTimeUs());
        auto unlock = Unguard(Mutex);
        Send(std::move(item.Request));
    }
    Draining = false;
    if (State.load().Phase == EPhase::Stopping) {
        TryFinishStop();
    } else if (Pending.empty()) {
        SetPhase(EPhase::Ready);
    }
}

}   // namespace NCloud::NBlockStore::NIcV2
