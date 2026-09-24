#include "file_io_stats.h"

#include <util/datetime/cputimer.h>
#include <util/string/cast.h>

namespace NCloud {

namespace {

// Single-writer increment: a plain add instead of a locked fetch_add
void Add(std::atomic<ui64>& counter, ui64 value)
{
    counter.store(
        counter.load(std::memory_order_relaxed) + value,
        std::memory_order_relaxed);
}

}   // namespace

TStringBuf GetFileIORequestName(EFileIORequest request)
{
    if (request == EFileIORequest::Read) {
        return "ReadBlocks";
    }

    Y_DEBUG_ABORT_UNLESS(request == EFileIORequest::Write);
    return "WriteBlocks";
}

ui64 TFileIOStats::RequestStarted(EFileIORequest request)
{
    Submit[static_cast<size_t>(request)].Started.fetch_add(
        1,
        std::memory_order_relaxed);

    return GetCycleCount();
}

void TFileIOStats::RequestRejected(EFileIORequest request)
{
    Submit[static_cast<size_t>(request)].Rejected.fetch_add(
        1,
        std::memory_order_relaxed);
}

void TFileIOStats::RequestCompleted(
    EFileIORequest request,
    ui64 startCycles,
    ui64 bytesTransferred,
    bool failed)
{
    CheckCompletionThread();

    auto& counters = Completion[static_cast<size_t>(request)];

    if (failed) {
        Add(counters.Errors, 1);
        return;
    }

    const ui64 time =
        CyclesToDurationSafe(GetCycleCount() - startCycles).MicroSeconds();

    Add(counters.Count, 1);
    Add(counters.Time, time);
    Add(counters.RequestBytes, bytesTransferred);

    // Races with ResetMaxTime: a sample may move to the adjacent interval or be
    // lost, which is acceptable for a maximum
    auto& maxTime = MaxTime[static_cast<size_t>(request)].Value;
    if (maxTime.load(std::memory_order_relaxed) < time) {
        maxTime.store(time, std::memory_order_relaxed);
    }
}

TFileIORequestStats TFileIOStats::GetStats(EFileIORequest request) const
{
    const auto& submit = Submit[static_cast<size_t>(request)];
    const auto& counters = Completion[static_cast<size_t>(request)];

    TFileIORequestStats stats{
        .Count = counters.Count.load(std::memory_order_relaxed),
        .Errors = counters.Errors.load(std::memory_order_relaxed) +
                  submit.Rejected.load(std::memory_order_relaxed),
        .Time = counters.Time.load(std::memory_order_relaxed),
        .RequestBytes = counters.RequestBytes.load(std::memory_order_relaxed),
    };

    // Load Started last, so that InProgress errs on the high side
    std::atomic_thread_fence(std::memory_order_acquire);
    const ui64 started = submit.Started.load(std::memory_order_relaxed);
    const ui64 finished = stats.Count + stats.Errors;
    stats.InProgress = started > finished ? started - finished : 0;

    return stats;
}

ui64 TFileIOStats::ResetMaxTime(EFileIORequest request)
{
    return MaxTime[static_cast<size_t>(request)].Value.exchange(
        0,
        std::memory_order_relaxed);
}

void TFileIOStats::CheckCompletionThread()
{
#ifndef NDEBUG
    const TThread::TId current = TThread::CurrentThreadId();
    TThread::TId expected = 0;
    if (!CompletionThreadId.compare_exchange_strong(expected, current)) {
        Y_ABORT_UNLESS(
            expected == current,
            "file I/O operations are completed from more than one thread");
    }
#endif
}

TFileIOStatsPtr TFileIOStatsRegistry::Register(const TString& backend)
{
    auto stats = std::make_shared<TFileIOStats>();

    with_lock (Lock) {
        const ui32 id = NextServiceIds[backend]++;
        Entries.push_back({
            .Backend = backend,
            .ServiceId = ToString(id),
            .Stats = stats,
        });
    }

    return stats;
}

TVector<TFileIOStatsEntry> TFileIOStatsRegistry::GetEntries(size_t offset)
{
    with_lock (Lock) {
        if (offset >= Entries.size()) {
            return {};
        }

        return {Entries.begin() + offset, Entries.end()};
    }
}

TFileIOStatsPtr RegisterFileIOStats(
    const TFileIOStatsRegistryPtr& registry,
    const TString& backend)
{
    return registry ? registry->Register(backend)
                    : std::make_shared<TFileIOStats>();
}

}   // namespace NCloud
