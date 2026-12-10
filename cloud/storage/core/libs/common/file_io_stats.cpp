#include "file_io_stats.h"

#include "file_io_service.h"

#include <util/datetime/cputimer.h>
#include <util/string/cast.h>

namespace NCloud {

namespace {

// relaxed load and store is faster than a locked fetch_add
void SingleWriterAdd(std::atomic<ui64>& counter, ui64 value)
{
    counter.store(
        counter.load(std::memory_order_relaxed) + value,
        std::memory_order_relaxed);
}

}   // namespace

void TFileIOStats::RequestStarted(
    EFileIORequest request,
    TFileIOCompletion& completion)
{
    Submit[static_cast<size_t>(request)].Started.fetch_add(
        1,
        std::memory_order_relaxed);

    completion.StartCycles = GetCycleCount();
}

void TFileIOStats::RequestRejected(EFileIORequest request)
{
    Submit[static_cast<size_t>(request)].Rejected.fetch_add(
        1,
        std::memory_order_relaxed);
}

void TFileIOStats::RequestFailed(EFileIORequest request)
{
    SingleWriterAdd(Completion[static_cast<size_t>(request)].Errors, 1);
}

void TFileIOStats::RequestCompleted(
    EFileIORequest request,
    ui64 startCycles,
    ui64 bytesTransferred)
{
    auto& counters = Completion[static_cast<size_t>(request)];

    const ui64 time =
        CyclesToDurationSafe(GetCycleCount() - startCycles).MicroSeconds();

    SingleWriterAdd(counters.Count, 1);
    SingleWriterAdd(counters.Time, time);
    SingleWriterAdd(counters.RequestBytes, bytesTransferred);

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

TFileIOStatsPtr TFileIOStatsRegistry::Register(
    const TString& backend,
    ui32 serviceId)
{
    auto stats = std::make_shared<TFileIOStats>();

    with_lock (Lock) {
        Entries.push_back({
            .Backend = backend,
            .ServiceId = ToString(serviceId),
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

}   // namespace NCloud
