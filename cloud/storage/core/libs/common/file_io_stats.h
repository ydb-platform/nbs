#pragma once

#include "public.h"

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/mutex.h>
#include <util/system/thread.h>

#include <array>
#include <atomic>

namespace NCloud {

enum class EFileIORequest: ui8
{
    Read,
    Write,
    MAX
};

constexpr size_t FileIORequestCount = static_cast<size_t>(EFileIORequest::MAX);

TStringBuf GetFileIORequestName(EFileIORequest request);

struct TFileIORequestStats
{
    // Successfully completed operations
    ui64 Count = 0;
    // Operations that failed or were rejected by the backend
    ui64 Errors = 0;
    // Sum of elapsed times of successful operations, in microseconds
    ui64 Time = 0;
    // Sum of bytes transferred by successful operations
    ui64 RequestBytes = 0;
    // Started operations that have not completed yet
    ui64 InProgress = 0;
};

// Statistics of a single file I/O backend instance.
//
// RequestCompleted must always be called from the same thread (the backend's
// completion thread; verified in debug builds), so that it can use plain
// stores instead of atomic read-modify-write operations. The other methods can
// be called from any thread.
class TFileIOStats
{
private:
    // Written from the submitting threads
    struct alignas(64) TSubmitCounters
    {
        std::atomic<ui64> Started = 0;
        std::atomic<ui64> Rejected = 0;
    };

    // Written from the completion thread only
    struct alignas(64) TCompletionCounters
    {
        std::atomic<ui64> Count = 0;
        std::atomic<ui64> Errors = 0;
        std::atomic<ui64> Time = 0;
        std::atomic<ui64> RequestBytes = 0;
    };

    // Written from the completion thread and reset by the publisher
    struct alignas(64) TMaxTime
    {
        std::atomic<ui64> Value = 0;
    };

    std::array<TSubmitCounters, FileIORequestCount> Submit;
    std::array<TCompletionCounters, FileIORequestCount> Completion;
    std::array<TMaxTime, FileIORequestCount> MaxTime;

#ifndef NDEBUG
    std::atomic<TThread::TId> CompletionThreadId = 0;
#endif

public:
    // Returns the start timestamp (in cycles) of the operation
    ui64 RequestStarted(EFileIORequest request);

    // The operation failed on submission, before reaching the completion thread
    void RequestRejected(EFileIORequest request);

    void RequestCompleted(
        EFileIORequest request,
        ui64 startCycles,
        ui64 bytesTransferred,
        bool failed);

    [[nodiscard]] TFileIORequestStats GetStats(EFileIORequest request) const;

    // Returns the maximum time (in microseconds) since the previous call
    ui64 ResetMaxTime(EFileIORequest request);

private:
    void CheckCompletionThread();
};

// Replaces TFileIOStats in the backends created without a statistics registry,
// so that they pay nothing for the accounting
struct TNoFileIOStats
{
    ui64 RequestStarted(EFileIORequest /*request*/)
    {
        return 0;
    }

    void RequestRejected(EFileIORequest /*request*/)
    {}

    void RequestCompleted(
        EFileIORequest /*request*/,
        ui64 /*startCycles*/,
        ui64 /*bytesTransferred*/,
        bool /*failed*/)
    {}
};

struct TFileIOStatsEntry
{
    TString Backend;
    TString ServiceId;
    TFileIOStatsPtr Stats;
};

// Process-wide registry of file I/O backend instances' statistics
class TFileIOStatsRegistry
{
private:
    TMutex Lock;
    TVector<TFileIOStatsEntry> Entries;
    THashMap<TString, ui32> NextServiceIds;

public:
    // Creates statistics with a service id unique among the backend instances
    TFileIOStatsPtr Register(const TString& backend);

    // Returns the entries after the first `offset` ones. Entries are never
    // removed, so `offset` stays valid between calls.
    TVector<TFileIOStatsEntry> GetEntries(size_t offset = 0);
};

}   // namespace NCloud
