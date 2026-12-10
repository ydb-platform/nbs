#pragma once

#include "public.h"

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/mutex.h>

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
// RequestFailed and RequestCompleted must be called from a single thread,
// so that they can use plain stores instead of atomic read-modify-write.
// The other methods can be called from any thread.
class TFileIOStats
{
private:
    // Written from the submitting threads
    struct TSubmitCounters
    {
        std::atomic<ui64> Started = 0;
        std::atomic<ui64> Rejected = 0;
    };

    // Written from the completion thread only
    struct TCompletionCounters
    {
        std::atomic<ui64> Count = 0;
        std::atomic<ui64> Errors = 0;
        std::atomic<ui64> Time = 0;
        std::atomic<ui64> RequestBytes = 0;
    };

    // Written from the completion thread and reset by the publisher
    struct TMaxTime
    {
        std::atomic<ui64> Value = 0;
    };

    Y_CACHE_ALIGNED std::array<TSubmitCounters, FileIORequestCount> Submit;
    Y_CACHE_ALIGNED std::array<TCompletionCounters, FileIORequestCount>
        Completion;
    Y_CACHE_ALIGNED std::array<TMaxTime, FileIORequestCount> MaxTime;

public:
    void RequestStarted(
        EFileIORequest request,
        TFileIOCompletion& completion);

    void RequestRejected(EFileIORequest request);

    void RequestFailed(EFileIORequest request);

    void RequestCompleted(
        EFileIORequest request,
        ui64 startCycles,
        ui64 bytesTransferred);

    [[nodiscard]] TFileIORequestStats GetStats(EFileIORequest request) const;

    // Returns the maximum time (in microseconds) since the previous call
    ui64 ResetMaxTime(EFileIORequest request);
};

// Replaces TFileIOStats in the backends created without a statistics registry,
// so that they pay nothing for the accounting
struct TFileIOStatsStub
{
    void RequestStarted(
        EFileIORequest /*request*/,
        TFileIOCompletion& /*completion*/)
    {}

    void RequestRejected(EFileIORequest /*request*/)
    {}

    void RequestFailed(EFileIORequest /*request*/)
    {}

    void RequestCompleted(
        EFileIORequest /*request*/,
        ui64 /*startCycles*/,
        ui64 /*bytesTransferred*/)
    {}
};

struct TFileIOStatsEntry
{
    TString Backend;
    TString ServiceId;
    TFileIOStatsPtr Stats;
};

class TFileIOStatsRegistry
{
private:
    TMutex Lock;
    TVector<TFileIOStatsEntry> Entries;

public:
    // The caller must guarantee that `serviceId` is unique among the
    // registered instances of `backend`
    TFileIOStatsPtr Register(const TString& backend, ui32 serviceId);

    // Returns the entries after the first `offset` ones. Entries are never
    // removed, so `offset` stays valid between calls.
    TVector<TFileIOStatsEntry> GetEntries(size_t offset = 0);
};

}   // namespace NCloud
