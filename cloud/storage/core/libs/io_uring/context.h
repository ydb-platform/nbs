#pragma once

#include <cloud/storage/core/libs/common/file_io_stats.h>
#include <cloud/storage/core/libs/common/public.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>
#include <util/system/thread.h>

#include <liburing.h>

#include <type_traits>

namespace NCloud::NIoUring {

////////////////////////////////////////////////////////////////////////////////

// TStats is TFileIOStats to collect statistics or TFileIOStatsStub not to
template <typename TStats>
class TContext final
{
private:
    io_uring Ring = {};

    const std::shared_ptr<TStats> Stats;

    ITaskQueuePtr SubmissionThread;
    TThread CompletionThread;
    bool PropagateAffinityToKernelWorkers = false;

    NThreading::TFuture<void> Started;

public:
    static constexpr ui32 DefaultSubmissionQueueEntries = 1024;

    struct TParams
    {
        TString SubmissionThreadName = "IO.SQ";
        TString CompletionThreadName = "IO.CQ";

        ui32 SubmissionQueueEntries = DefaultSubmissionQueueEntries;

        ui32 MaxKernelWorkersCount = 0;

        // Share kernel worker threads with `WqOwner`
        TContext* WqOwner = nullptr;

        bool PropagateAffinityToKernelWorkers = false;
        ui32 Flags = 0;

        // If not set, the context creates its own TStats: with TFileIOStats
        // the statistics are then collected but not published
        std::shared_ptr<TStats> Stats;
    };

    explicit TContext(TParams params);

    TContext(TContext&&) = delete;
    TContext(const TContext&&) = delete;

    TContext& operator = (TContext&&) = delete;
    TContext& operator = (const TContext&&) = delete;

    ~TContext();

    void Start();
    void Stop();

    void AsyncWrite(
        int fd,
        TArrayRef<const char> buffer,
        ui64 offset,
        TFileIOCompletion* completion,
        ui32 sqeFlags = 0,
        ui32 rwFlags = 0);

    void AsyncRead(
        int fd,
        TArrayRef<char> buffer,
        ui64 offset,
        TFileIOCompletion* completion,
        ui32 flags = 0);

    void AsyncWriteV(
        int fd,
        TArrayRef<const TArrayRef<const char>> buffer,
        ui64 offset,
        TFileIOCompletion* completion,
        ui32 sqeFlags = 0,
        ui32 rwFlags = 0);

    void AsyncReadV(
        int fd,
        TArrayRef<const TArrayRef<char>> buffer,
        ui64 offset,
        TFileIOCompletion* completion,
        ui32 flags = 0);

    // Completes the operation with `res` through the ring without any I/O.
    // Not accounted, so only available without statistics
    void PostCompletion(TFileIOCompletion* completion, int res)
        requires std::is_same_v<TStats, TFileIOStatsStub>;

private:
    // Called before queueing to the submission thread, so that the operation
    // time includes the queue wait
    TFileIOCompletion* StartRequest(
        EFileIORequest request,
        TFileIOCompletion* completion);

    void Reject(EFileIORequest request, TFileIOCompletion* completion);

    void SubmitIO(
        int op,
        int fd,
        const void* addr,
        ui32 len,
        ui64 offset,
        TFileIOCompletion* completion,
        ui32 sqeFlags,
        ui32 rwFlags = 0);

    void AsyncIO(
        int op,
        int fd,
        const void* addr,
        ui32 len,
        ui64 offset,
        TFileIOCompletion* completion,
        ui32 sqeFlags,
        ui32 rwFlags = 0);

    void SubmitMsg(TFileIOCompletion* completion, int res);
    void SubmitStopSignal();
    void ProcessCompletion(io_uring_cqe* cqe);
    void CompletionThreadProc(const TString& threadName);
};

}   // namespace NCloud::NIoUring
