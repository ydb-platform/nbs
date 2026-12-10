#include "context.h"

#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread.h>
#include <cloud/storage/core/libs/common/thread_pool.h>

#include <util/string/builder.h>
#include <util/system/error.h>
#include <util/system/sanitizers.h>

#include <bit>
#include <type_traits>

namespace NCloud::NIoUring {

namespace {

////////////////////////////////////////////////////////////////////////////////

const TDuration DefaultTimeout = TDuration::Minutes(1);

// A CQE doesn't carry the opcode, so the request type is kept in the lowest bit
// of the user data, which is free since completions are 8-byte aligned
constexpr ui64 WriteRequestTag = 1;

static_assert(alignof(TFileIOCompletion) > WriteRequestTag);

ui64 MakeUserData(TFileIOCompletion* completion, EFileIORequest request)
{
    const auto data = std::bit_cast<ui64>(completion);
    return request == EFileIORequest::Write ? data | WriteRequestTag : data;
}

TFileIOCompletion* GetCompletion(ui64 userData)
{
    return std::bit_cast<TFileIOCompletion*>(userData & ~WriteRequestTag);
}

EFileIORequest GetRequestTypeFromUserData(ui64 userData)
{
    return userData & WriteRequestTag ? EFileIORequest::Write
                                      : EFileIORequest::Read;
}

// Without statistics the request type isn't needed, so the user data is just
// the completion pointer, as without the accounting
template <typename TStats>
ui64 ToUserData(TFileIOCompletion* completion, EFileIORequest request)
{
    if constexpr (std::is_same_v<TStats, TNoFileIOStats>) {
        return std::bit_cast<ui64>(completion);
    } else {
        return MakeUserData(completion, request);
    }
}

template <typename TStats>
TFileIOCompletion* FromUserData(ui64 userData)
{
    if constexpr (std::is_same_v<TStats, TNoFileIOStats>) {
        return std::bit_cast<TFileIOCompletion*>(userData);
    } else {
        return GetCompletion(userData);
    }
}

EFileIORequest GetRequestTypeFromOpcode(int op)
{
    if (op == IORING_OP_READ || op == IORING_OP_READV) {
        return EFileIORequest::Read;
    }

    Y_DEBUG_ABORT_UNLESS(op == IORING_OP_WRITE || op == IORING_OP_WRITEV);
    return EFileIORequest::Write;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError MakeSystemError(int code, TStringBuf message)
{
    return MakeError(
        MAKE_SYSTEM_ERROR(code),
        TStringBuilder() << "(" << LastSystemErrorText(code) << ") "
                         << message);
}

bool IsRetriable(int error)
{
    return error == EINTR || error == EAGAIN || error == EBUSY;
}

template <auto func, typename... Ts>
int Retry(Ts... args)
{
    const TInstant deadLine = DefaultTimeout.ToDeadLine();

    int ret = 0;
    for (;;) {
        ret = func(args...);
        if (ret >= 0 || !IsRetriable(-ret)) {
            break;
        }

        if (deadLine <= Now()) {
            break;
        }

        SpinLockPause();
    }

    return ret;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError Submit(io_uring* ring)
{
    const int ret = Retry<io_uring_submit>(ring);
    if (ret < 0) {
        return MakeSystemError(-ret, "unable to submit async IO operation");
    }

    return {};
}

NProto::TError SetMaxWorkers(io_uring* ring, ui32 bound)
{
    std::array<ui32, 2> workers{bound, 0};

    const int ret =
        Retry<io_uring_register_iowq_max_workers>(ring, workers.data());
    if (ret < 0) {
        return MakeSystemError(
            -ret,
            "unable to setup max kernel workers count");
    }

    return {};
}

NProto::TError EnableRing(io_uring* ring)
{
    const int ret = Retry<io_uring_enable_rings>(ring);
    if (ret < 0) {
        return MakeSystemError(-ret, "unable to enable the ring");
    }

    return {};
}

NProto::TError ApplyAffinityToKernelWorkers(io_uring* ring)
{
    cpu_set_t cpuset;

    int ret = sched_getaffinity(0, sizeof(cpuset), &cpuset);
    if (ret < 0) {
        return MakeSystemError(-ret, "failed to call sched_getaffinity");
    }

    // dummy enter io uring to initialize per thread io wq
    io_uring_enter(ring->enter_ring_fd, 1, 0, 0, NULL);

    ret = io_uring_register_iowq_aff(ring, sizeof(cpuset), &cpuset);
    if (ret < 0) {
        return MakeSystemError(-ret, "failed to call io_uring_register_iowq_aff");
    }

    return {};
}

NProto::TError InitRing(io_uring* ring, ui32 entries, io_uring* wqOwner, ui32 flags)
{
    io_uring_params params{
        .flags = flags | IORING_SETUP_R_DISABLED | IORING_SETUP_SINGLE_ISSUER};

    if (wqOwner) {
        params.flags |= IORING_SETUP_ATTACH_WQ;
        params.wq_fd = wqOwner->ring_fd;
    }

    for (;;) {
        const int ret = io_uring_queue_init_params(entries, ring, &params);

        if (ret == -EINVAL && params.flags & IORING_SETUP_SINGLE_ISSUER) {
            // IORING_SETUP_SINGLE_ISSUER is not supported
            params.flags &= ~IORING_SETUP_SINGLE_ISSUER;
            continue;
        }

        if (ret < 0) {
            return MakeSystemError(-ret, "io_uring_queue_init_params");
        }

        return {};
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

template <typename TStats>
TContext<TStats>::TContext(TParams params)
    : Stats(
          params.Stats ? std::move(params.Stats)
                       : std::make_shared<TStats>())
    , SubmissionThread(CreateThreadPool(params.SubmissionThreadName, 1))
    , CompletionThread(
          std::bind_front(
              &TContext::CompletionThreadProc,
              this,
              std::move(params.CompletionThreadName)))
    , PropagateAffinityToKernelWorkers(params.PropagateAffinityToKernelWorkers)
{
    const auto error = InitRing(
        &Ring,
        params.SubmissionQueueEntries,
        params.WqOwner ? &params.WqOwner->Ring : nullptr,
        params.Flags);

    Y_ABORT_IF(
        HasError(error),
        "can't initialize the ring: %s",
        FormatError(error).c_str());

    if (!params.WqOwner && params.MaxKernelWorkersCount) {
        const auto error = SetMaxWorkers(&Ring, params.MaxKernelWorkersCount);
        Y_ABORT_IF(
            HasError(error),
            "can't set max workers: %s",
            FormatError(error).c_str());
    }
}

template <typename TStats>
TContext<TStats>::~TContext()
{
    Stop();

    io_uring_queue_exit(&Ring);
    Ring = {};
}

template <typename TStats>
void TContext<TStats>::Start()
{
    SubmissionThread->Start();

    // Since IORING_SETUP_R_DISABLED and IORING_SETUP_SINGLE_ISSUER
    // are set, we must enable the ring in the context of the
    // submission thread.
    Started = SubmissionThread->Execute(
        [this]
        {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(0, &set);

            const auto error = EnableRing(&Ring);
            Y_ABORT_IF(
                HasError(error),
                "can't enable the ring: %s",
                FormatError(error).c_str());

            if (PropagateAffinityToKernelWorkers) {
                const auto error = ApplyAffinityToKernelWorkers(&Ring);
                Y_ABORT_IF(
                    HasError(error),
                    "can't apply io wq thread affinity: %s",
                    FormatError(error).c_str());
            }

            // Start the completion thread only after enabling the ring.
            CompletionThread.Start();
        });
}

template <typename TStats>
void TContext<TStats>::Stop()
{
    if (!Started.Initialized()) {
        return;
    }

    Started.Wait();
    Started = {};

    SubmissionThread->ExecuteSimple([this] { SubmitStopSignal(); });

    CompletionThread.Join();
    SubmissionThread->Stop();
}

template <typename TStats>
void TContext<TStats>::AsyncIO(
    int op,
    int fd,
    const void* addr,
    ui32 len,
    ui64 offset,
    TFileIOCompletion* completion,
    ui32 sqeFlags,
    ui32 rwFlags)
{
    SubmissionThread->ExecuteSimple(
        [=, this]
        { SubmitIO(op, fd, addr, len, offset, completion, sqeFlags, rwFlags); });
}

template <typename TStats>
TFileIOCompletion* TContext<TStats>::StartRequest(
    EFileIORequest request,
    TFileIOCompletion* completion)
{
    completion->StartCycles = Stats->RequestStarted(request);
    return completion;
}

template <typename TStats>
void TContext<TStats>::Reject(
    EFileIORequest request,
    TFileIOCompletion* completion)
{
    Stats->RequestRejected(request);
    completion->Func(completion, MakeError(E_REJECTED, "Overloaded"), 0);
}

template <typename TStats>
void TContext<TStats>::PostCompletion(
    EFileIORequest request,
    TFileIOCompletion* completion,
    int res)
{
    StartRequest(request, completion);

    SubmissionThread->ExecuteSimple(
        [=, this] { SubmitMsg(request, completion, res); });
}

template <typename TStats>
void TContext<TStats>::SubmitMsg(
    EFileIORequest request,
    TFileIOCompletion* completion,
    int res)
{
    io_uring_sqe* sqe = io_uring_get_sqe(&Ring);
    if (!sqe) {
        Reject(request, completion);
        return;
    }

    const ui64 userData = ToUserData<TStats>(completion, request);

    io_uring_prep_msg_ring(
        sqe,
        Ring.ring_fd,
        res,
        userData,
        0);   // flags
    io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS);
    io_uring_sqe_set_data64(sqe, userData);

    NSan::Release(completion);

    // TODO(sharpeye): more resilent error handling for io_uring_submit
    const auto error = Submit(&Ring);
    Y_ABORT_IF(
        HasError(error),
        "can't submit IO: %s",
        FormatError(error).c_str());
}

template <typename TStats>
void TContext<TStats>::SubmitIO(
    int op,
    int fd,
    const void* addr,
    ui32 len,
    ui64 offset,
    TFileIOCompletion* completion,
    ui32 sqeFlags,
    ui32 rwFlags)
{
    const auto request = GetRequestTypeFromOpcode(op);

    io_uring_sqe* sqe = io_uring_get_sqe(&Ring);
    if (!sqe) {
        Reject(request, completion);
        return;
    }

    io_uring_prep_rw(op, sqe, fd, addr, len, offset);
    io_uring_sqe_set_data64(sqe, ToUserData<TStats>(completion, request));
    io_uring_sqe_set_flags(sqe, sqeFlags);
    sqe->rw_flags = rwFlags;

    NSan::Release(completion);

    // TODO(sharpeye): more resilent error handling for io_uring_submit
    const auto error = Submit(&Ring);
    Y_ABORT_IF(
        HasError(error),
        "can't submit IO: %s",
        FormatError(error).c_str());
}

template <typename TStats>
void TContext<TStats>::SubmitStopSignal()
{
    for (;;) {
        io_uring_sqe* sqe = io_uring_get_sqe(&Ring);
        if (sqe) {
            io_uring_prep_nop(sqe);
            io_uring_sqe_set_data(sqe, nullptr);

            const auto error = Submit(&Ring);
            Y_ABORT_IF(
                HasError(error),
                "can't submit a stop signal: %s",
                FormatError(error).c_str());
            break;
        }

        // the submission queue is full, so we're waiting
        SpinLockPause();
    }
}

template <typename TStats>
void TContext<TStats>::ProcessCompletion(io_uring_cqe* cqe)
{
    const ui64 userData = io_uring_cqe_get_data64(cqe);
    Y_DEBUG_ABORT_UNLESS(userData);

    if (!userData) {
        return;
    }

    auto* completion = FromUserData<TStats>(userData);
    NSan::Acquire(completion);

    // the callback may destroy the completion
    Stats->RequestCompleted(
        GetRequestTypeFromUserData(userData),
        completion->StartCycles,
        cqe->res < 0 ? 0 : cqe->res,
        cqe->res < 0);

    if (cqe->res < 0) {
        completion->Func(
            completion,
            MakeSystemError(-cqe->res, "async IO operation failed"),
            0);
    } else {
        completion->Func(completion, {}, cqe->res);
    }
}

template <typename TStats>
void TContext<TStats>::CompletionThreadProc(const TString& threadName)
{
    SetHighestThreadPriority();
    NCloud::SetCurrentThreadName(threadName);

    for (;;) {
        io_uring_cqe* cqe = nullptr;
        const int ret = io_uring_wait_cqe(&Ring, &cqe);
        if (ret < 0) {
            Y_ABORT_UNLESS(
                IsRetriable(-ret),
                "io_uring_wait_cqe: %s (%d)",
                LastSystemErrorText(-ret),
                -ret);
            continue;
        }

        if (!io_uring_cqe_get_data(cqe)) {
            break;
        }

        ProcessCompletion(cqe);

        io_uring_cqe_seen(&Ring, cqe);
    }
}

template <typename TStats>
void TContext<TStats>::AsyncWrite(
    int fd,
    TArrayRef<const char> buffer,
    ui64 offset,
    TFileIOCompletion* completion,
    ui32 sqeFlags,
    ui32 rwFlags)
{
    AsyncIO(
        IORING_OP_WRITE,
        fd,
        buffer.data(),
        buffer.size(),
        offset,
        StartRequest(EFileIORequest::Write, completion),
        sqeFlags,
        rwFlags);
}

template <typename TStats>
void TContext<TStats>::AsyncRead(
    int fd,
    TArrayRef<char> buffer,
    ui64 offset,
    TFileIOCompletion* completion,
    ui32 flags)
{
    AsyncIO(
        IORING_OP_READ,
        fd,
        buffer.data(),
        buffer.size(),
        offset,
        StartRequest(EFileIORequest::Read, completion),
        flags);
}

template <typename TStats>
void TContext<TStats>::AsyncWriteV(
    int fd,
    TArrayRef<const TArrayRef<const char>> buffers,
    ui64 offset,
    TFileIOCompletion* completion,
    ui32 sqeFlags,
    ui32 rwFlags)
{
    AsyncIO(
        IORING_OP_WRITEV,
        fd,
        buffers.data(),
        buffers.size(),
        offset,
        StartRequest(EFileIORequest::Write, completion),
        sqeFlags,
        rwFlags);
}

template <typename TStats>
void TContext<TStats>::AsyncReadV(
    int fd,
    TArrayRef<const TArrayRef<char>> buffers,
    ui64 offset,
    TFileIOCompletion* completion,
    ui32 flags)
{
    AsyncIO(
        IORING_OP_READV,
        fd,
        buffers.data(),
        buffers.size(),
        offset,
        StartRequest(EFileIORequest::Read, completion),
        flags);
}

template class TContext<TFileIOStats>;
template class TContext<TNoFileIOStats>;

}   // namespace NCloud::NIoUring
