#include "service.h"

#include "context.h"

#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/file_io_stats.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/common/write_sync_flags.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>
#include <util/string/builder.h>
#include <util/system/error.h>
#include <util/system/file.h>
#include <util/system/sanitizers.h>
#include <util/system/thread.h>

#include <liburing.h>
#include <sys/eventfd.h>

namespace NCloud {

using namespace NIoUring;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf BackendName = "io_uring";

template <typename TStats>
struct TIoUringServiceBase
    : public IFileIOService
{
    TContext<TStats> Context;
    const ui32 SqeFlags;

    explicit TIoUringServiceBase(
            typename TContext<TStats>::TParams params,
            ui32 sqeFlags)
        : Context(std::move(params))
        , SqeFlags(sqeFlags)
    {}

    void Start() final
    {
        Context.Start();
    }

    void Stop() final
    {
        Context.Stop();
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TStats>
struct TIoUringService final
    : public TIoUringServiceBase<TStats>
{
    using TBase = TIoUringServiceBase<TStats>;
    using TBase::TBase;
    using TBase::Context;
    using TBase::SqeFlags;

    void AsyncRead(
        TFileHandle& file,
        i64 offset,
        TArrayRef<char> buffer,
        TFileIOCompletion* completion) final
    {
        Context.AsyncRead(file, buffer, offset, completion, SqeFlags);
    }

    void AsyncReadV(
        TFileHandle& file,
        i64 offset,
        const TVector<TArrayRef<char>>& buffers,
        TFileIOCompletion* completion) final
    {
        Context.AsyncReadV(file, buffers, offset, completion, SqeFlags);
    }

    void AsyncWrite(
        TFileHandle& file,
        i64 offset,
        TArrayRef<const char> buffer,
        TFileIOCompletion* completion,
        ui32 flags) final
    {
        Context.AsyncWrite(
            file,
            buffer,
            offset,
            completion,
            SqeFlags,
            GetWriteSyncFlags(flags));
    }

    void AsyncWriteV(
        TFileHandle& file,
        i64 offset,
        const TVector<TArrayRef<const char>>& buffers,
        TFileIOCompletion* completion,
        ui32 flags) final
    {
        Context.AsyncWriteV(
            file,
            buffers,
            offset,
            completion,
            SqeFlags,
            GetWriteSyncFlags(flags));
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TStats>
struct TIoUringServiceNull final
    : public TIoUringServiceBase<TStats>
{
    using TBase = TIoUringServiceBase<TStats>;
    using TBase::TBase;
    using TBase::Context;

    void AsyncRead(
        TFileHandle& file,
        i64 offset,
        TArrayRef<char> buffer,
        TFileIOCompletion* completion) final
    {
        Y_UNUSED(file, offset);

        Context.PostCompletion(
            EFileIORequest::Read,
            completion,
            buffer.size());
    }

    void AsyncReadV(
        TFileHandle& file,
        i64 offset,
        const TVector<TArrayRef<char>>& buffers,
        TFileIOCompletion* completion) final
    {
        Y_UNUSED(file, offset);

        ui32 len = 0;
        for (const auto& buf: buffers) {
            len += static_cast<ui32>(buf.size());
        }

        Context.PostCompletion(EFileIORequest::Read, completion, len);
    }

    void AsyncWrite(
        TFileHandle& file,
        i64 offset,
        TArrayRef<const char> buffer,
        TFileIOCompletion* completion,
        ui32 flags) final
    {
        Y_UNUSED(file, offset, flags);

        Context.PostCompletion(
            EFileIORequest::Write,
            completion,
            buffer.size());
    }

    void AsyncWriteV(
        TFileHandle& file,
        i64 offset,
        const TVector<TArrayRef<const char>>& buffers,
        TFileIOCompletion* completion,
        ui32 flags) final
    {
        Y_UNUSED(file, offset, flags);

        ui32 len = 0;
        for (const auto& buf: buffers) {
            len += static_cast<ui32>(buf.size());
        }

        Context.PostCompletion(EFileIORequest::Write, completion, len);
    }
};

////////////////////////////////////////////////////////////////////////////////

template <template <typename> typename TService, typename TStats>
class TIoUringServiceFactory final
    : public IFileIOServiceFactory
{
private:
    const TIoUringServiceParams Params;
    const TFileIOStatsRegistryPtr StatsRegistry;

    std::shared_ptr<TContext<TStats>> WqOwner;
    ui32 Index = 0;

public:
    explicit TIoUringServiceFactory(
            TIoUringServiceParams params,
            TFileIOStatsRegistryPtr statsRegistry)
        : Params(std::move(params))
        , StatsRegistry(std::move(statsRegistry))
    {}

    IFileIOServicePtr CreateFileIOService() final
    {
        const ui32 index = Index++;

        typename TContext<TStats>::TParams params{
            .SubmissionThreadName = TStringBuilder()
                                    << Params.SubmissionThreadName << index,
            .CompletionThreadName = TStringBuilder()
                                    << Params.CompletionThreadName << index,
            .SubmissionQueueEntries = Params.SubmissionQueueEntries,
            .MaxKernelWorkersCount = Params.MaxKernelWorkersCount,
            .WqOwner = WqOwner.get(),
            .PropagateAffinityToKernelWorkers =
                Params.PropagateAffinityToKernelWorkers,
            .Flags = Params.SQKernelPollingEnabled ? IORING_SETUP_SQPOLL : 0,
        };

        if constexpr (std::is_same_v<TStats, TFileIOStats>) {
            params.Stats = StatsRegistry->Register(TString(BackendName));
        }

        const ui32 sqeFlags = Params.ForceAsyncIO ? IOSQE_ASYNC : 0;

        auto service =
            std::make_shared<TService<TStats>>(std::move(params), sqeFlags);

        if (Params.ShareKernelWorkers && !WqOwner) {
            WqOwner =
                std::shared_ptr<TContext<TStats>>(service, &service->Context);
        }

        return service;
    }
};

template <template <typename> typename TService>
IFileIOServiceFactoryPtr CreateFactory(
    TIoUringServiceParams params,
    TFileIOStatsRegistryPtr statsRegistry)
{
    if (statsRegistry) {
        return std::make_shared<TIoUringServiceFactory<TService, TFileIOStats>>(
            std::move(params),
            std::move(statsRegistry));
    }

    return std::make_shared<TIoUringServiceFactory<TService, TNoFileIOStats>>(
        std::move(params),
        nullptr);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileIOServiceFactoryPtr CreateIoUringServiceFactory(
    TIoUringServiceParams params,
    TFileIOStatsRegistryPtr statsRegistry)
{
    return CreateFactory<TIoUringService>(
        std::move(params),
        std::move(statsRegistry));
}

IFileIOServiceFactoryPtr CreateIoUringServiceNullFactory(
    TIoUringServiceParams params)
{
    return CreateFactory<TIoUringServiceNull>(std::move(params), nullptr);
}

}   // namespace NCloud
