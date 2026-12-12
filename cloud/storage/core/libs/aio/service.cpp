#include "service.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/file_io_stats.h>
#include <cloud/storage/core/libs/common/thread.h>
#include <cloud/storage/core/libs/common/write_sync_flags.h>

#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/system/file.h>
#include <util/system/thread.h>

#include <libaio.h>
#include <sys/eventfd.h>

#include <atomic>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 MAX_EVENTS_BATCH = 32;
constexpr timespec WAIT_TIMEOUT = {1, 0}; // 1 sec
constexpr TStringBuf BackendName = "aio";

////////////////////////////////////////////////////////////////////////////////

auto MakeSystemError(int error, TStringBuf message)
{
    return MakeError(MAKE_SYSTEM_ERROR(error), TStringBuilder()
        << "(" << LastSystemErrorText(error) << ") "
        << message);
}

auto MakeIOError(i64 ret)
{
    return ret < 0
        ? MakeSystemError(-ret, "async IO operation failed")
        : NProto::TError {};
}

////////////////////////////////////////////////////////////////////////////////

EFileIORequest GetRequestType(const iocb& io)
{
    const auto op = io.aio_lio_opcode;

    if (op == IO_CMD_PREAD || op == IO_CMD_PREADV) {
        return EFileIORequest::Read;
    }

    Y_DEBUG_ABORT_UNLESS(op == IO_CMD_PWRITE || op == IO_CMD_PWRITEV);
    return EFileIORequest::Write;
}

class TAsyncIOContext
{
private:
    io_context* Context = nullptr;

public:
    explicit TAsyncIOContext(int nr)
    {
        int code = 0;
        int iterations = 0;
        const int maxIterations = 1000;
        const auto waitTime = TDuration::MilliSeconds(100);
        while (iterations < maxIterations) {
            ++iterations;
            code = io_setup(nr, &Context);
            if (code == -EAGAIN) {
                const auto aioNr =
                    TIFStream("/proc/sys/fs/aio-nr").ReadLine();
                const auto aioMaxNr =
                    TIFStream("/proc/sys/fs/aio-max-nr").ReadLine();
                Cerr << "retrying EAGAIN from io_setup, aio-nr/max: "
                    << aioNr << "/" << aioMaxNr << Endl;
                Sleep(waitTime);
            } else {
                break;
            }
        }

        Y_ABORT_UNLESS(code == 0,
            "unable to initialize context: %s, iterations: %d",
            LastSystemErrorText(-code),
            iterations);
    }

    ~TAsyncIOContext()
    {
        if (Context) {
            int ret = io_destroy(Context);
            Y_ABORT_UNLESS(ret == 0,
                "unable to destroy context: %s",
                LastSystemErrorText(-ret));
        }
    }

    NProto::TError Submit(iocb* io)
    {
        const int ret = io_submit(Context, 1, &io);
        if (ret < 0) {
            if (ret == -EAGAIN) {
                // retry EAGAIN
                return MakeError(E_REJECTED, "EAGAIN received");
            }

            return MakeSystemError(-ret, "unable to submit async IO operation");
        }

        return NProto::TError{};
    }

    TArrayRef<io_event> GetEvents(TArrayRef<io_event> events, timespec& timeout)
    {
        int ret = io_getevents(Context, 1, events.size(), events.data(), &timeout);

        if (ret == -EINTR) {
            return {};
        }

        Y_ABORT_UNLESS(ret >= 0,
            "unable to get async IO completion: %s",
            LastSystemErrorText(-ret));

        return events.subspan(0, ret);
    }
};

////////////////////////////////////////////////////////////////////////////////

// TStats is TFileIOStats to collect statistics or TFileIOStatsStub not to
template <typename TStats>
class TAIOService final
    : public IFileIOService
{
private:
    const std::shared_ptr<TStats> Stats;

    TAsyncIOContext IOContext;

    TThread PollerThread;
    std::atomic_flag ShouldStop = false;

public:
    TAIOService(TAioServiceParams params, std::shared_ptr<TStats> stats)
        : Stats(std::move(stats))
        , IOContext(params.MaxEvents)
        , PollerThread(
              std::bind_front(
                  &TAIOService::Run,
                  this,
                  std::move(params.CompletionThreadName)))
    {}

    // IStartable

    void Start() override
    {
        PollerThread.Start();
    }

    void Stop() override
    {
        if (ShouldStop.test()) {
            return;
        }

        // unblock the poller thread that may be blocked on io_getevents by
        // initiating a read operation (accounted in the stats)

        TFileHandle file {eventfd(1, EFD_NONBLOCK)};

        ui64 value = 0;
        IFileIOService::AsyncRead(
            file,
            0,
            {std::bit_cast<char*>(&value), sizeof(value)},
            [&](const auto&, ui32) { ShouldStop.test_and_set(); });

        PollerThread.Join();
    }

    // IFileIOService

    void AsyncRead(
        TFileHandle& file,
        i64 offset,
        TArrayRef<char> buffer,
        TFileIOCompletion* completion) override
    {
        auto req = std::make_unique<iocb>();

        io_prep_pread(
            req.get(),
            file,
            buffer.data(),
            buffer.size(),
            offset);

        req->data = completion;

        Submit(std::move(req));
    }

    void AsyncReadV(
        TFileHandle& file,
        i64 offset,
        const TVector<TArrayRef<char>>& buffers,
        TFileIOCompletion* completion) override
    {
        auto req = std::make_unique<iocb>();

        TVector<iovec> iov(buffers.size());
        for (ui32 i = 0; i < buffers.size(); ++i) {
            iov[i].iov_base = static_cast<void*>(buffers[i].data());
            iov[i].iov_len = buffers[i].size();
        }

        io_prep_preadv(
            req.get(),
            file,
            iov.data(),
            iov.size(),
            offset);

        req->data = completion;

        Submit(std::move(req));
    }

    void AsyncWrite(
        TFileHandle& file,
        i64 offset,
        TArrayRef<const char> buffer,
        TFileIOCompletion* completion,
        ui32 flags) override
    {
        auto req = std::make_unique<iocb>();
        const ui32 syncFlags = GetWriteSyncFlags(flags);
        iovec iov;
        iov.iov_base = const_cast<char*>(buffer.data());
        iov.iov_len = buffer.size();
        io_prep_pwritev2(
            req.get(),
            file,
            &iov,
            1,
            offset,
            syncFlags);

        req->data = completion;

        Submit(std::move(req));
    }

    void AsyncWriteV(
        TFileHandle& file,
        i64 offset,
        const TVector<TArrayRef<const char>>& buffers,
        TFileIOCompletion* completion,
        ui32 flags) override
    {
        auto req = std::make_unique<iocb>();
        const ui32 syncFlags = GetWriteSyncFlags(flags);

        TVector<iovec> iov(buffers.size());
        for (ui32 i = 0; i < buffers.size(); ++i) {
            iov[i].iov_base = const_cast<char*>(buffers[i].data());
            iov[i].iov_len = buffers[i].size();
        }
        io_prep_pwritev2(
            req.get(),
            file,
            iov.data(),
            iov.size(),
            offset,
            syncFlags);

        req->data = completion;

        Submit(std::move(req));
    }

private:
    void Complete(
        TFileIOCompletion* completion,
        const NProto::TError& error,
        ui32 bytes)
    {
        std::invoke(completion->Func, completion, error, bytes);
    }

    void Submit(std::unique_ptr<iocb> request)
    {
        iocb* ptr = request.get();
        auto* completion = static_cast<TFileIOCompletion*>(ptr->data);
        completion->StartCycles = Stats->RequestStarted(GetRequestType(*ptr));

#if defined(_tsan_enabled_)
        // tsan is not aware of barrier between io_submit/io_getevents
        AtomicSet(*(TAtomicBase*)ptr, *(TAtomicBase*)ptr);
#endif
        auto error = IOContext.Submit(ptr);

        if (HasError(error)) {
            Stats->RequestRejected(GetRequestType(*ptr));
            Complete(completion, error, 0);
        } else {
            Y_UNUSED(request.release());  // ownership transferred
        }
    }

    void Run(const TString& threadName)
    {
        SetHighestThreadPriority();
        NCloud::SetCurrentThreadName(threadName);

        timespec timeout = WAIT_TIMEOUT;

        io_event events[MAX_EVENTS_BATCH] {};

        while (!ShouldStop.test()) {
            for (auto& ev: IOContext.GetEvents(events, timeout)) {
                std::unique_ptr<iocb> ptr {ev.obj};

#if defined(_tsan_enabled_)
                // tsan is not aware of barrier between io_submit/io_getevents
                AtomicGet(*(TAtomicBase*)ptr.get());
#endif
                const i64 ret = static_cast<i64>(ev.res); // it is really signed
                auto* completion = static_cast<TFileIOCompletion*>(ev.data);

                // the callback may destroy the completion
                Stats->RequestCompleted(
                    GetRequestType(*ptr),
                    completion->StartCycles,
                    ret < 0 ? 0 : ret,
                    ret < 0);

                Complete(completion, MakeIOError(ret), ev.res);
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TAIOServiceFactory final
    : public IFileIOServiceFactory
{
private:
    const TAioServiceParams Params;
    const TFileIOStatsRegistryPtr StatsRegistry;
    ui32 Index = 0;

public:
    explicit TAIOServiceFactory(
            TAioServiceParams params,
            TFileIOStatsRegistryPtr statsRegistry = nullptr)
        : Params(std::move(params))
        , StatsRegistry(std::move(statsRegistry))
    {}

    IFileIOServicePtr CreateFileIOService() final
    {
        const ui32 index = Index++;
        TAioServiceParams params = Params;
        params.CompletionThreadName = TStringBuilder()
                                      << params.CompletionThreadName << index;

        if (StatsRegistry) {
            return std::make_shared<TAIOService<TFileIOStats>>(
                std::move(params),
                StatsRegistry->Register(TString(BackendName)));
        }

        return std::make_shared<TAIOService<TFileIOStatsStub>>(
            std::move(params),
            std::make_shared<TFileIOStatsStub>());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IFileIOServicePtr CreateAIOService(TAioServiceParams params)
{
    TAIOServiceFactory factory(std::move(params));
    return factory.CreateFileIOService();
}

IFileIOServicePtr CreateThreadedAIOService(
    ui32 threadCount,
    TAioServiceParams params)
{
    TAIOServiceFactory factory(std::move(params));

    Y_ABORT_UNLESS(threadCount > 0);

    return CreateRoundRobinFileIOService(threadCount, factory);
}

IFileIOServiceFactoryPtr CreateAIOServiceFactory(
    TAioServiceParams params,
    TFileIOStatsRegistryPtr statsRegistry)
{
    return std::make_shared<TAIOServiceFactory>(
        std::move(params),
        std::move(statsRegistry));
}

}   // namespace NCloud
