#include "shard_bench.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/string/cast.h>

#include <benchmark/benchmark.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>

namespace NCloud::NFastShard {

namespace {

using namespace NFileStore::NProto;

using TError = NCloud::NProto::TError;

////////////////////////////////////////////////////////////////////////////////

// Number of the requests completed per slot in one benchmark iteration.
constexpr ui32 RequestsPerSlotPerIteration = 8U;
constexpr ui32 PrecreatedNodeCount = 64U;
constexpr ui32 PrecreatedFileCount = 512U;
constexpr ui32 OpenFlags = ProtoFlag(TCreateHandleRequest::E_READ) |
                           ProtoFlag(TCreateHandleRequest::E_WRITE);

////////////////////////////////////////////////////////////////////////////////

//
// Keeps a fixed number of requests in flight: every slot issues its next
// request as soon as its previous one completes. The shard rejects
// concurrent ops which touch the same pages with E_REJECTED and expects the
// caller to retry - a slot retries the rejected request, counting the
// rejects.
//

class TInflightDriver
{
public:
    // Issues the request number step of the slot and returns its error.
    using TIssue =
        std::function<NThreading::TFuture<TError>(ui32 slot, ui64 step)>;

private:
    const TIssue Issue;
    TVector<ui64> Steps;

    std::atomic<bool> Stopping = false;
    std::atomic<ui32> ActiveSlots = 0;
    std::atomic<ui64> Completed = 0;
    std::atomic<ui64> WaitTarget = 0;
    std::atomic<ui64> Rejects = 0;

    std::mutex Lock;
    std::condition_variable Cond;

public:
    TInflightDriver(ui32 parallelism, TIssue issue)
        : Issue(std::move(issue))
        , Steps(parallelism)
    {}

    void Start()
    {
        ActiveSlots = static_cast<ui32>(Steps.size());
        for (ui32 slot = 0; slot < Steps.size(); ++slot) {
            Pump(slot);
        }
    }

    // Waits until count requests have completed since Start.
    void WaitCompleted(ui64 count)
    {
        WaitTarget = count;
        std::unique_lock g(Lock);
        Cond.wait(g, [&] { return Completed >= count; });
    }

    // Stops issuing the requests and waits for the ones in flight.
    void Stop()
    {
        Stopping = true;
        std::unique_lock g(Lock);
        Cond.wait(g, [&] { return ActiveSlots == 0; });
    }

    ui64 GetRejectCount() const
    {
        return Rejects;
    }

private:
    void Pump(ui32 slot)
    {
        //
        // The requests which complete immediately are handled in this loop,
        // the others continue it from their completion callbacks.
        //

        while (!Stopping) {
            auto future = Issue(slot, Steps[slot]);
            if (!future.HasValue()) {
                future.Subscribe(
                    [this, slot](const auto& f)
                    {
                        Complete(slot, f.GetValue());
                        Pump(slot);
                    });
                return;
            }

            Complete(slot, future.GetValue());
        }

        std::lock_guard g(Lock);
        --ActiveSlots;
        Cond.notify_all();
    }

    void Complete(ui32 slot, const TError& error)
    {
        if (error.GetCode() == E_REJECTED) {
            ++Rejects;
            return;
        }

        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        ++Steps[slot];

        if (++Completed >= WaitTarget) {
            std::lock_guard g(Lock);
            Cond.notify_all();
        }
    }
};

//
// Converts a response to its error. A shard implementation may be a
// happy-path prototype: under page conflicts a rejected create/unlink may
// leave the name in either state, so the "already applied" code (E_FS_EXIST
// for creates, E_FS_NOENT for unlinks) is treated as success. The conflict
// rate stays visible through the rejects counter.
//

template <typename TResponse>
NThreading::TFuture<TError> ToError(
    NThreading::TFuture<TResponse> future,
    ui32 alreadyAppliedCode)
{
    return future.Apply(
        [alreadyAppliedCode](const auto& f)
        {
            const auto& error = f.GetValue().GetError();
            if (alreadyAppliedCode && error.GetCode() == alreadyAppliedCode) {
                return TError();
            }
            return error;
        });
}

//
// Runs the benchmark loop: every iteration waits for opsPerIteration more
// requests to complete while the driver keeps the requests in flight.
//

void RunInflight(
    benchmark::State& state,
    TInflightDriver& driver,
    ui64 opsPerIteration)
{
    ui64 target = 0;
    for (auto _: state) {
        if (!target) {
            driver.Start();
        }
        target += opsPerIteration;
        driver.WaitCompleted(target);
    }

    driver.Stop();
}

//
// Initializes session params.
//

template <typename TRequest>
void SetSession(TRequest& request)
{
    request.MutableHeaders()->SetClientId("bench-client");
    request.MutableHeaders()->SetSessionId("bench-session");
}

//
// Tears down the shard at the end of a scenario run. A leaked shard keeps
// its cleanup fiber suspended, and the fiber scheduler aborts at exit.
//

class TShardHolder
{
private:
    IFileSystemShardPtr Shard;

public:
    explicit TShardHolder(const TShardFactory& factory)
        : Shard(factory())
    {
        auto error = Shard->Init().GetValueSync();
        Y_ABORT_UNLESS(
            !HasError(error),
            "shard init failed: %s",
            FormatError(error).c_str());

        NFileStore::NProto::TCreateSessionInternalRequest request;
        SetSession(request);
        error = Shard->CreateSessionInternal(request).GetValueSync().GetError();
        Y_ABORT_UNLESS(
            !HasError(error),
            "session creation failed: %s",
            FormatError(error).c_str());
    }

    ~TShardHolder()
    {
        Shard->TearDown().Wait();
    }

    IFileSystemShard& Get()
    {
        return *Shard;
    }
};

////////////////////////////////////////////////////////////////////////////////
// Scenario 1: every slot creates its node and unlinks it, over and over,
// `parallelism` requests in flight all the time.

void CreateUnlinkNodeBench(benchmark::State& state, const TShardFactory& factory)
{
    TShardHolder holder(factory);
    IFileSystemShard& shard = holder.Get();
    const ui32 parallelism = static_cast<ui32>(state.range(0));

    TInflightDriver driver(
        parallelism,
        [&](ui32 slot, ui64 step)
        {
            const TString name = "tmp-" + ToString(slot);
            if (step % 2 == 0) {
                TCreateNodeRequest request;
                request.SetNodeId(NFileSystem::RootNodeId);
                request.SetName(name);
                request.MutableFile()->SetMode(0644);
                return ToError(
                    shard.CreateNode(std::move(request)),
                    NCloud::E_FS_EXIST);
            }

            TUnlinkNodeRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName(name);
            return ToError(
                shard.UnlinkNode(std::move(request)),
                NCloud::E_FS_NOENT);
        });

    const ui64 opsPerIteration = RequestsPerSlotPerIteration * parallelism;
    RunInflight(state, driver, opsPerIteration);

    state.SetItemsProcessed(state.iterations() * opsPerIteration);
    state.counters["rejects"] = benchmark::Counter(
        driver.GetRejectCount(),
        benchmark::Counter::kIsRate);
}

////////////////////////////////////////////////////////////////////////////////
// Scenario 2: reads and/or writes of requestSize bytes over a set of
// precreated nodes, `parallelism` requests in flight all the time. Every node
// serves requestsPerNode non-overlapping ranges, the requests go round-robin
// over the nodes and the ranges.

enum class EDataBenchMode
{
    Write,
    Read,
    // Every slot alternates reads and writes.
    ReadWrite,
};

struct TDataBenchParams
{
    EDataBenchMode Mode = EDataBenchMode::ReadWrite;
    ui32 RequestSize = 0;
    ui32 RequestsPerNode = 0;
};

void DataBench(
    benchmark::State& state,
    const TShardFactory& factory,
    const TDataBenchParams& params)
{
    TShardHolder holder(factory);
    IFileSystemShard& shard = holder.Get();
    const ui32 parallelism = static_cast<ui32>(state.range(0));
    const ui32 requestSize = params.RequestSize;
    const ui32 requestsPerNode = params.RequestsPerNode;

    //
    // Precreate the nodes and fill every range each node is going to
    // serve, so the benchmark loop reads real data instead of holes.
    //

    TVector<ui64> handles;
    handles.reserve(PrecreatedNodeCount);
    for (ui32 i = 0; i < PrecreatedNodeCount; ++i) {
        TCreateHandleRequest request;
        SetSession(request);
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("node-" + ToString(i));
        request.SetMode(0644);
        request.SetFlags(
            OpenFlags | ProtoFlag(TCreateHandleRequest::E_CREATE));
        auto response = shard.CreateHandle(std::move(request))
            .GetValueSync();
        Y_ENSURE(
            response.GetError().GetCode() == S_OK,
            FormatError(response.GetError()));
        handles.push_back(response.GetHandle());
    }

    for (const ui64 handle: handles) {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() =
            TString(static_cast<size_t>(requestsPerNode) * requestSize, 'y');
        auto response = shard.WriteData(std::move(request))
            .GetValueSync();
        Y_ENSURE(
            response.GetError().GetCode() == S_OK,
            FormatError(response.GetError()));
    }

    const TString data(requestSize, 'x');
    std::atomic<ui64> counter = 0;
    TInflightDriver driver(
        parallelism,
        [&](ui32 slot, ui64 step)
        {
            Y_UNUSED(slot);

            const ui64 target = counter++;
            const ui64 handle = handles[target % PrecreatedNodeCount];
            const ui64 offset = (target / PrecreatedNodeCount) %
                                requestsPerNode * requestSize;

            const bool write = params.Mode == EDataBenchMode::Write ||
                               (params.Mode == EDataBenchMode::ReadWrite &&
                                step % 2 == 1);
            if (write) {
                TWriteDataRequest request;
                request.SetHandle(handle);
                request.SetOffset(offset);
                *request.MutableBuffer() = data;
                return ToError(
                    shard.WriteData(std::move(request)),
                    0U /* alreadyAppliedCode */);
            }

            TReadDataRequest request;
            request.SetHandle(handle);
            request.SetOffset(offset);
            request.SetLength(requestSize);
            return ToError(
                shard.ReadData(std::move(request)),
                0U /* alreadyAppliedCode */);
        });

    const ui64 opsPerIteration = RequestsPerSlotPerIteration * parallelism;
    RunInflight(state, driver, opsPerIteration);

    state.SetItemsProcessed(state.iterations() * opsPerIteration);
    state.SetBytesProcessed(
        state.iterations() * opsPerIteration * requestSize);
    state.counters["rejects"] = benchmark::Counter(
        driver.GetRejectCount(),
        benchmark::Counter::kIsRate);
}

////////////////////////////////////////////////////////////////////////////////

//
// Creates PrecreatedFileCount empty files in the root directory, see
// GetFileName.
//

void CreateFiles(IFileSystemShard& shard)
{
    for (ui32 i = 0; i < PrecreatedFileCount; ++i) {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("file-" + ToString(i));
        request.MutableFile()->SetMode(0644);
        auto response = shard.CreateNode(std::move(request)).GetValueSync();
        Y_ENSURE(
            response.GetError().GetCode() == S_OK,
            FormatError(response.GetError()));
    }
}

TString GetFileName(ui64 i)
{
    return "file-" + ToString(i % PrecreatedFileCount);
}

////////////////////////////////////////////////////////////////////////////////
// Scenario 3: GetNodeAttr (lookup by the parent and the name) requests going
// round-robin over a set of precreated files, `parallelism` requests in
// flight all the time.

void GetNodeAttrBench(benchmark::State& state, const TShardFactory& factory)
{
    TShardHolder holder(factory);
    IFileSystemShard& shard = holder.Get();
    const ui32 parallelism = static_cast<ui32>(state.range(0));

    CreateFiles(shard);

    std::atomic<ui64> counter = 0;
    TInflightDriver driver(
        parallelism,
        [&](ui32 slot, ui64 step)
        {
            Y_UNUSED(slot, step);

            TGetNodeAttrRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName(GetFileName(counter++));
            return ToError(
                shard.GetNodeAttr(std::move(request)),
                0U /* alreadyAppliedCode */);
        });

    const ui64 opsPerIteration = RequestsPerSlotPerIteration * parallelism;
    RunInflight(state, driver, opsPerIteration);

    state.SetItemsProcessed(state.iterations() * opsPerIteration);
    state.counters["rejects"] = benchmark::Counter(
        driver.GetRejectCount(),
        benchmark::Counter::kIsRate);
}

////////////////////////////////////////////////////////////////////////////////
// Scenario 4: every slot opens its own precreated file (CreateHandle without
// E_CREATE) and closes it (DestroyHandle), over and over, `parallelism`
// requests in flight all the time.

void CreateDestroyHandleBench(
    benchmark::State& state,
    const TShardFactory& factory)
{
    TShardHolder holder(factory);
    IFileSystemShard& shard = holder.Get();
    const ui32 parallelism = static_cast<ui32>(state.range(0));
    Y_ENSURE(parallelism <= PrecreatedFileCount);

    CreateFiles(shard);

    TVector<ui64> handles(parallelism);
    TInflightDriver driver(
        parallelism,
        [&](ui32 slot, ui64 step)
        {
            if (step % 2 == 0) {
                TCreateHandleRequest request;
                SetSession(request);
                request.SetNodeId(NFileSystem::RootNodeId);
                request.SetName(GetFileName(slot));
                request.SetFlags(OpenFlags);
                return shard.CreateHandle(std::move(request))
                    .Apply(
                        [&handles, slot](const auto& f)
                        {
                            const auto& response = f.GetValue();
                            handles[slot] = response.GetHandle();
                            return response.GetError();
                        });
            }

            TDestroyHandleRequest request;
            SetSession(request);
            request.SetHandle(handles[slot]);
            return ToError(
                shard.DestroyHandle(std::move(request)),
                0U /* alreadyAppliedCode */);
        });

    const ui64 opsPerIteration = RequestsPerSlotPerIteration * parallelism;
    RunInflight(state, driver, opsPerIteration);

    state.SetItemsProcessed(state.iterations() * opsPerIteration);
    state.counters["rejects"] = benchmark::Counter(
        driver.GetRejectCount(),
        benchmark::Counter::kIsRate);
}

////////////////////////////////////////////////////////////////////////////////

void RegisterBenchmark(
    const TString& name,
    std::function<void(benchmark::State&)> body,
    ui32 cpuCount)
{
    benchmark::RegisterBenchmark(
        name.c_str(),
        [body = std::move(body), cpuCount](benchmark::State& state) {
            body(state);
            state.counters["cpus"] = cpuCount;
        })
        ->Arg(1)->Arg(8)->Arg(32)->Arg(256)
        ->Unit(benchmark::kMicrosecond)
        ->MeasureProcessCPUTime()
        ->UseRealTime();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void RegisterShardBenchmarks(
    TString name,
    TShardFactory factory,
    ui32 cpuCount)
{
    //
    // The requests are executed on the shard implementation's own threads,
    // not on the benchmark thread: the time is measured as wall time and the
    // CPU time - as the CPU time of the whole process.
    //

    RegisterBenchmark(
        name + "CreateUnlinkNode",
        [factory](benchmark::State& state)
        { CreateUnlinkNodeBench(state, factory); },
        cpuCount);

    const std::pair<const char*, TDataBenchParams> dataBenchmarks[] = {
        {"ReadWriteData4K",
         {.Mode = EDataBenchMode::ReadWrite,
          .RequestSize = 4_KB,
          .RequestsPerNode = 16}},
        {"ReadData4K",
         {.Mode = EDataBenchMode::Read,
          .RequestSize = 4_KB,
          .RequestsPerNode = 16}},
        {"WriteData4K",
         {.Mode = EDataBenchMode::Write,
          .RequestSize = 4_KB,
          .RequestsPerNode = 16}},
        {"ReadData1M",
         {.Mode = EDataBenchMode::Read,
          .RequestSize = 1_MB,
          .RequestsPerNode = 4}},
        {"WriteData1M",
         {.Mode = EDataBenchMode::Write,
          .RequestSize = 1_MB,
          .RequestsPerNode = 4}},
    };

    for (const auto& [suffix, params]: dataBenchmarks) {
        RegisterBenchmark(
            name + suffix,
            [factory, params](benchmark::State& state)
            { DataBench(state, factory, params); },
            cpuCount);
    }

    RegisterBenchmark(
        name + "GetNodeAttr",
        [factory](benchmark::State& state)
        { GetNodeAttrBench(state, factory); },
        cpuCount);

    RegisterBenchmark(
        name + "CreateDestroyHandle",
        [factory](benchmark::State& state)
        { CreateDestroyHandleBench(state, factory); },
        cpuCount);
}

}   // namespace NCloud::NFastShard
