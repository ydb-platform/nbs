#include "client.h"

#include "adaptive_wait.h"
#include "buffer.h"
#include "event.h"
#include "list.h"
#include "memory_window.h"
#include "poll.h"
#include "rcu.h"
#include "utils.h"
#include "verbs.h"
#include "work_queue.h"

#include <cloud/storage/core/libs/common/backoff_delay_provider.h>
#include <cloud/storage/core/libs/common/context.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/history.h>
#include <cloud/storage/core/libs/common/thread.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/rdma/iface/log.h>
#include <cloud/storage/core/libs/rdma/iface/probes.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/monlib/service/pages/templates.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/vector.h>
#include <util/network/interface.h>
#include <util/random/random.h>
#include <util/stream/format.h>
#include <util/system/datetime.h>
#include <util/system/mutex.h>
#include <util/system/thread.h>

#include <deque>

namespace NCloud::NStorage::NRdma {

using namespace NMonitoring;
using namespace NThreading;

struct TSendWr
    : TSendWrBase<TRequestMessage>
{
    TPooledBuffer EagerBuffer{};
};
using TRecvWr = TRecvWrBase<TResponseMessage>;

LWTRACE_USING(STORAGE_RDMA_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration POLL_TIMEOUT = TDuration::Seconds(1);
constexpr TDuration MIN_CONNECT_TIMEOUT = TDuration::Seconds(1);
constexpr TDuration MIN_RECONNECT_DELAY = TDuration::MilliSeconds(10);
constexpr TDuration INSTANT_RECONNECT_DELAY = TDuration::MicroSeconds(1);
constexpr size_t MAX_ABORTED_REQUEST_IDS = RDMA_MAX_REQID / 2;

////////////////////////////////////////////////////////////////////////////////

const TString StaleGenerationError = SerializeError(
    E_RDMA_UNAVAILABLE,
    "buffer generation changed");

////////////////////////////////////////////////////////////////////////////////

struct TRequest;
using TRequestPtr = std::unique_ptr<TRequest>;

struct TEndpointCounters;
using TEndpointCountersPtr = std::shared_ptr<TEndpointCounters>;

class TClientEndpoint;
using TClientEndpointPtr = std::shared_ptr<TClientEndpoint>;

class TConnectionPoller;
using TConnectionPollerPtr = std::unique_ptr<TConnectionPoller>;

class TCompletionPoller;
using TCompletionPollerPtr = std::unique_ptr<TCompletionPoller>;

////////////////////////////////////////////////////////////////////////////////

struct TBindWr
    : ibv_send_wr
{
    TBindWr(
        ui64 wrId,
        TPooledBuffer& buf,
        ibv_mw* mw,
        ibv_access_flags flags)
    {
        Zero(*this);

        wr_id = wrId;
        opcode = IBV_WR_BIND_MW;
        bind_mw = {
            .mw = mw,
            .rkey = mw->rkey,
            .bind_info = {
                .mr = buf.GetMemoryRegion(),
                .addr = buf.Address,
                .length = buf.Length,
                .mw_access_flags = flags,
            },
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

enum class ERequestState
{
    Init,
    Enqueued,
    Started,
    BindInBuffer,
    BindOutBuffer,
    SendRequest,
    InvalidateBuffers,
    InvalidateInBuffer,
    InvalidateOutBuffer,
};

////////////////////////////////////////////////////////////////////////////////

inline IOutputStream& operator<<(IOutputStream& out, ERequestState state)
{
    static const char* string[] = {
        "Init",
        "Enqueued",
        "Started",
        "BindInBuffer",
        "BindOutBuffer",
        "SendRequest",
        "InvalidateBuffers",
        "InvalidateInBuffer",
        "InvalidateOutBuffer",
    };
    if (static_cast<size_t>(state) < Y_ARRAY_SIZE(string)) {
        return out << string[static_cast<size_t>(state)];
    }
    return out << "Undefined";
}

////////////////////////////////////////////////////////////////////////////////

struct TRequest
    : TClientRequest
    , TListNode<TRequest>
{
    const ui64 StartedCycles;

    std::weak_ptr<TClientEndpoint> Endpoint;

    TCallContextBasePtr CallContext;
    ui32 ReqId = 0;   // 16-bit RDMA request id
    ui64 ClientReqId = 0;

    ui32 RequestBytes = 0;
    ui32 MaxResponseBytes = 0;

    // set upon receiving response
    ui32 Status = 0;
    ui32 ResponseBytes = 0;

    TPooledBuffer InBuffer{};
    TPooledBuffer OutBuffer{};
    // Keep the memory of the buffers when the pools are rebuilt on reconnect
    // or destroyed with the endpoint: the caller fills RequestBuffer after
    // AllocateRequest() and a handler may read ResponseBuffer after
    // HandleResponse(), both without any lock.
    std::shared_ptr<void> RequestStorage;
    std::shared_ptr<void> ResponseStorage;

    NVerbs::TMemoryWindowPtr InMemoryWindow = NVerbs::NullPtr;
    NVerbs::TMemoryWindowPtr OutMemoryWindow = NVerbs::NullPtr;

    ui64 BufferPoolGeneration = 0;
    bool Eager = false;
    bool EagerResponse = false;

    ERequestState State = ERequestState::Init;

    TRequest(
            std::weak_ptr<TClientEndpoint> endpoint,
            IClientRequestHandlerPtr handler,
            std::unique_ptr<TNullContext> context)
        : TClientRequest(std::move(handler), std::move(context))
        , StartedCycles(GetCycleCount())
        , Endpoint(std::move(endpoint))
    {}

    ~TRequest() override;
};

////////////////////////////////////////////////////////////////////////////////

class TActiveRequests
{
private:
    ui32 RequestIdGenerator = 0;
    TMap<ui32, TRequestPtr> Requests;
    THashSet<ui32> AbortedIds;

public:
    [[nodiscard]] ui32 CreateId()
    {
        for (;;) {
            Y_DEBUG_ABORT_UNLESS(
                Requests.size() + AbortedIds.size() < RDMA_MAX_REQID - 1);

            if (RequestIdGenerator >= RDMA_MAX_REQID) {
                RequestIdGenerator = 0;
            }
            const ui32 reqId = ++RequestIdGenerator;
            // must be unique through all in-flight requests
            if (Requests.find(reqId) == Requests.end() &&
                !AbortedIds.contains(reqId))
            {
                Y_DEBUG_ABORT_UNLESS(reqId > 0 && reqId <= RDMA_MAX_REQID);
                return reqId;
            }
        }
    }

    void KeepAbortedId(ui32 reqId)
    {
        AbortedIds.insert(reqId);
    }

    void ReleaseAbortedId(ui32 reqId)
    {
        AbortedIds.erase(reqId);
    }

    void ReleaseAbortedIds()
    {
        AbortedIds.clear();
    }

    size_t AbortedIdsCount() const
    {
        return AbortedIds.size();
    }

    [[nodiscard]] ui32 GetCurrentId() const
    {
        return RequestIdGenerator;
    }

    void Push(TRequestPtr req)
    {
        Y_ABORT_UNLESS(Requests.emplace(req->ReqId, std::move(req)).second);
    }

    TRequestPtr Pop(ui32 reqId)
    {
        auto it = Requests.find(reqId);
        if (it != Requests.end()) {
            TRequestPtr req = std::move(it->second);
            Requests.erase(it);
            return req;
        }
        return nullptr;
    }

    TRequestPtr Pop()
    {
        if (Requests.empty()) {
            return nullptr;
        }
        auto it = std::begin(Requests);
        TRequestPtr req = std::move(it->second);
        Requests.erase(it);
        return req;
    }

    TRequest* Get(ui32 reqId)
    {
        auto it = Requests.find(reqId);
        if (it != Requests.end()) {
            return it->second.get();
        }
        return nullptr;
    }

    TSimpleList<TRequest> PopCancelledRequests(
        const THashSet<ui64>& clientRequestIdToCancel)
    {
        TSimpleList<TRequest> cancelledReqs;
        for (auto& [rdmaReqId, req]: Requests) {
            if (clientRequestIdToCancel.contains(req->ClientReqId)) {
                cancelledReqs.Enqueue(std::move(req));
            }
        }

        for (const auto& req: cancelledReqs) {
            Requests.erase(req.ReqId);
        }

        return cancelledReqs;
    }

    TVector<TRequestPtr> PopTimedOutRequests(ui64 timeoutCycles)
    {
        TVector<TRequestPtr> requests;
        const ui64 now = GetCycleCount();

        auto popTimedOut = [&](decltype(Requests.begin()) it)
        {
            for (; it != Requests.end();) {
                TRequestPtr& request = it->second;
                if (request->StartedCycles &&
                    request->StartedCycles + timeoutCycles < now)
                {
                    requests.push_back(std::move(request));
                    it = Requests.erase(it);
                } else {
                    break;
                }
            }
        };

        // Since identifiers are reused in a circle, the oldest identifiers need
        // to be searched in two places - at the very beginning and after the
        // last one used.
        // [ old ... GetCurrentId() ... older]
        popTimedOut(Requests.begin());
        popTimedOut(Requests.upper_bound(GetCurrentId()));

        return requests;
    }

    bool Empty() const
    {
        return Requests.empty();
    }
};

////////////////////////////////////////////////////////////////////////////////

enum class EEndpointState
{
    Disconnecting,
    Disconnected,
    ResolvingAddress,
    ResolvingRoute,
    Connecting,
    Connected,
};

////////////////////////////////////////////////////////////////////////////////

const char* GetEndpointStateName(EEndpointState state)
{
    static const char* names[] = {
        "Disconnecting",
        "Disconnected",
        "ResolvingAddress",
        "ResolvingRoute",
        "Connecting",
        "Connected",
    };

    if ((size_t)state < Y_ARRAY_SIZE(names)) {
        return names[(size_t)state];
    }
    return "Undefined";
}

inline IOutputStream& operator<<(
    IOutputStream& out,
    const std::atomic<EEndpointState>& state)
{
    return out << GetEndpointStateName(state);
}

////////////////////////////////////////////////////////////////////////////////

struct TEndpointCounters
{
    TDynamicCounters::TCounterPtr QueuedRequests;
    TDynamicCounters::TCounterPtr ActiveRequests;
    TDynamicCounters::TCounterPtr AbortedRequests;
    TDynamicCounters::TCounterPtr CompletedRequests;

    TDynamicCounters::TCounterPtr ActiveSend;
    TDynamicCounters::TCounterPtr ActiveRecv;

    TDynamicCounters::TCounterPtr Errors;

    TDynamicCounters::TCounterPtr MemoryWindows;
    TDynamicCounters::TCounterPtr MaxMemoryWindows;
    TDynamicCounters::TCounterPtr ActiveBinds;
    TDynamicCounters::TCounterPtr QueuedInvalidations;
    TDynamicCounters::TCounterPtr ActiveInvalidations;

    void Register(TDynamicCounters& counters)
    {
        QueuedRequests = counters.GetCounter("QueuedRequests");
        ActiveRequests = counters.GetCounter("ActiveRequests");
        CompletedRequests = counters.GetCounter("CompletedRequests", true);
        AbortedRequests = counters.GetCounter("AbortedRequests", true);

        ActiveSend = counters.GetCounter("ActiveSend");
        ActiveRecv = counters.GetCounter("ActiveRecv");

        Errors = counters.GetCounter("Errors", true);

        MemoryWindows = counters.GetCounter("MemoryWindows");
        MaxMemoryWindows = counters.GetCounter("MaxMemoryWindows");
        ActiveBinds = counters.GetCounter("ActiveBinds");
        QueuedInvalidations = counters.GetCounter("QueuedInvalidations");
        ActiveInvalidations = counters.GetCounter("ActiveInvalidations");
    }

    void AcquireMemoryWindow()
    {
        auto cur = MemoryWindows->Inc();

        if (cur > MaxMemoryWindows->Val()) {
            MaxMemoryWindows->Set(cur);
        }
    }

    void ReleaseMemoryWindow()
    {
        MemoryWindows->Dec();
    }

    void BindStarted()
    {
        ActiveBinds->Inc();
    }

    void BindCompleted()
    {
        ActiveBinds->Dec();
    }

    void InvalidationEnqueued()
    {
        QueuedInvalidations->Inc();
    }

    void InvalidationDequeued(ui64 count = 1)
    {
        QueuedInvalidations->Sub(count);
    }

    void InvalidationStarted()
    {
        ActiveInvalidations->Inc();
    }

    void InvalidationCompleted()
    {
        ActiveInvalidations->Dec();
    }

    void RequestEnqueued()
    {
        QueuedRequests->Inc();
    }

    void RequestDequeued()
    {
        QueuedRequests->Dec();
    }

    void RequestStarted()
    {
        ActiveRequests->Inc();
    }

    void SendRequestStarted()
    {
        ActiveSend->Inc();
    }

    void RecvResponseStarted()
    {
        ActiveRecv->Inc();
    }

    void SendRequestCompleted()
    {
        ActiveSend->Dec();
    }

    void RecvResponseCompleted()
    {
        ActiveRecv->Dec();
    }

    void RequestCompleted()
    {
        ActiveRequests->Dec();
        CompletedRequests->Inc();
    }

    void RequestAborted()
    {
        ActiveRequests->Dec();
        AbortedRequests->Inc();
    }

    void Error()
    {
        Errors->Inc();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TReconnect
{
private:
    const TDuration MaxDelay;

    std::optional<TBackoffDelayProvider> DelayProvider;
    TTimerHandle Timer;
    TAdaptiveLock Lock;

public:
    explicit TReconnect(TDuration maxDelay)
        : MaxDelay(maxDelay)
    {}

    ~TReconnect() = default;

    void Cancel()
    {
        auto guard = Guard(Lock);
        CancelLocked();
    }

    void Schedule()
    {
        Schedule(MIN_RECONNECT_DELAY);
    }

    void Schedule(TDuration minDelay)
    {
        auto guard = Guard(Lock);
        ScheduleLocked(minDelay, TDuration());
    }

    void InstantReschedule(TDuration minDelay)
    {
        auto guard = Guard(Lock);
        CancelLocked();
        ScheduleLocked(minDelay, INSTANT_RECONNECT_DELAY);
    }

    bool Hanging() const
    {
        auto guard = Guard(Lock);
        if (!DelayProvider) {
            return false;
        }
        return DelayProvider->GetDelay() >= MaxDelay / 2;
    }

    int Handle() const
    {
        return Timer.Handle();
    }

private:
    void CancelLocked()
    {
        DelayProvider.reset();
        Timer.Clear();
    }

    void ScheduleLocked(TDuration minDelay, TDuration initialDelay)
    {
        if (!DelayProvider) {
            DelayProvider.emplace(minDelay, MaxDelay);
        }
        const auto delay =
            initialDelay ? initialDelay : DelayProvider->GetDelayAndIncrease();
        Timer.Set(delay);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TClientRequestId: TListNode<TClientRequestId>
{
    ui64 ClientRequestId = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TClientEndpoint final
    : public IClientEndpoint
    , public NVerbs::ICompletionHandler
    , public std::enable_shared_from_this<TClientEndpoint>
{
    // TODO
    friend class TClient;
    friend class TCompletionPoller;
    friend struct TRequest;

private:
    NVerbs::IVerbsPtr Verbs;

    std::shared_ptr<rdma_event_channel> EventChannel;
    NVerbs::TConnectionPtr Connection;
    TString Host;
    ui32 Port;
    const TBuffer ExternalData;
    IClientRequestHandlerPtr Handler;
    TEndpointCountersPtr Counters;
    TLog Log;
    TReconnect Reconnect;

    // config might be adjusted during initial handshake
    TClientConfigPtr OriginalConfig;
    TClientConfig Config;
    const EWaitMode WaitMode;
    bool ResetConfig = false;

    TCompletionPoller* Poller = nullptr;

    std::atomic<EEndpointState> State = EEndpointState::Disconnected;
    std::atomic_flag StopFlag = ATOMIC_FLAG_INIT;

    NVerbs::TCompletionChannelPtr CompletionChannel = NVerbs::NullPtr;
    NVerbs::TCompletionQueuePtr CompletionQueue = NVerbs::NullPtr;

    TPromise<IClientEndpointPtr> StartResult;
    TPromise<void> StopResult = NewPromise<void>();

    const IClientConnectionHandlerPtr EndpointHandler;

    std::atomic<ui64> FlushStartCycles = 0;

    TBufferPool SendBuffers;
    TBufferPool RecvBuffers;
    std::atomic<ui64> BufferPoolGeneration = 0;
    TMutex AllocationLock;

    TPooledBuffer SendBuffer {};
    TPooledBuffer RecvBuffer {};
    TPooledBuffer EagerRecvBuffer {};

    TVector<TSendWr> SendWrs;
    TVector<TRecvWr> RecvWrs;

    TWorkQueue<TSendWr> SendQueue;
    TWorkQueue<TRecvWr> RecvQueue;

    TMemoryWindowsPool MemoryWindows;

    union {
        const ui64 Id = RandomNumber(Max<ui64>());
        struct {
            const ui32 RecvMagic;
            const ui32 SendMagic;
        };
    };
    ui16 Generation = Max<ui16>();

    TLockFreeList<TRequest> InputRequests;
    TLockFreeList<TClientRequestId> CancelRequests;
    TEventHandle CancelRequestEvent;
    TEventHandle RequestEvent;
    TEventHandle AbortRequestsEvent;
    TEventHandle DisconnectEvent;

    TSimpleList<TRequest> QueuedRequests;
    std::deque<ui32> InvalidationQueue;
    TActiveRequests ActiveRequests;

    std::atomic<ui64> ReqIdPool{0};

    ui32 NegotiatedEagerRequestBytes = 0;
    ui32 NegotiatedEagerResponseBytes = 0;
    ui32 MaxInlineData = 0;

public:
    static TClientEndpoint* FromEvent(rdma_cm_event* event)
    {
        Y_ABORT_UNLESS(event->id && event->id->context);
        return static_cast<TClientEndpoint*>(event->id->context);
    }

    TClientEndpoint(
        NVerbs::IVerbsPtr Verbs,
        std::shared_ptr<rdma_event_channel> eventChannel,
        NVerbs::TConnectionPtr connection,
        TString host,
        ui32 port,
        TBuffer externalData,
        TClientConfigPtr config,
        TEndpointCountersPtr stats,
        TLog log,
        IClientConnectionHandlerPtr handler);
    ~TClientEndpoint() override;

    // called from CM and CQ threads
    bool CheckState(EEndpointState expectedState) const;
    void ChangeState(EEndpointState expectedState, EEndpointState newState) noexcept;
    void Disconnect() noexcept;

    // called from CM thread
    void CreateQP();
    ui32 CreateQueuePair(ui32 maxInlineData);
    void SetupQP();
    void AttachEagerRecvBuffers();
    void DestroyQP() noexcept;
    void StartReceive() noexcept;
    void SetConnection(NVerbs::TConnectionPtr connection) noexcept;
    void FlushQueues() noexcept;
    void ClearDisconnectEvent() noexcept;
    bool ShouldStop() const;
    int ReconnectTimerHandle() const;
    int DisconnectEventHandle() const;

    // called from external thread
    TResultOrError<TClientRequestPtr> AllocateRequest(
        IClientRequestHandlerPtr handler,
        std::unique_ptr<TNullContext> context,
        size_t requestBytes,
        size_t responseBytes) noexcept override;
    ui64 SendRequest(
        TClientRequestPtr creq,
        TCallContextBasePtr callContext) noexcept override;
    void CancelRequest(ui64 reqId) noexcept override;
    void TryForceReconnect() noexcept override;
    size_t GetMaxBufferSize() const noexcept override;
    TFuture<void> Stop() noexcept override;

    // called from CQ thread
    void HandleCompletionEvent(ibv_wc* wc) noexcept override;
    bool HandleInputRequests() noexcept;
    bool HandleCancelRequests() noexcept;
    bool HandleCompletionEvents() noexcept;
    void AbortRequests() noexcept;
    bool ClientRequestsFlushed() const;
    bool WorkRequestsFlushed() const;
    bool FlushHanging() const;

    ui32 GetNegotiatedEagerRequestBytes() const;

private:
    // called from CQ thread
    void HandleQueuedRequests() noexcept;
    void HandleInvalidations() noexcept;
    void StartRequest(TRequestPtr req, TSendWr* send) noexcept;
    void SendRequest(TRequest* req, TSendWr* send) noexcept;
    void SendRequestCompleted(TSendWr* send) noexcept;
    void ReleaseEagerBuffer(TSendWr* send) noexcept;
    void BindBuffers(TRequest* req, TSendWr* send) noexcept;
    void BindInBuffer(TRequest* req, TSendWr* send) noexcept;
    void BindOutBuffer(TRequest* req, TSendWr* send) noexcept;
    void BindCompleted(TSendWr* send) noexcept;
    void RecvResponse(TRecvWr* recv) noexcept;
    void RecvResponseCompleted(TRecvWr* recv, ui32 byteLen) noexcept;
    void InvalidateInBuffer(TRequest* req, TSendWr* send) noexcept;
    void InvalidateOutBuffer(TRequest* req, TSendWr* send) noexcept;
    void InvalidateCompleted(TSendWr* send) noexcept;
    void InvalidateBuffers(TRequest* req) noexcept;
    void CompleteRequest(ui32 reqId) noexcept;
    void AbortRequest(TRequestPtr req, ui32 err, const TString& msg) noexcept;
    void FreeRequest(TRequest* creq) noexcept;
    bool PostSend(TRequest* req, TSendWr* send, ibv_send_wr* wr) noexcept;
    void HandleSendError(TSendWr* send) noexcept;
    int ValidateCompletion(ibv_wc* wc) noexcept;
    ui64 GetNewReqId() noexcept;
};

////////////////////////////////////////////////////////////////////////////////

TRequest::~TRequest()
{
    auto clientEndpoint = Endpoint.lock();
    if (clientEndpoint) {
        clientEndpoint->FreeRequest(this);
    }
}

////////////////////////////////////////////////////////////////////////////////

TClientEndpoint::TClientEndpoint(
        NVerbs::IVerbsPtr verbs,
        std::shared_ptr<rdma_event_channel> eventChannel,
        NVerbs::TConnectionPtr connection,
        TString host,
        ui32 port,
        TBuffer externalData,
        TClientConfigPtr config,
        TEndpointCountersPtr stats,
        TLog log,
        IClientConnectionHandlerPtr handler)
    : Verbs(std::move(verbs))
    , EventChannel(std::move(eventChannel))
    , Connection(std::move(connection))
    , Host(std::move(host))
    , Port(port)
    , ExternalData(std::move(externalData))
    , Counters(std::move(stats))
    , Log(log)
    , Reconnect(config->MaxReconnectDelay)
    , OriginalConfig(std::move(config))
    , Config(*OriginalConfig)
    , WaitMode(Config.WaitMode)
    , EndpointHandler(std::move(handler))
    , SendBuffers(Config.BufferPool)
    , RecvBuffers(Config.BufferPool)
{
    // user data attached to connection events
    Connection->context = this;

    Log.SetFormatter([=, this](ELogPriority p, TStringBuf msg) {
        Y_UNUSED(p);
        return TStringBuilder() << "[" << Id << "] " << msg;
    });

    RDMA_INFO(
        "start endpoint [host="
        << Host << " send_magic=" << Hex(SendMagic, HF_FULL)
        << " recv_magic=" << Hex(RecvMagic, HF_FULL) << "]");
}

TClientEndpoint::~TClientEndpoint()
{
    // release any leftover resources if endpoint hasn't been properly stopped
    if (Connection) {
        RDMA_INFO("release resources");
    }
    DestroyQP();
    RDMA_INFO("stop endpoint");
}

bool TClientEndpoint::CheckState(EEndpointState expectedState) const
{
    return State == expectedState;
}

void TClientEndpoint::ChangeState(
    EEndpointState expectedState,
    EEndpointState newState) noexcept
{
    auto actualState = State.exchange(newState);

    Y_ABORT_UNLESS(actualState == expectedState,
        "invalid state transition (new: %s, expected: %s, actual: %s)",
        GetEndpointStateName(newState),
        GetEndpointStateName(expectedState),
        GetEndpointStateName(actualState));

    RDMA_DEBUG(GetEndpointStateName(expectedState)
        << " -> " << GetEndpointStateName(newState));
}

void TClientEndpoint::CreateQP()
{
    CompletionChannel = Verbs->CreateCompletionChannel(Connection->verbs);
    SetNonBlock(CompletionChannel->fd, true);

    if (ResetConfig) {
        Config = *OriginalConfig;
        ResetConfig = false;
        NegotiatedEagerRequestBytes = 0;
    }
    NegotiatedEagerResponseBytes = 0;

    CompletionQueue = Verbs->CreateCompletionQueue(
        Connection->verbs,
        Config.SendQueueSize + Config.RecvQueueSize,   // send + recv
        this,
        CompletionChannel.get(),
        0);   // comp_vector

    const ui32 maxInlineData = Min<ui32>(
        Config.MaxInlineRequestBytes,
        sizeof(TRequestMessage) + Config.MaxEagerRequestBytes);

    MaxInlineData = 0;

    if (maxInlineData > RDMA_DEFAULT_INLINE_DATA) {
        try {
            MaxInlineData = Min(CreateQueuePair(maxInlineData), maxInlineData);
        } catch (const TServiceError& e) {
            RDMA_WARN(
                "unable to create QP with max_inline_data "
                << maxInlineData << ", inline requests are disabled: "
                << e.what());
            CreateQueuePair(RDMA_DEFAULT_INLINE_DATA);
        }
    } else {
        MaxInlineData =
            Min(CreateQueuePair(RDMA_DEFAULT_INLINE_DATA), maxInlineData);
    }

    int sendFlags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ;
    int recvFlags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE;

    if (Config.UseMemoryWindows) {
        if (Config.MemoryWindowsPoolSize == 0) {
            Config.MemoryWindowsPoolSize = Config.RecvQueueSize * 2;
            RDMA_INFO(
                "MemoryWindowsPoolSize is not configured, set to "
                << "RecvQueueSize * 2 = " << Config.MemoryWindowsPoolSize);
        }

        MemoryWindows.Init(Verbs, Connection->pd, Config.MemoryWindowsPoolSize);

        sendFlags |= IBV_ACCESS_MW_BIND;
        recvFlags |= IBV_ACCESS_MW_BIND;
    }

    with_lock (AllocationLock) {
        BufferPoolGeneration.fetch_add(1);
        SendBuffers.Init(Verbs, Connection->pd, sendFlags);
        RecvBuffers.Init(Verbs, Connection->pd, recvFlags);

        SendBuffer = SendBuffers.AcquireBuffer(
            Config.SendQueueSize * sizeof(TRequestMessage), true);

        RecvBuffer = RecvBuffers.AcquireBuffer(
            Config.RecvQueueSize * sizeof(TResponseMessage), true);
    }

    SendWrs.resize(Config.SendQueueSize);
    RecvWrs.resize(Config.RecvQueueSize);

    Generation++;

    if (Generation > 1) {
        RDMA_DEBUG("new generation " << Generation);
    }

    ui32 i = 0;
    ui64 requestMsg = SendBuffer.Address;
    for (auto& wr: SendWrs) {
        wr.wr.opcode = IBV_WR_SEND;

        wr.wr.wr_id = TWorkRequestId(SendMagic, Generation, i++).Id;
        wr.wr.sg_list = wr.sg_list;
        wr.wr.num_sge = 1;

        wr.sg_list[0].lkey = SendBuffer.LKey;
        wr.sg_list[0].addr = requestMsg;
        wr.sg_list[0].length = sizeof(TRequestMessage);
        wr.EagerBuffer = {};

        SendQueue.Push(&wr);
        requestMsg += sizeof(TRequestMessage);
    }

    ui32 j = 0;
    ui64 responseMsg = RecvBuffer.Address;
    for (auto& wr: RecvWrs) {
        wr.wr.wr_id = TWorkRequestId(RecvMagic, Generation, j++).Id;
        wr.wr.sg_list = wr.sg_list;
        wr.wr.num_sge = 1;

        wr.sg_list[0].lkey = RecvBuffer.LKey;
        wr.sg_list[0].addr = responseMsg;
        wr.sg_list[0].length = sizeof(TResponseMessage);

        RecvQueue.Push(&wr);
        responseMsg += sizeof(TResponseMessage);
    }
}

ui32 TClientEndpoint::CreateQueuePair(ui32 maxInlineData)
{
    ibv_qp_init_attr qp_attrs = {
        .qp_context = nullptr,
        .send_cq = CompletionQueue.get(),
        .recv_cq = CompletionQueue.get(),
        .cap = {
            .max_send_wr = Config.SendQueueSize,
            .max_recv_wr = Config.RecvQueueSize,
            .max_send_sge = RDMA_MAX_SEND_SGE,
            .max_recv_sge = RDMA_MAX_RECV_SGE,
            .max_inline_data = maxInlineData,
        },
        .qp_type = IBV_QPT_RC,
        .sq_sig_all = 1,
    };

    if (Config.VerbsQP) {
        Connection->qp = Verbs->CreateQP(Connection->pd, &qp_attrs);
    } else {
        Verbs->RdmaCreateQP(Connection.get(), &qp_attrs);
    }

    return qp_attrs.cap.max_inline_data;
}

void TClientEndpoint::SetupQP()
{
    ibv_qp_attr qpAttr{};
    int mask = 0;
    if (Config.QpMinRnrTimer > 0) {
        qpAttr.min_rnr_timer = Config.QpMinRnrTimer;
        mask |= IBV_QP_MIN_RNR_TIMER;
    }
    if (mask != 0) {
        Verbs->ModifyQP(Connection->qp, &qpAttr, mask);
    }
}

void TClientEndpoint::AttachEagerRecvBuffers()
{
    if (!NegotiatedEagerResponseBytes) {
        return;
    }

    with_lock (AllocationLock) {
        EagerRecvBuffer = RecvBuffers.AcquireBuffer(
            static_cast<size_t>(Config.RecvQueueSize) *
                NegotiatedEagerResponseBytes,
            true);
    }

    ui64 responsePayload = EagerRecvBuffer.Address;
    for (auto& wr: RecvWrs) {
        wr.wr.num_sge = 2;

        wr.sg_list[1].lkey = EagerRecvBuffer.LKey;
        wr.sg_list[1].addr = responsePayload;
        wr.sg_list[1].length = NegotiatedEagerResponseBytes;

        responsePayload += NegotiatedEagerResponseBytes;
    }
}

void TClientEndpoint::DestroyQP() noexcept
{
    if (Connection && Connection->qp) {
        if (Config.VerbsQP) {
            Verbs->DestroyQP(Connection->qp);
            Connection->qp = nullptr;
        } else {
            Verbs->RdmaDestroyQP(Connection.get());
        }
    }

    CompletionQueue.reset();
    CompletionChannel.reset();

    with_lock (AllocationLock) {
        if (SendBuffers.Initialized()) {
            SendBuffers.ReleaseBuffer(SendBuffer);
        }

        if (RecvBuffers.Initialized()) {
            RecvBuffers.ReleaseBuffer(RecvBuffer);
            RecvBuffers.ReleaseBuffer(EagerRecvBuffer);
        }
    }

    MemoryWindows.Clear();

    SendQueue.Clear();
    RecvQueue.Clear();

    FlushStartCycles = 0;
}

void TClientEndpoint::StartReceive() noexcept
{
    while (auto* recv = RecvQueue.Pop()) {
        RecvResponse(recv);
    }
}

// implements IClientEndpoint
TResultOrError<TClientRequestPtr> TClientEndpoint::AllocateRequest(
    IClientRequestHandlerPtr handler,
    std::unique_ptr<TNullContext> context,
    size_t requestBytes,
    size_t responseBytes) noexcept
{
    if (!CheckState(EEndpointState::Connected)) {
        return MakeError(E_RDMA_UNAVAILABLE, "unable to allocate request");
    }

    if (requestBytes > Config.MaxBufferSize) {
        return MakeError(E_FAIL, TStringBuilder()
            << "request exceeds maximum supported size " << requestBytes
            << " > " << Config.MaxBufferSize);
    }

    if (responseBytes > Config.MaxBufferSize) {
        return MakeError(E_FAIL, TStringBuilder()
            << "response exceeds maximum supported size " << responseBytes
            << " > " << Config.MaxBufferSize);
    }

    auto req = std::make_unique<TRequest>(
        shared_from_this(),
        std::move(handler),
        std::move(context));

    req->MaxResponseBytes = responseBytes;

    try {
        with_lock (AllocationLock) {
            req->BufferPoolGeneration = BufferPoolGeneration.load();

            if (requestBytes) {
                req->InBuffer = SendBuffers.AcquireBuffer(requestBytes);
                req->RequestStorage = req->InBuffer.ShareStorage();
            }

            if (responseBytes) {
                req->OutBuffer = RecvBuffers.AcquireBuffer(responseBytes);
                req->ResponseStorage = req->OutBuffer.ShareStorage();
            }
        }
    } catch (...) {
        RDMA_ERROR(
            "failed to allocate request with exception: "
            << CurrentExceptionMessage());
        Counters->Error();
        Disconnect();
        return MakeError(
            E_RDMA_UNAVAILABLE,
            TStringBuilder()
                << "failed to allocate request with exception: "
                << CurrentExceptionMessage());
    }

    // In case if AlignedDataEnabled is off, we can reduce the sending size but
    // not sending the empty tail of the buffer. If it is enabled, the caller
    // can set "WriteAtTheEnd" mode and empty space will be in the midle of the
    // buffer and reduction in this case is not safe.
    req->RequestBytes = static_cast<ui32>(
        Config.AlignedDataEnabled ? req->InBuffer.Length : requestBytes);

    req->RequestBuffer = TStringBuf {
        reinterpret_cast<char*>(req->InBuffer.Address),
        req->RequestBytes,
    };
    req->ResponseBuffer = TStringBuf {
        reinterpret_cast<char*>(req->OutBuffer.Address),
        req->OutBuffer.Length,
    };

    return TClientRequestPtr(std::move(req));
}

// implements IClientEndpoint
ui64 TClientEndpoint::SendRequest(
    TClientRequestPtr creq,
    TCallContextBasePtr callContext) noexcept
{
    TRequestPtr req(static_cast<TRequest*>(creq.release()));
    req->CallContext = std::move(callContext);

    auto clientReqId = GetNewReqId();
    req->ClientReqId = clientReqId;

    if (!CheckState(EEndpointState::Connected)) {
        AbortRequest(std::move(req), E_RDMA_UNAVAILABLE, "endpoint is unavailable");
        return clientReqId;
    }

    LWTRACK(
        RequestEnqueued,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);

    Counters->RequestEnqueued();
    req->State = ERequestState::Enqueued;
    InputRequests.Enqueue(std::move(req));

    if (WaitMode == EWaitMode::Poll) {
        RequestEvent.Set();
    }

    return clientReqId;
}

bool TClientEndpoint::HandleInputRequests() noexcept
{
    if (WaitMode == EWaitMode::Poll) {
        RequestEvent.Clear();
    }

    if (auto requests = InputRequests.DequeueAll()) {
        QueuedRequests.Append(std::move(requests));
        HandleQueuedRequests();
        return true;
    }

    return false;
}

void TClientEndpoint::HandleQueuedRequests() noexcept
{
    // in Poll mode events can get through in any state, so it's important to
    // cancel requests here, otherwise HandleInputEvent may get lost
    if (!CheckState(EEndpointState::Connected)) {
        while (QueuedRequests) {
            auto req = QueuedRequests.Dequeue();
            Y_ABORT_UNLESS(req);
            AbortRequest(std::move(req), E_RDMA_UNAVAILABLE, "endpoint is unavailable");
        }
        return;
    }

    // prioritize invalidations over new requests
    HandleInvalidations();

    while (QueuedRequests) {
        auto* send = SendQueue.Pop();
        if (!send) {
            // no more WRs available
            break;
        }

        auto req = QueuedRequests.Dequeue();
        Y_ABORT_UNLESS(req);

        if (req->BufferPoolGeneration != BufferPoolGeneration.load()) {
            // The caller's thread could have been preempted between the
            // state check in SendRequest() and InputRequests.Enqueue() for
            // the whole duration of a reconnect cycle - req->InBuffer/
            // OutBuffer may already belong to a torn down pool generation.
            SendQueue.Push(send);
            AbortRequest(
                std::move(req),
                E_RDMA_UNAVAILABLE,
                "buffer generation changed");
            continue;
        }

        Counters->RequestDequeued();

        if (req->State != ERequestState::Enqueued) {
            RDMA_ERROR(
                "request " << req->ReqId << " has unexpected state "
                            << req->State);

            QueuedRequests.Enqueue(std::move(req));
            Counters->RequestEnqueued();

            SendQueue.Push(send);
            Counters->Error();
            Disconnect();
            return;
        }

        StartRequest(std::move(req), send);
    }
}

void TClientEndpoint::HandleInvalidations() noexcept
{
    while (InvalidationQueue.size()) {
        auto* req = ActiveRequests.Get(InvalidationQueue.front());
        if (!req) {
            // request has been cancelled or timed out
            InvalidationQueue.pop_front();
            Counters->InvalidationDequeued();
            continue;
        }

        auto* send = SendQueue.Pop();
        if (!send) {
            // no more WRs available
            break;
        }

        InvalidationQueue.pop_front();
        Counters->InvalidationDequeued();

        if (req->State != ERequestState::InvalidateBuffers) {
            RDMA_ERROR(
                "request " << req->ReqId << " has unexpected state "
                           << req->State);

            SendQueue.Push(send);
            Counters->Error();
            Disconnect();
            return;
        }

        Counters->InvalidationStarted();
        send->context =
            reinterpret_cast<void*>(static_cast<uintptr_t>(req->ReqId));
        if (req->InMemoryWindow) {
            InvalidateInBuffer(req, send);
        } else {
            InvalidateOutBuffer(req, send);
        }
    }
}

void TClientEndpoint::CancelRequest(ui64 clientRequestId) noexcept
{
    if (!CheckState(EEndpointState::Connected)) {
        return;
    }

    auto reqIdForQueue = std::make_unique<TClientRequestId>();
    reqIdForQueue->ClientRequestId = clientRequestId;
    CancelRequests.Enqueue(std::move(reqIdForQueue));

    if (WaitMode == EWaitMode::Poll) {
        CancelRequestEvent.Set();
    }
}

size_t TClientEndpoint::GetMaxBufferSize() const noexcept
{
    return Config.MaxBufferSize;
}

void TClientEndpoint::TryForceReconnect() noexcept
{
    switch (State) {
        case EEndpointState::ResolvingAddress:
        case EEndpointState::ResolvingRoute:
        case EEndpointState::Connected:
            return;
        case EEndpointState::Connecting:
        case EEndpointState::Disconnecting:
        case EEndpointState::Disconnected:
            break;
    }

    RDMA_DEBUG("scheduling force reconnect");
    Reconnect.InstantReschedule(MIN_CONNECT_TIMEOUT / 2);
}

bool TClientEndpoint::HandleCancelRequests() noexcept
{
    if (WaitMode == EWaitMode::Poll) {
        CancelRequestEvent.Clear();
    }

    THashSet<ui64> clientRequestIdToCancel;
    for (auto req: CancelRequests.DequeueAll()) {
        clientRequestIdToCancel.emplace(req.ClientRequestId);
    }
    if (clientRequestIdToCancel.empty()) {
        return false;
    }
    auto wasCancelled = [&](const TRequest& req) {
        return clientRequestIdToCancel.contains(req.ClientReqId);
    };

    // cancel input and queued requests
    auto requests = InputRequests.DequeueAll();
    auto cancelled = requests.DequeueIf(wasCancelled);
    cancelled.Append(QueuedRequests.DequeueIf(wasCancelled));
    while (auto req = cancelled.Dequeue()) {
        RDMA_TRACE("request " << req->ReqId << " cancelled");
        AbortRequest(std::move(req), E_CANCELLED, "request was cancelled");
    }

    // cancel active requests
    cancelled.Append(ActiveRequests.PopCancelledRequests(clientRequestIdToCancel));
    while (auto req = cancelled.Dequeue()) {
        RDMA_TRACE("request " << req->ReqId << " cancelled");
        AbortRequest(std::move(req), E_CANCELLED, "request was cancelled");
    }

    if (!requests) {
        return false;
    }

    // handle new requests right away
    QueuedRequests.Append(std::move(requests));
    HandleQueuedRequests();
    return true;
}

void TClientEndpoint::AbortRequests() noexcept
{
    if (WaitMode == EWaitMode::Poll) {
        AbortRequestsEvent.Clear();
    }

    if (!CheckState(EEndpointState::Disconnecting)) {
        return;
    }

    auto requests = InputRequests.DequeueAll();
    if (requests) {
        QueuedRequests.Append(std::move(requests));
    }

    while (QueuedRequests) {
        auto req = QueuedRequests.Dequeue();
        Y_ABORT_UNLESS(req);
        RDMA_DEBUG("abort request " << req->ReqId);
        AbortRequest(std::move(req), E_RDMA_UNAVAILABLE, "endpoint is unavailable");
    }

    while (auto req = ActiveRequests.Pop()) {
        RDMA_DEBUG("abort request " << req->ReqId);
        AbortRequest(std::move(req), E_RDMA_UNAVAILABLE, "endpoint is unavailable");
    }
    ActiveRequests.ReleaseAbortedIds();

    // drop all invalidations
    Counters->InvalidationDequeued(InvalidationQueue.size());
    InvalidationQueue.clear();
}

void TClientEndpoint::AbortRequest(
    TRequestPtr req,
    ui32 err,
    const TString& msg) noexcept
{
    // Bound memory windows prevent MR/PD deallocation.
    // Destroying a memory window automatically invalidates it.
    // This ensures that no remote write can succeed after this point.
    // By destroying all memory windows, we ensure that subsequent
    // resource deallocation (PD/MR) succeeds.
    if (req->InMemoryWindow) {
        req->InMemoryWindow.reset();
        Counters->ReleaseMemoryWindow();
    }
    if (req->OutMemoryWindow) {
        req->OutMemoryWindow.reset();
        Counters->ReleaseMemoryWindow();
    }

    switch (req->State) {
        case ERequestState::Init:
            break;

        case ERequestState::Enqueued:
            Counters->RequestDequeued();
            break;

        case ERequestState::BindInBuffer:
        case ERequestState::BindOutBuffer:
            Counters->BindCompleted();
            Counters->RequestAborted();
            break;

        case ERequestState::SendRequest:
            if (NegotiatedEagerResponseBytes &&
                CheckState(EEndpointState::Connected))
            {
                // a late eager response is not stopped by the destroyed
                // memory window and must not be taken for a response to
                // another request with the same id
                ActiveRequests.KeepAbortedId(req->ReqId);
                if (ActiveRequests.AbortedIdsCount() ==
                    MAX_ABORTED_REQUEST_IDS + 1)
                {
                    RDMA_ERROR(
                        "too many aborted requests wait for a response");
                    Counters->Error();
                    Disconnect();
                }
            }
            [[fallthrough]];

        case ERequestState::Started:
        case ERequestState::InvalidateBuffers:
            Counters->RequestAborted();
            break;

        case ERequestState::InvalidateInBuffer:
        case ERequestState::InvalidateOutBuffer:
            Counters->InvalidationCompleted();
            Counters->RequestAborted();
            break;
    }

    size_t len = 0;

    if (req->BufferPoolGeneration == BufferPoolGeneration.load()) {
        len = SerializeError(
            err,
            msg,
            static_cast<TStringBuf>(req->OutBuffer));
    } else {
        // stale generation: OutBuffer belongs to a torn down pool, use the
        // preallocated error instead
        req->RequestBuffer = {};
        req->ResponseBuffer = TStringBuf(
            StaleGenerationError.data(), StaleGenerationError.length());
        len = StaleGenerationError.length();
    }

    auto* handler = req->Handler.get();
    handler->HandleResponse(std::move(req), RDMA_PROTO_FAIL, len);
}

bool TClientEndpoint::HandleCompletionEvents() noexcept
{
    try {
        ibv_cq* cq = CompletionQueue.get();

        if (WaitMode == EWaitMode::Poll) {
            Verbs->GetCompletionEvent(cq);
            Verbs->AckCompletionEvents(cq, 1);
            Verbs->RequestCompletionEvent(cq, 0);
        }

        // some sends might have been freed up, try it
        if (Verbs->PollCompletionQueue(cq, this)) {
            HandleQueuedRequests();
            return true;
        }

    } catch (const TServiceError& e) {
        RDMA_ERROR(e.what());
        Counters->Error();
        Disconnect();
        return true;
    }

    return false;
}

void TClientEndpoint::HandleSendError(TSendWr* send) noexcept
{
    const ui32 reqId =
        SafeCast<ui32>(reinterpret_cast<uintptr_t>(send->context));

    if (auto* req = ActiveRequests.Get(reqId)) {
        switch (req->State) {
            case ERequestState::BindInBuffer:
            case ERequestState::BindOutBuffer:
                Counters->BindCompleted();
                break;

            case ERequestState::SendRequest:
                Counters->SendRequestCompleted();
                break;

            case ERequestState::InvalidateInBuffer:
            case ERequestState::InvalidateOutBuffer:
                Counters->InvalidationCompleted();
                break;

            default:
                RDMA_ERROR(
                    send->wr.wr_id << " unexpected request " << reqId
                                   << " state " << req->State);
        }
    }
    ReleaseEagerBuffer(send);
    SendQueue.Push(send);
}

int TClientEndpoint::ValidateCompletion(ibv_wc* wc) noexcept
{
    auto id = TWorkRequestId(wc->wr_id);

    if (id.Magic == SendMagic && id.Index < SendWrs.size()) {
        auto* send = &SendWrs[id.Index];

        if (wc->status == IBV_WC_WR_FLUSH_ERR) {
            RDMA_TRACE(send << " " << NVerbs::GetStatusString(wc->status));
            HandleSendError(send);
            return -1;
        }
        if (wc->status != IBV_WC_SUCCESS) {
            RDMA_ERROR(send << " " << NVerbs::GetStatusString(wc->status));
            Counters->Error();
            HandleSendError(send);
            return -1;
        }
        if (wc->opcode != IBV_WC_SEND && wc->opcode != IBV_WC_BIND_MW &&
            wc->opcode != IBV_WC_LOCAL_INV)
        {
            RDMA_ERROR(
                send << " unexpected opcode "
                     << NVerbs::GetOpcodeName(wc->opcode));
            Counters->Error();
            HandleSendError(send);
            return -1;
        }
        return 0;
    }

    if (id.Magic == RecvMagic && id.Index < RecvWrs.size()) {
        auto* recv = &RecvWrs[id.Index];

        if (wc->status == IBV_WC_WR_FLUSH_ERR) {
            RDMA_TRACE(recv << " " << NVerbs::GetStatusString(wc->status));
            Counters->RecvResponseCompleted();
            RecvQueue.Push(recv);
            return -1;
        }
        if (wc->status != IBV_WC_SUCCESS) {
            RDMA_ERROR(recv << " " << NVerbs::GetStatusString(wc->status));
            Counters->Error();
            Counters->RecvResponseCompleted();
            RecvQueue.Push(recv);
            return -1;
        }
        if (wc->opcode != IBV_WC_RECV) {
            RDMA_ERROR(
                recv << " unexpected opcode "
                     << NVerbs::GetOpcodeName(wc->opcode));
            Counters->Error();
            Counters->RecvResponseCompleted();
            RecvQueue.Push(recv);
            return -1;
        }
        return 0;
    }

    RDMA_ERROR("unexpected wr_id " << NVerbs::PrintCompletion(wc));
    Counters->Error();
    return -1;
}

// implements NVerbs::ICompletionHandler
void TClientEndpoint::HandleCompletionEvent(ibv_wc* wc) noexcept
{
    auto id = TWorkRequestId(wc->wr_id);

    if (ValidateCompletion(wc)) {
        Disconnect();
        return;
    }

    switch (wc->opcode) {
        case IBV_WC_BIND_MW: {
            TSendWr* send = &SendWrs[id.Index];
            RDMA_TRACE(wc->opcode << " " << id << " completed");
            BindCompleted(send);
            break;
        }

        case IBV_WC_LOCAL_INV: {
            TSendWr* send = &SendWrs[id.Index];
            RDMA_TRACE(wc->opcode << " " << id << " completed");
            InvalidateCompleted(send);
            break;
        }

        case IBV_WC_SEND: {
            TSendWr* send = &SendWrs[id.Index];
            RDMA_TRACE(send << " completed");
            SendRequestCompleted(send);
            break;
        }

        case IBV_WC_RECV: {
            TRecvWr* recv = &RecvWrs[id.Index];
            RDMA_TRACE(recv << " completed");
            RecvResponseCompleted(recv, wc->byte_len);
            break;
        }

        default:
            RDMA_WARN("unhandled completion " << NVerbs::PrintCompletion(wc));
            break;
    }
}

void TClientEndpoint::StartRequest(TRequestPtr request, TSendWr* send) noexcept
{
    // hand request over to simplify error handling
    auto* req = request.get();
    req->ReqId = ActiveRequests.CreateId();
    ActiveRequests.Push(std::move(request));

    send->context = reinterpret_cast<void*>(static_cast<uintptr_t>(req->ReqId));

    auto* msg = send->Message();
    Zero(*msg);
    InitMessageHeader(msg);
    msg->ReqId = req->ReqId;
    msg->In = req->InBuffer;
    msg->In.Length = req->RequestBytes;
    msg->Out = req->OutBuffer;

    req->Eager = req->RequestBytes > 0 &&
                 req->RequestBytes <= NegotiatedEagerRequestBytes;

    ui32 sendBytes = sizeof(TRequestMessage);

    if (req->Eager) {
        msg->In.Address = 0;
        msg->In.RKey = 0;

        send->wr.num_sge = 2;
        send->sg_list[1].addr = req->InBuffer.Address;
        send->sg_list[1].length = req->RequestBytes;
        send->sg_list[1].lkey = req->InBuffer.LKey;

        sendBytes += req->RequestBytes;
    } else {
        send->wr.num_sge = 1;
    }

    send->wr.send_flags = sendBytes <= MaxInlineData ? IBV_SEND_INLINE : 0;

    req->EagerResponse =
        NegotiatedEagerResponseBytes &&
        req->MaxResponseBytes <= NegotiatedEagerResponseBytes;

    if (req->EagerResponse) {
        msg->Out.Address = 0;
        msg->Out.RKey = 0;
        msg->Out.Length =
            Min(req->OutBuffer.Length, NegotiatedEagerResponseBytes);
    }

    req->State = ERequestState::Started;
    Counters->RequestStarted();

    if (Config.UseMemoryWindows && !(req->Eager && req->EagerResponse)) {
        BindBuffers(req, send);
    } else {
        SendRequest(req, send);
    }
}

// returns true in case of an error
bool TClientEndpoint::PostSend(
    TRequest* req,
    TSendWr* send,
    ibv_send_wr* wr) noexcept
{
    try {
        Verbs->PostSend(Connection->qp, wr);
        RDMA_TRACE(*wr << " [request=" << req->ReqId << "]" << " posted");
        return false;
    }
    catch (const TServiceError& e) {
        RDMA_ERROR(*wr << " " << e.what());
        SendQueue.Push(send);
        Counters->Error();
        Disconnect();
        return true;
    }
}

void TClientEndpoint::BindBuffers(TRequest* req, TSendWr* send) noexcept
{
    try {
        if (!req->Eager) {
            req->InMemoryWindow = MemoryWindows.Acquire();
            Counters->AcquireMemoryWindow();
        }

        if (!req->EagerResponse) {
            req->OutMemoryWindow = MemoryWindows.Acquire();
            Counters->AcquireMemoryWindow();
        }

        Counters->BindStarted();
        if (req->Eager) {
            BindOutBuffer(req, send);
        } else {
            BindInBuffer(req, send);
        }
    }
    catch (const TServiceError& e) {
        RDMA_ERROR(send << " " << e.what());

        if (req->InMemoryWindow) {
            req->InMemoryWindow.reset();
            Counters->ReleaseMemoryWindow();
        }

        SendQueue.Push(send);
        Counters->Error();
        Disconnect();
    }
}

void TClientEndpoint::BindInBuffer(TRequest* req, TSendWr* send) noexcept
{
    req->State = ERequestState::BindInBuffer;

    TBindWr wr(
        send->wr.wr_id,
        req->InBuffer,
        req->InMemoryWindow.get(),
        IBV_ACCESS_REMOTE_READ);

    if (PostSend(req, send, &wr)) {
        return;
    }

    LWTRACK(
        BindInBufferStarted,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);
}

void TClientEndpoint::BindOutBuffer(TRequest* req, TSendWr* send) noexcept
{
    req->State = ERequestState::BindOutBuffer;

    TBindWr wr(
        send->wr.wr_id,
        req->OutBuffer,
        req->OutMemoryWindow.get(),
        IBV_ACCESS_REMOTE_WRITE);

    if (PostSend(req, send, &wr)) {
        return;
    }

    LWTRACK(
        BindOutBufferStarted,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);
}

void TClientEndpoint::SendRequest(TRequest* req, TSendWr* send) noexcept
{
    req->State = ERequestState::SendRequest;

    if (PostSend(req, send, &send->wr)) {
        return;
    }

    if (req->Eager) {
        // The NIC reads the eager payload from InBuffer until the SEND
        // completes, which may happen after the request itself is gone. The WR
        // takes the buffer over, so FreeRequest() can't return it to the pool
        // while the NIC still reads it; ReleaseEagerBuffer() frees it on SEND
        // completion or flush. RequestBuffer points into the same memory, so it
        // goes too.
        send->EagerBuffer = req->InBuffer;
        req->InBuffer = {};
        req->RequestBuffer = {};
    }

    LWTRACK(
        SendRequestStarted,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);

    Counters->SendRequestStarted();
}

void TClientEndpoint::BindCompleted(TSendWr* send) noexcept
{
    const ui32 reqId =
        SafeCast<ui32>(reinterpret_cast<uintptr_t>(send->context));
    auto* req = ActiveRequests.Get(reqId);

    // request got cancelled before bind completed
    if (req == nullptr) {
        SendQueue.Push(send);
        return;
    }

    switch (req->State) {
        case ERequestState::BindInBuffer:
            LWTRACK(
                BindInBufferCompleted,
                req->CallContext->LWOrbit,
                req->CallContext->RequestId);

            send->Message()->In.RKey = req->InMemoryWindow->rkey;
            if (req->EagerResponse) {
                Counters->BindCompleted();
                SendRequest(req, send);
            } else {
                BindOutBuffer(req, send);
            }
            break;

        case ERequestState::BindOutBuffer:
            LWTRACK(
                BindOutBufferCompleted,
                req->CallContext->LWOrbit,
                req->CallContext->RequestId);

            Counters->BindCompleted();

            send->Message()->Out.RKey = req->OutMemoryWindow->rkey;
            SendRequest(req, send);
            break;

        default:
            RDMA_ERROR(
                "bind " << send->wr << " completed in unexpected state "
                        << req->State);

            SendQueue.Push(send);
            Counters->Error();
            Disconnect();
            return;
    }
}

void TClientEndpoint::SendRequestCompleted(TSendWr* send) noexcept
{
    const ui32 reqId =
        SafeCast<ui32>(reinterpret_cast<uintptr_t>(send->context));

    ReleaseEagerBuffer(send);
    Counters->SendRequestCompleted();
    SendQueue.Push(send);

    if (auto* req = ActiveRequests.Get(reqId)) {
        LWTRACK(
            SendRequestCompleted,
            req->CallContext->LWOrbit,
            req->CallContext->RequestId);
    }
    // request has been completed or aborted
}

void TClientEndpoint::ReleaseEagerBuffer(TSendWr* send) noexcept
{
    if (send->EagerBuffer.Chunk) {
        with_lock (AllocationLock) {
            SendBuffers.ReleaseBuffer(send->EagerBuffer);
        }
    }
}

void TClientEndpoint::RecvResponse(TRecvWr* recv) noexcept
{
    auto* responseMsg = recv->Message();
    Zero(*responseMsg);

    try {
        Verbs->PostRecv(Connection->qp, &recv->wr);
        RDMA_TRACE(recv << " posted");

    } catch (const TServiceError& e) {
        RDMA_ERROR(recv << " " << e.what());
        Counters->Error();
        RecvQueue.Push(recv);
        Disconnect();
        return;
    }

    Counters->RecvResponseStarted();
}

void TClientEndpoint::RecvResponseCompleted(
    TRecvWr* recv,
    ui32 byteLen) noexcept
{
    auto* msg = recv->Message();

    if (!IsValidMessageHeader(msg)) {
        RDMA_ERROR(recv << " invalid message header");
        Counters->RecvResponseCompleted();
        Counters->Error();
        RecvResponse(recv);
        Disconnect();
        return;
    }

    const ui32 reqId = msg->ReqId;
    const ui32 status = msg->Status;
    const ui32 responseBytes = msg->ResponseBytes;

    auto* req = ActiveRequests.Get(reqId);

    // An eager response is TResponseMessage followed by exactly ResponseBytes
    // of payload. Otherwise only TResponseMessage is received, and the
    // payload, if any, has already been written by RDMA_WRITE.
    const bool eager = byteLen > sizeof(TResponseMessage);
    const bool validLength =
        eager ? byteLen == sizeof(TResponseMessage) + responseBytes
              : byteLen == sizeof(TResponseMessage);
    const bool fitsRecvBuffer =
        !eager || responseBytes <= NegotiatedEagerResponseBytes;
    const bool fitsOutBuffer =
        !eager || !req || responseBytes <= req->OutBuffer.Length;

    if (!validLength || !fitsRecvBuffer || !fitsOutBuffer) {
        RDMA_ERROR(
            recv << " unexpected message length " << byteLen
                 << ", response payload " << responseBytes);
        Counters->RecvResponseCompleted();
        Counters->Error();
        RecvResponse(recv);
        Disconnect();
        return;
    }

    if (eager && req) {
        memcpy(
            reinterpret_cast<void*>(req->OutBuffer.Address),
            reinterpret_cast<const void*>(recv->sg_list[1].addr),
            responseBytes);
    }

    Counters->RecvResponseCompleted();
    RecvResponse(recv);

    // request has been aborted
    if (!req) {
        RDMA_INFO(
            "late response to request " << reqId << ", status " << status);
        ActiveRequests.ReleaseAbortedId(reqId);
        return;
    }

    req->Status = status;
    req->ResponseBytes = responseBytes;

    LWTRACK(
        RecvResponseCompleted,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);

    if (req->InMemoryWindow || req->OutMemoryWindow) {
        InvalidateBuffers(req);
    } else {
        CompleteRequest(req->ReqId);
    }
}

void TClientEndpoint::InvalidateBuffers(TRequest* req) noexcept
{
    req->State = ERequestState::InvalidateBuffers;

    LWTRACK(
        RequestQueuedForInvalidation,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);

    RDMA_TRACE("invalidate request " << req->ReqId << " buffers");

    InvalidationQueue.push_back(req->ReqId);
    Counters->InvalidationEnqueued();
}

void TClientEndpoint::CompleteRequest(ui32 reqId) noexcept
{
    auto req = ActiveRequests.Pop(reqId);
    Y_ABORT_UNLESS(req);

    RDMA_TRACE("request " << reqId << " completed");
    Counters->RequestCompleted();

    auto* handler = req->Handler.get();
    ui32 status = req->Status;
    ui32 responseBytes = req->ResponseBytes;

    handler->HandleResponse(std::move(req), status, responseBytes);
}

void TClientEndpoint::InvalidateInBuffer(TRequest* req, TSendWr* send) noexcept
{
    req->State = ERequestState::InvalidateInBuffer;

    ibv_send_wr wr = {
        .wr_id = send->wr.wr_id,
        .opcode = IBV_WR_LOCAL_INV,
        .invalidate_rkey = req->InMemoryWindow->rkey,
    };

    if (PostSend(req, send, &wr)) {
        return;
    }

    LWTRACK(
        InvalidateInBufferStarted,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);
}

void TClientEndpoint::InvalidateOutBuffer(
    TRequest* req,
    TSendWr* send) noexcept
{
    req->State = ERequestState::InvalidateOutBuffer;

    ibv_send_wr wr = {
        .wr_id = send->wr.wr_id,
        .opcode = IBV_WR_LOCAL_INV,
        .invalidate_rkey = req->OutMemoryWindow->rkey,
    };

    if (PostSend(req, send, &wr)) {
        return;
    }

    LWTRACK(
        InvalidateOutBufferStarted,
        req->CallContext->LWOrbit,
        req->CallContext->RequestId);
}

void TClientEndpoint::InvalidateCompleted(TSendWr* send) noexcept
{
    const ui32 reqId =
        SafeCast<ui32>(reinterpret_cast<uintptr_t>(send->context));
    auto* req = ActiveRequests.Get(reqId);

    // request was aborted before invalidate completed
    if (req == nullptr) {
        SendQueue.Push(send);
        return;
    }

    switch (req->State) {
        case ERequestState::InvalidateInBuffer:
            LWTRACK(
                InvalidateInBufferCompleted,
                req->CallContext->LWOrbit,
                req->CallContext->RequestId);

            MemoryWindows.Release(std::move(req->InMemoryWindow));
            Counters->ReleaseMemoryWindow();
            if (req->OutMemoryWindow) {
                InvalidateOutBuffer(req, send);
            } else {
                SendQueue.Push(send);
                Counters->InvalidationCompleted();
                CompleteRequest(req->ReqId);
            }
            break;

        case ERequestState::InvalidateOutBuffer:
            LWTRACK(
                InvalidateOutBufferCompleted,
                req->CallContext->LWOrbit,
                req->CallContext->RequestId);

            SendQueue.Push(send);
            MemoryWindows.Release(std::move(req->OutMemoryWindow));
            Counters->ReleaseMemoryWindow();
            Counters->InvalidationCompleted();
            CompleteRequest(req->ReqId);
            break;

        default:
            RDMA_ERROR(
                "invalidate " << send->wr << " completed in unexpected state "
                              << req->State);

            SendQueue.Push(send);
            Counters->Error();
            Disconnect();
            return;
    }
}

TFuture<void> TClientEndpoint::Stop() noexcept
{
    if (!StopFlag.test_and_set()) {
        Disconnect();
    }
    return StopResult.GetFuture();
}

bool TClientEndpoint::ShouldStop() const
{
    return StopFlag.test();
}

void TClientEndpoint::SetConnection(NVerbs::TConnectionPtr connection) noexcept
{
    connection->context = this;
    Connection = std::move(connection);
}

int TClientEndpoint::ReconnectTimerHandle() const
{
    return Reconnect.Handle();
}

void TClientEndpoint::FlushQueues() noexcept
{
    RDMA_DEBUG("flush queues");

    try {
        ibv_qp_attr attr = {.qp_state = IBV_QPS_ERR};
        Verbs->ModifyQP(Connection->qp, &attr, IBV_QP_STATE);
        FlushStartCycles = GetCycleCount();

    } catch (const TServiceError& e) {
        RDMA_ERROR(e.what());
        Counters->Error();
    }
}

int TClientEndpoint::DisconnectEventHandle() const
{
    return DisconnectEvent.Handle();
}

void TClientEndpoint::ClearDisconnectEvent() noexcept
{
    DisconnectEvent.Clear();
}

void TClientEndpoint::Disconnect() noexcept
{
    switch (State) {
        // queues are empty, reconnect is scheduled, nothing to do
        case EEndpointState::Disconnecting:
        case EEndpointState::Disconnected:
        case EEndpointState::Connecting:
            return;

        // schedule reconnect
        case EEndpointState::ResolvingAddress:
        case EEndpointState::ResolvingRoute:
            Reconnect.Schedule();
            return;

        // disconnect
        case EEndpointState::Connected:
            DisconnectEvent.Set();
            return;
    }
}

bool TClientEndpoint::ClientRequestsFlushed() const
{
    return ActiveRequests.Empty()
        && !InputRequests
        && !QueuedRequests
        && !CancelRequests;
}

bool TClientEndpoint::WorkRequestsFlushed() const
{
    return SendQueue.Size() == Config.SendQueueSize
        && RecvQueue.Size() == Config.RecvQueueSize;
}

bool TClientEndpoint::FlushHanging() const
{
    auto start = FlushStartCycles.load();
    return start &&
           CyclesToDurationSafe(GetCycleCount() - start) >= Config.FlushTimeout;
}

void TClientEndpoint::FreeRequest(TRequest* req) noexcept
{
    with_lock (AllocationLock) {
        if (req->BufferPoolGeneration != BufferPoolGeneration.load()) {
            // Late request destruction after reconnect: InBuffer/OutBuffer
            // were acquired eagerly in AllocateRequest() and belong to an
            // older pool generation, so they cannot be safely released via
            // the current SendBuffers/RecvBuffers.
            return;
        }

        // destroy memory windows that haven't been properly invalidated
        if (req->InMemoryWindow) {
            req->InMemoryWindow.reset();
            Counters->ReleaseMemoryWindow();
        }
        if (req->OutMemoryWindow) {
            req->OutMemoryWindow.reset();
            Counters->ReleaseMemoryWindow();
        }

        SendBuffers.ReleaseBuffer(req->InBuffer);
        RecvBuffers.ReleaseBuffer(req->OutBuffer);
    }
}

ui64 TClientEndpoint::GetNewReqId() noexcept
{
    return ReqIdPool.fetch_add(1);
}

ui32 TClientEndpoint::GetNegotiatedEagerRequestBytes() const
{
    return NegotiatedEagerRequestBytes;
}

////////////////////////////////////////////////////////////////////////////////

struct IConnectionEventHandler
{
    virtual ~IConnectionEventHandler() = default;

    virtual void HandleConnectionEvent(NVerbs::TConnectionEventPtr event) = 0;
    virtual void Reconnect(TClientEndpoint* endpoint) = 0;
    virtual void Disconnect(TClientEndpoint* endpoint) = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TConnectionPoller final
    : public IStartable
    , private ISimpleThread
{
private:
    // events must fit into EVENT_MASK
    enum EPollEvent
    {
        ConnectionEvent = 0,
        ReconnectTimer = 1,
        DisconnectEvent = 2,
    };

private:
    NVerbs::IVerbsPtr Verbs;

    IConnectionEventHandler* EventHandler;
    TLog Log;

    std::shared_ptr<rdma_event_channel> EventChannel;
    TPollHandle PollHandle;

    TAtomic StopFlag = 0;
    TEventHandle StopEvent;

public:
    TConnectionPoller(
            NVerbs::IVerbsPtr verbs,
            IConnectionEventHandler* eventHandler,
            TLog log)
        : Verbs(std::move(verbs))
        , EventHandler(eventHandler)
        , Log(log)
    {
        PollHandle.Attach(StopEvent.Handle(), EPOLLIN);

        EventChannel = Verbs->CreateEventChannel();
        SetNonBlock(EventChannel->fd, true);
        PollHandle.Attach(
            EventChannel->fd,
            EPOLLIN,
            PtrEventTag(EventChannel.get(), EPollEvent::ConnectionEvent));
    }

    void Start() override
    {
        ISimpleThread::Start();
    }

    void Stop() override
    {
        AtomicSet(StopFlag, 1);
        StopEvent.Set();

        Join();
    }

    std::shared_ptr<rdma_event_channel> GetEventChannel() const
    {
        return EventChannel;
    }

    NVerbs::TConnectionPtr CreateConnection(ui8 tos)
    {
        return Verbs->CreateConnection(
            EventChannel.get(),
            nullptr,    // context
            RDMA_PS_TCP,
            tos);
    }

    void Attach(TClientEndpoint* endpoint)
    {
        PollHandle.Attach(
            endpoint->DisconnectEventHandle(),
            EPOLLIN,
            PtrEventTag(endpoint, EPollEvent::DisconnectEvent));

        PollHandle.Attach(
            endpoint->ReconnectTimerHandle(),
            EPOLLIN | EPOLLET,
            PtrEventTag(endpoint, EPollEvent::ReconnectTimer));
    }

    void Detach(TClientEndpoint* endpoint)
    {
        PollHandle.Detach(endpoint->ReconnectTimerHandle());
        PollHandle.Detach(endpoint->DisconnectEventHandle());
    }

private:
    bool ShouldStop() const
    {
        return AtomicGet(StopFlag) != 0;
    }

    void* ThreadProc() override
    {
        NCloud::SetCurrentThreadName("RDMA.CM");

        while (!ShouldStop()) {
            size_t signaled = PollHandle.Wait(POLL_TIMEOUT);

            for (size_t i = 0; i < signaled; ++i) {
                const auto& event = PollHandle.GetEvent(i);

                if (!event.events || !event.data.ptr) {
                    continue;
                }

                switch (EventFromTag(event.data.ptr)) {
                    case EPollEvent::ConnectionEvent:
                        HandleConnectionEvents();
                        break;

                    case EPollEvent::ReconnectTimer:
                        EventHandler->Reconnect(
                            PtrFromTag<TClientEndpoint>(event.data.ptr));
                        break;

                    case EPollEvent::DisconnectEvent:
                        EventHandler->Disconnect(
                            PtrFromTag<TClientEndpoint>(event.data.ptr));
                        break;
                }
            }
        }

        return nullptr;
    }

    NVerbs::TConnectionEventPtr GetConnectionEvent()
    {
        try {
            return Verbs->GetConnectionEvent(EventChannel.get());

        } catch (const TServiceError &e) {
            RDMA_ERROR(e.what());
            return NVerbs::NullPtr;
        }
    }

    void HandleConnectionEvents()
    {
        while (auto event = GetConnectionEvent()) {
            EventHandler->HandleConnectionEvent(std::move(event));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TCompletionPoller final
    : public IStartable
    , private ISimpleThread
{
private:
    // events must fit into EVENT_MASK
    enum EPollEvent
    {
        Completion = 0,
        Request = 1,
        AbortRequests = 2,
        CancelRequest = 3,
    };

private:
    NVerbs::IVerbsPtr Verbs;

    TClientConfigPtr Config;
    TLog Log;

    TRCUList<TClientEndpointPtr> Endpoints;
    TPollHandle PollHandle;

    TAtomic StopFlag = 0;
    TEventHandle StopEvent;

public:
    TCompletionPoller(
            NVerbs::IVerbsPtr verbs,
            TClientConfigPtr config,
            TLog log)
        : Verbs(std::move(verbs))
        , Config(std::move(config))
        , Log(log)
    {
        if (Config->WaitMode == EWaitMode::Poll) {
            PollHandle.Attach(StopEvent.Handle(), EPOLLIN);
        }
    }

    void Start() override
    {
        ISimpleThread::Start();
    }

    void Stop() override
    {
        AtomicSet(StopFlag, 1);

        if (Config->WaitMode == EWaitMode::Poll) {
            StopEvent.Set();
        }

        Join();
    }

    void Acquire(TClientEndpointPtr endpoint)
    {
        endpoint->Poller = this;
        Endpoints.Add(std::move(endpoint));
    }

    void Release(TClientEndpoint* endpoint)
    {
        endpoint->Poller = nullptr;
        Endpoints.Delete([=](auto x) {
            return endpoint == x.get();
        });
    }

    void Attach(TClientEndpoint* endpoint)
    {
        if (Config->WaitMode == EWaitMode::Poll) {
            PollHandle.Attach(
                endpoint->CompletionChannel->fd,
                EPOLLIN,
                PtrEventTag(endpoint, EPollEvent::Completion));

            PollHandle.Attach(
                endpoint->RequestEvent.Handle(),
                EPOLLIN,
                PtrEventTag(endpoint, EPollEvent::Request));

            PollHandle.Attach(
                endpoint->CancelRequestEvent.Handle(),
                EPOLLIN,
                PtrEventTag(endpoint, EPollEvent::CancelRequest));

            PollHandle.Attach(
                endpoint->AbortRequestsEvent.Handle(),
                EPOLLIN,
                PtrEventTag(endpoint, EPollEvent::AbortRequests));

            Verbs->RequestCompletionEvent(endpoint->CompletionQueue.get(), 0);
        }
    }

    void Detach(TClientEndpoint* endpoint)
    {
        if (Config->WaitMode == EWaitMode::Poll) {
            PollHandle.Detach(endpoint->CompletionChannel->fd);
            PollHandle.Detach(endpoint->RequestEvent.Handle());
            PollHandle.Detach(endpoint->CancelRequestEvent.Handle());
            PollHandle.Detach(endpoint->AbortRequestsEvent.Handle());
        }
    }

    auto GetEndpoints()
    {
        return Endpoints.Get();
    }

private:
    bool ShouldStop() const
    {
        return AtomicGet(StopFlag) != 0;
    }

    void* ThreadProc() override
    {
        SetHighestThreadPriority();
        NCloud::SetCurrentThreadName("RDMA.CQ");

        switch (Config->WaitMode) {
            case EWaitMode::Poll:
                Execute<EWaitMode::Poll>();
                break;

            case EWaitMode::BusyWait:
                Execute<EWaitMode::BusyWait>();
                break;

            case EWaitMode::AdaptiveWait:
                Execute<EWaitMode::AdaptiveWait>();
                break;
        }

        return nullptr;
    }

    void HandlePollEvent(const epoll_event& event)
    {
        auto* endpoint = PtrFromTag<TClientEndpoint>(event.data.ptr);

        switch (EventFromTag(event.data.ptr)) {
            case EPollEvent::Completion:
                endpoint->HandleCompletionEvents();
                break;

            case EPollEvent::Request:
                endpoint->HandleInputRequests();
                break;

            case EPollEvent::CancelRequest:
                endpoint->HandleCancelRequests();
                break;

            case EPollEvent::AbortRequests:
                endpoint->AbortRequests();
                break;
        }
    }

    void HandlePollEvents()
    {
        // wait for completion events
        size_t signaled = PollHandle.Wait(POLL_TIMEOUT);

        for (size_t i = 0; i < signaled; ++i) {
            const auto& event = PollHandle.GetEvent(i);

            if (event.events && event.data.ptr) {
                HandlePollEvent(event);
            }
        }
    }

    bool HandleEvents()
    {
        auto endpoints = Endpoints.Get();
        auto hasWork = false;

        for (const auto& endpoint: *endpoints) {
            if (endpoint->CheckState(EEndpointState::Connected)) {
                hasWork |= endpoint->HandleCancelRequests();
                hasWork |= endpoint->HandleInputRequests();
                hasWork |= endpoint->HandleCompletionEvents();
            }
            if (endpoint->CheckState(EEndpointState::Disconnecting)) {
                hasWork |= endpoint->HandleCancelRequests();
                hasWork |= endpoint->HandleCompletionEvents();
                endpoint->AbortRequests();
            }
        }

        return hasWork;
    }

    void DropTimedOutRequests()
    {
        auto endpoints = Endpoints.Get();

        for (const auto& endpoint: *endpoints) {
            if (!endpoint->CheckState(EEndpointState::Connected)) {
                continue;
            }

            auto requests = endpoint->ActiveRequests.PopTimedOutRequests(
                DurationToCyclesSafe(Config->MaxResponseDelay));

            for (auto& request: requests) {
                const ui32 reqId = request->ReqId;
                RDMA_DEBUG(endpoint->Log, "request " << reqId << " timed out");

                endpoint->AbortRequest(
                    std::move(request),
                    E_TIMEOUT,
                    TStringBuilder() << "request " << reqId << " timed out "
                                     << "[peer=" << endpoint->Host << ":"
                                     << endpoint->Port << "]");
            }
        }
    }

    void DisconnectFlushed()
    {
        auto endpoints = Endpoints.Get();

        for (const auto& endpoint: *endpoints) {
            if (!endpoint->CheckState(EEndpointState::Disconnecting)) {
                continue;
            }

            if (!endpoint->ClientRequestsFlushed()) {
                continue;
            }

            if (!endpoint->WorkRequestsFlushed()) {
                if (!endpoint->FlushHanging()) {
                    continue;
                }
                // either we have a bug or underlying layer didn't flush WRs in time
                RDMA_ERROR(endpoint->Log, "flush timeout "
                    << "[send_queue.size=" << endpoint->SendQueue.Size()
                    << " recv_queue.size=" << endpoint->RecvQueue.Size() << "]");
            }

            // detach immediately to prevent completions from arriving during
            // destruction sequence
            Detach(endpoint.get());

            endpoint->ChangeState(
                EEndpointState::Disconnecting,
                EEndpointState::Disconnected);

            RDMA_INFO(endpoint->Log, "disconnected");
        }
    }

    template <EWaitMode WaitMode>
    void Execute()
    {
        TAdaptiveWait aw(
            Config->AdaptiveWaitSleepDuration,
            Config->AdaptiveWaitSleepDelay);

        while (!ShouldStop()) {
            switch (WaitMode) {
                case EWaitMode::Poll:
                    HandlePollEvents();
                    break;

                case EWaitMode::BusyWait:
                    HandleEvents();
                    break;

                case EWaitMode::AdaptiveWait:
                    if (HandleEvents()) {
                        aw.Reset();
                    } else {
                        aw.Sleep();
                    }
            }

            DropTimedOutRequests();
            DisconnectFlushed();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TClient final
    : public IClient
    , public IConnectionEventHandler
{
private:
    NVerbs::IVerbsPtr Verbs;

    TObservabilityProvider ObservabilityProvider;

    TClientConfigPtr Config;
    TEndpointCountersPtr Counters;
    TLog Log;

    TConnectionPollerPtr ConnectionPoller;
    TVector<TCompletionPollerPtr> CompletionPollers;

public:
    TClient(
        NVerbs::IVerbsPtr verbs,
        TObservabilityProvider observabilityProvider,
        TClientConfigPtr config);

    // called from external thread
    void Start() noexcept override;
    void Stop() noexcept override;
    TFuture<IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        TBuffer externalData) noexcept override;
    TResultOrError<IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        IClientConnectionHandlerPtr handler,
        TBuffer externalData) noexcept override;
    void DumpHtml(IOutputStream& out) const override;
    bool IsAlignedDataEnabled() const override;

private:
    // called from external thread
    void HandleConnectionEvent(
        NVerbs::TConnectionEventPtr event) noexcept override;

    // called from CM thread
    void Reconnect(TClientEndpoint* endpont) noexcept override;
    void Disconnect(TClientEndpoint* endpont) noexcept override;
    void BeginResolveAddress(TClientEndpoint* endpoint) noexcept;
    void BeginResolveRoute(TClientEndpoint* endpoint) noexcept;
    void BeginConnect(TClientEndpoint* endpoint) noexcept;
    void HandleDisconnected(TClientEndpoint* endpoint) noexcept;
    void HandleConnected(
        TClientEndpoint* endpoint,
        NVerbs::TConnectionEventPtr event) noexcept;
    void HandleRejected(
        TClientEndpoint* endpoint,
        NVerbs::TConnectionEventPtr event) noexcept;
    TCompletionPoller& PickPoller() noexcept;
    void ReleaseResources(TClientEndpoint* endpoint) noexcept;
};

////////////////////////////////////////////////////////////////////////////////

TClient::TClient(
        NVerbs::IVerbsPtr verbs,
        TObservabilityProvider observabilityProvider,
        TClientConfigPtr config)
    : Verbs(std::move(verbs))
    , ObservabilityProvider(std::move(observabilityProvider))
    , Config(std::move(config))
    , Counters(new TEndpointCounters())
{
    // check basic functionality for early problem detection
    Verbs->GetDeviceList();
    Verbs->GetAddressInfo("localhost", 10020, nullptr);
}

void TClient::Start() noexcept
{
    Log = ObservabilityProvider.CreateLog();

    RDMA_INFO("start client");

    auto countersGroup = ObservabilityProvider.CreateCounters();
    Counters->Register(*countersGroup);

    CompletionPollers.resize(Config->PollerThreads);
    for (size_t i = 0; i < CompletionPollers.size(); ++i) {
        CompletionPollers[i] = std::make_unique<TCompletionPoller>(
            Verbs,
            Config,
            Log);
        CompletionPollers[i]->Start();
    }

    Config->Validate(Log);

    try {
        ConnectionPoller = std::make_unique<TConnectionPoller>(Verbs, this, Log);
        ConnectionPoller->Start();

    } catch (const TServiceError &e) {
        RDMA_ERROR("unable to start client: " << e.what());
        Stop();
    }
}

void TClient::Stop() noexcept
{
    if (ConnectionPoller) {
        ConnectionPoller->Stop();
        ConnectionPoller.reset();
    }

    for (auto& poller: CompletionPollers) {
        poller->Stop();
    }
    CompletionPollers.clear();

    RDMA_INFO("stop client");
}

// implements IClient
TResultOrError<IClientEndpointPtr> TClient::StartEndpoint(
    TString host,
    ui32 port,
    IClientConnectionHandlerPtr handler,
    TBuffer externalData) noexcept
{
    if (ConnectionPoller == nullptr) {
        return MakeError(E_RDMA_UNAVAILABLE, "rdma client is down");
    }

    if (externalData.Size() > RDMA_MAX_EXTERNAL_DATA_SIZE) {
        return MakeError(E_ARGUMENT, "external data is too large");
    }

    try {
        auto endpoint = std::make_shared<TClientEndpoint>(
            Verbs,
            ConnectionPoller->GetEventChannel(),
            ConnectionPoller->CreateConnection(Config->IpTypeOfService),
            std::move(host),
            port,
            std::move(externalData),
            Config,
            Counters,
            Log,
            std::move(handler));

        ConnectionPoller->Attach(endpoint.get());
        PickPoller().Acquire(endpoint);
        BeginResolveAddress(endpoint.get());

        return IClientEndpointPtr(std::move(endpoint));

    } catch (const TServiceError& e) {
        return MakeError(E_RDMA_UNAVAILABLE, "unable to start rdma endpoint");
    }
}

TFuture<IClientEndpointPtr> TClient::StartEndpoint(
    TString host,
    ui32 port,
    TBuffer externalData) noexcept
{
    auto unavailable = [&](TString message) {
        return MakeErrorFuture<IClientEndpointPtr>(
            std::make_exception_ptr(TServiceError(
                MakeError(E_RDMA_UNAVAILABLE, std::move(message)))));
    };

    if (ConnectionPoller == nullptr) {
        return unavailable("rdma client is down");
    }

    if (externalData.Size() > RDMA_MAX_EXTERNAL_DATA_SIZE) {
        return MakeErrorFuture<IClientEndpointPtr>(
            std::make_exception_ptr(TServiceError(
                MakeError(E_ARGUMENT, "external data is too large"))));
    }

    try {
        auto endpoint = std::make_shared<TClientEndpoint>(
            Verbs,
            ConnectionPoller->GetEventChannel(),
            ConnectionPoller->CreateConnection(Config->IpTypeOfService),
            std::move(host),
            port,
            std::move(externalData),
            Config,
            Counters,
            Log,
            nullptr);   // this path reports through the future instead

        endpoint->StartResult = NewPromise<IClientEndpointPtr>();

        auto future = endpoint->StartResult.GetFuture();
        ConnectionPoller->Attach(endpoint.get());
        PickPoller().Acquire(endpoint);
        BeginResolveAddress(endpoint.get());
        return future;

    } catch (const TServiceError& e) {
        return unavailable("unable to start rdma endpoint");
    }
}

////////////////////////////////////////////////////////////////////////////////

// implements IConnectionEventHandler
void TClient::HandleConnectionEvent(NVerbs::TConnectionEventPtr event) noexcept
{
    TClientEndpoint* endpoint = TClientEndpoint::FromEvent(event.get());

    RDMA_INFO(endpoint->Log, NVerbs::GetEventName(event->event) << " received");

    switch (event->event) {
        case RDMA_CM_EVENT_CONNECT_REQUEST:
            // not relevant for the client
            break;

        case RDMA_CM_EVENT_MULTICAST_JOIN:
        case RDMA_CM_EVENT_MULTICAST_ERROR:
            // multicast is not used
            break;

        case RDMA_CM_EVENT_TIMEWAIT_EXIT:
            // QPs is not re-used
            break;

        case RDMA_CM_EVENT_CONNECT_RESPONSE:
            // generated only if rdma_id doesn't have associated QP
            break;

        case RDMA_CM_EVENT_ADDR_RESOLVED:
            BeginResolveRoute(endpoint);
            break;

        case RDMA_CM_EVENT_ROUTE_RESOLVED:
            BeginConnect(endpoint);
            break;

        case RDMA_CM_EVENT_ESTABLISHED:
            HandleConnected(endpoint, std::move(event));
            break;

        case RDMA_CM_EVENT_REJECTED:
            HandleRejected(endpoint, std::move(event));
            break;

        case RDMA_CM_EVENT_ADDR_ERROR:
        case RDMA_CM_EVENT_ROUTE_ERROR:
        case RDMA_CM_EVENT_CONNECT_ERROR:
        case RDMA_CM_EVENT_UNREACHABLE:
        case RDMA_CM_EVENT_DISCONNECTED:
            HandleDisconnected(endpoint);
            break;

        case RDMA_CM_EVENT_DEVICE_REMOVAL:
        case RDMA_CM_EVENT_ADDR_CHANGE:
            // TODO
            break;
    }
}

void TClient::ReleaseResources(TClientEndpoint* endpoint) noexcept
{
    switch (endpoint->State) {
        // reconnect timer hit before disconnect event, reschedule
        case EEndpointState::Connected:
            endpoint->Reconnect.Schedule();
            return;

        // wait for completion poller to flush WRs
        case EEndpointState::Disconnecting:
            endpoint->Reconnect.Schedule();
            return;

        // QP hasn't been created yet
        case EEndpointState::ResolvingAddress:
        case EEndpointState::ResolvingRoute:
            break;

        // only Connected endpoints would be detached during flush
        case EEndpointState::Connecting:
            endpoint->Poller->Detach(endpoint);
            endpoint->DestroyQP();
            break;

        // endpoint has been detached by the poller
        case EEndpointState::Disconnected:
            endpoint->DestroyQP();
            break;
    }

    RDMA_INFO(endpoint->Log, "release resources");
    ConnectionPoller->Detach(endpoint);
    endpoint->Connection.reset();
    endpoint->EventChannel.reset();
    endpoint->StopResult.SetValue();
    endpoint->Poller->Release(endpoint);
}

// implements IConnectionEventHandler
void TClient::Reconnect(TClientEndpoint* endpoint) noexcept
{
    if (endpoint->ShouldStop()) {
        ReleaseResources(endpoint);
        return;
    }

    if (endpoint->Reconnect.Hanging()) {
        // if this is our first connection, fail over to IC
        if (endpoint->StartResult.Initialized()) {
            RDMA_ERROR(endpoint->Log, "connection timeout");

            auto startResult = std::move(endpoint->StartResult);
            startResult.SetException(std::make_exception_ptr(TServiceError(
                MakeError(E_RDMA_UNAVAILABLE, "connection timeout"))));

            ReleaseResources(endpoint);
            return;
        }
        // otherwise keep trying

        if (endpoint->EndpointHandler) {
            endpoint->EndpointHandler->HandleUnavailable();
        }
    }

    RDMA_DEBUG(
        endpoint->Log,
        "reconnect timer hit in " << endpoint->State << " state");

    switch (endpoint->State) {
        // wait for completion poller to flush WRs
        case EEndpointState::Disconnecting:
            endpoint->Reconnect.Schedule();
            return;

        // didn't even start to connect, try again with a new cm_id: a query on
        // the old cm_id may still run and send a late event in a wrong state
        case EEndpointState::ResolvingAddress:
            endpoint->ChangeState(
                EEndpointState::ResolvingAddress,
                EEndpointState::Disconnected);
            endpoint->SetConnection(
                ConnectionPoller->CreateConnection(Config->IpTypeOfService));
            break;

        case EEndpointState::ResolvingRoute:
            endpoint->ChangeState(
                EEndpointState::ResolvingRoute,
                EEndpointState::Disconnected);
            endpoint->SetConnection(
                ConnectionPoller->CreateConnection(Config->IpTypeOfService));
            break;

        // create new connection and try again
        case EEndpointState::Connecting:
            endpoint->Poller->Detach(endpoint);
            endpoint->ChangeState(
                EEndpointState::Connecting,
                EEndpointState::Disconnected);
            // fallthrough

        case EEndpointState::Disconnected:
            endpoint->DestroyQP();
            endpoint->SetConnection(
                ConnectionPoller->CreateConnection(Config->IpTypeOfService));
            break;

        // reconnect timer hit at the same time connection was established
        case EEndpointState::Connected:
            return;
    }

    RDMA_WARN(endpoint->Log, "reconnect");
    BeginResolveAddress(endpoint);
}

// implements IConnectionEventHandler
void TClient::Disconnect(TClientEndpoint* endpoint) noexcept
{
    endpoint->ClearDisconnectEvent();

    if (!endpoint->CheckState(EEndpointState::Connected)) {
        return;
    }

    RDMA_INFO(endpoint->Log, "disconnect from " << endpoint->Host);

    endpoint->ChangeState(
        EEndpointState::Connected,
        EEndpointState::Disconnecting);

    endpoint->FlushQueues();
    endpoint->Reconnect.Schedule();

    if (endpoint->WaitMode == EWaitMode::Poll) {
        endpoint->AbortRequestsEvent.Set();
    }

    if (endpoint->EndpointHandler) {
        endpoint->EndpointHandler->HandleDisconnected();
    }
}

void TClient::BeginResolveAddress(TClientEndpoint* endpoint) noexcept
{
    try {
        rdma_addrinfo hints = {
            .ai_port_space = RDMA_PS_TCP,
        };
        NAddr::IRemoteAddrRef src;

        // find the first non local address of the specified interface
        for (auto& interface: NAddr::GetNetworkInterfaces()) {
            if (interface.Name == Config->SourceInterface &&
                GetScopeId(interface.Address->Addr()) == 0)
            {
                src = interface.Address;

                RDMA_INFO(endpoint->Log, "bind to " << interface.Name
                    << " address " << NAddr::PrintHost(*src));

                // it's a TOpaqueAddr, so it's safe to cast the const away
                hints.ai_src_addr = const_cast<sockaddr*>(src->Addr());
                hints.ai_src_len = src->Len();
                break;
            }
        }

        endpoint->ChangeState(
            EEndpointState::Disconnected,
            EEndpointState::ResolvingAddress);

        auto addrinfo = Verbs->GetAddressInfo(
            endpoint->Host, endpoint->Port, &hints);

        RDMA_DEBUG(endpoint->Log, "resolve address");

        Verbs->ResolveAddress(endpoint->Connection.get(), addrinfo->ai_src_addr,
            addrinfo->ai_dst_addr, Config->ResolveTimeout);

    } catch (const TServiceError& e) {
        RDMA_ERROR(endpoint->Log, e.what());
        Counters->Error();
        endpoint->Disconnect();
    }
}

void TClient::BeginResolveRoute(TClientEndpoint* endpoint) noexcept
{
    RDMA_DEBUG(endpoint->Log, "resolve route");

    endpoint->ChangeState(
        EEndpointState::ResolvingAddress,
        EEndpointState::ResolvingRoute);

    try {
        Verbs->ResolveRoute(endpoint->Connection.get(), Config->ResolveTimeout);

    } catch (const TServiceError& e) {
        RDMA_ERROR(endpoint->Log, e.what());
        Counters->Error();
        endpoint->Disconnect();
    }
}

void TClient::BeginConnect(TClientEndpoint* endpoint) noexcept
{
    Y_ABORT_UNLESS(endpoint);

    try {
        RDMA_INFO(endpoint->Log, "connect to " << endpoint->Host);

        endpoint->ChangeState(
            EEndpointState::ResolvingRoute,
            EEndpointState::Connecting);

        endpoint->CreateQP();
        if (Config->QpTimeout > 0) {
            Verbs->SetAckTimeout(
                endpoint->Connection.get(),
                Config->QpTimeout);
        }
        endpoint->Poller->Attach(endpoint);
        endpoint->Reconnect.Schedule(MIN_CONNECT_TIMEOUT);

        TConnectMessage message = {
            .SendQueueSize = SafeCast<ui16>(endpoint->Config.SendQueueSize),
            .RecvQueueSize = SafeCast<ui16>(endpoint->Config.RecvQueueSize),
            .MaxBufferSize = SafeCast<ui32>(endpoint->Config.MaxBufferSize),
            .MaxEagerRequestBytes = endpoint->Config.MaxEagerRequestBytes,
        };
        InitMessageHeader(&message);

        char privateData[RDMA_MAX_CONNECT_PRIVATE_SIZE];
        memcpy(privateData, &message, sizeof(message));

        TOptionWriter options(
            privateData + sizeof(message),
            sizeof(privateData) - sizeof(message));
        if (endpoint->ExternalData) {
            options.WriteData(
                RDMA_CONNECT_OPTION_EXTERNAL_DATA,
                TStringBuf(
                    endpoint->ExternalData.Data(),
                    endpoint->ExternalData.Size()));
        }
        if (endpoint->Config.MaxEagerResponseBytes) {
            options.WriteValue<ui32>(
                RDMA_CONNECT_OPTION_EAGER_RESPONSE_BYTES,
                endpoint->Config.MaxEagerResponseBytes);
        }

        rdma_conn_param param = {
            .private_data = privateData,
            .private_data_len =
                SafeCast<ui8>(sizeof(message) + options.Size()),
            .responder_resources = RDMA_MAX_RESP_RES,
            .initiator_depth = RDMA_MAX_INIT_DEPTH,
            .flow_control = 1,
            .retry_count = Config->QpRetryCount,
            .rnr_retry_count = Config->QpRnrRetryCount,
        };

        Verbs->Connect(endpoint->Connection.get(), &param);

    } catch (const TServiceError& e) {
        RDMA_ERROR(endpoint->Log, e.what());
        Counters->Error();
        endpoint->Disconnect();
    }
}

void TClient::HandleConnected(
    TClientEndpoint* endpoint,
    NVerbs::TConnectionEventPtr event) noexcept
{
    const rdma_conn_param* param = &event->param.conn;

    RDMA_DEBUG(endpoint->Log, "validate accept message");

    if (param->private_data == nullptr ||
        param->private_data_len < sizeof(TAcceptMessage) ||
        !IsValidMessageHeader(param->private_data))
    {
        RDMA_ERROR(endpoint->Log, "unable to parse accept message");
        endpoint->Disconnect();
        return;
    }

    const auto* acceptMsg =
        static_cast<const TAcceptMessage*>(param->private_data);

    ui32 eagerResponseBytes = 0;

    TOptionReader options(
        acceptMsg + 1,
        param->private_data_len - sizeof(TAcceptMessage));
    if (!options.ReadValue(
            RDMA_CONNECT_OPTION_EAGER_RESPONSE_BYTES,
            &eagerResponseBytes))
    {
        RDMA_ERROR(
            endpoint->Log,
            "unable to parse options of the accept message");
        endpoint->Disconnect();
        return;
    }

    endpoint->NegotiatedEagerRequestBytes = Min(
        acceptMsg->MaxEagerRequestBytes,
        endpoint->Config.MaxEagerRequestBytes);
    endpoint->NegotiatedEagerResponseBytes =
        Min(eagerResponseBytes, endpoint->Config.MaxEagerResponseBytes);

    try {
        endpoint->AttachEagerRecvBuffers();
    } catch (const TServiceError& e) {
        RDMA_ERROR(endpoint->Log, e.what());
        Counters->Error();
        endpoint->Disconnect();
        return;
    }

    endpoint->ChangeState(
        EEndpointState::Connecting,
        EEndpointState::Connected);

    endpoint->Reconnect.Cancel();
    try {
        endpoint->SetupQP();
    } catch (const TServiceError& e) {
        RDMA_ERROR(endpoint->Log, e.what());
        Counters->Error();
        endpoint->Disconnect();
        return;
    }
    endpoint->StartReceive();

    RDMA_INFO(
        endpoint->Log,
        "connected (eager "
            << endpoint->NegotiatedEagerRequestBytes << "B, eager response "
            << endpoint->NegotiatedEagerResponseBytes << "B, max inline data "
            << endpoint->MaxInlineData << "B, sq/rq "
            << endpoint->Config.SendQueueSize << "/"
            << endpoint->Config.RecvQueueSize << ", max buffer "
            << endpoint->Config.MaxBufferSize << "B)");

    if (endpoint->StartResult.Initialized()) {
        auto startResult = std::move(endpoint->StartResult);
        startResult.SetValue(endpoint->shared_from_this());
    }

    if (endpoint->EndpointHandler) {
        endpoint->EndpointHandler->HandleConnected();
    }
}

void TClient::HandleRejected(
    TClientEndpoint* endpoint,
    NVerbs::TConnectionEventPtr event) noexcept
{
    const rdma_conn_param* param = &event->param.conn;

    RDMA_DEBUG(endpoint->Log, "validate reject message");

    if (param->private_data == nullptr ||
        param->private_data_len < sizeof(TRejectMessage) ||
        !IsValidMessageHeader(param->private_data))
    {
        RDMA_ERROR(endpoint->Log, "unable to parse reject message");
        endpoint->Disconnect();
        return;
    }

    const auto* msg = static_cast<const TRejectMessage*>(param->private_data);
    if (msg->Status == RDMA_PROTO_CONFIG_MISMATCH) {
        bool changed = false;
        if (endpoint->Config.SendQueueSize > msg->RecvQueueSize) {
            endpoint->Config.SendQueueSize =
                std::max(1, msg->RecvQueueSize / 2);
            changed = true;

            RDMA_WARN(
                endpoint->Log,
                "set SendQueueSize=" << endpoint->Config.SendQueueSize
                                     << " supported by " << endpoint->Host);
        }
        if (msg->SendQueueSize > endpoint->Config.RecvQueueSize) {
            endpoint->Config.RecvQueueSize = std::min<ui32>(
                std::numeric_limits<ui16>::max(),
                msg->SendQueueSize * 2);
            changed = true;

            RDMA_WARN(
                endpoint->Log,
                "set RecvQueueSize=" << endpoint->Config.RecvQueueSize
                                     << " supported by " << endpoint->Host);
        }
        if (endpoint->Config.MaxBufferSize > msg->MaxBufferSize) {
            endpoint->Config.MaxBufferSize = msg->MaxBufferSize;
            changed = true;

            RDMA_WARN(
                endpoint->Log,
                "set MaxBufferSize=" << endpoint->Config.MaxBufferSize
                                     << " supported by " << endpoint->Host);
        }

        if (changed) {
            endpoint->TryForceReconnect();
            return;
        }
    }

    endpoint->Disconnect();
}

void TClient::HandleDisconnected(TClientEndpoint* endpoint) noexcept
{
    // we can't reset config right away, because we need to know queue size to
    // clean up flushed WRs
    endpoint->ResetConfig = true;
    endpoint->Disconnect();
}

TCompletionPoller& TClient::PickPoller() noexcept
{
    size_t index = RandomNumber(CompletionPollers.size());
    return *CompletionPollers[index];
}

void TClient::DumpHtml(IOutputStream& out) const
{
    HTML(out) {
        TAG(TH4) { out << "Config"; }
        Config->DumpHtml(out);

        TAG(TH4) { out << "Counters"; }
        TABLE_CLASS("table table-bordered") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "QueuedRequests"; }
                    TABLEH() { out << "ActiveRequests"; }
                    TABLEH() { out << "AbortedRequests"; }
                    TABLEH() { out << "CompletedRequests"; }
                    TABLEH() { out << "ActiveSend"; }
                    TABLEH() { out << "ActiveRecv"; }
                    TABLEH() { out << "Errors"; }
                }
                TABLER() {
                    TABLED() { out << Counters->QueuedRequests->Val(); }
                    TABLED() { out << Counters->ActiveRequests->Val(); }
                    TABLED() { out << Counters->AbortedRequests->Val(); }
                    TABLED() { out << Counters->CompletedRequests->Val(); }
                    TABLED() { out << Counters->ActiveSend->Val(); }
                    TABLED() { out << Counters->ActiveRecv->Val(); }
                    TABLED() { out << Counters->Errors->Val(); }
                }
            }
        }

        TAG(TH4) { out << "Endpoints"; }
        TABLE_SORTABLE_CLASS("table table-bordered") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Poller"; }
                    TABLEH() { out << "Id"; }
                    TABLEH() { out << "Host"; }
                    TABLEH() { out << "Port"; }
                    TABLEH() { out << "Magic"; }
                }
            }

            for (size_t i = 0; i < CompletionPollers.size(); ++i) {
                auto& poller = CompletionPollers[i];
                auto endpoints = poller->GetEndpoints();

                for (auto& ep: *endpoints) {
                    TABLER() {
                        TABLED() { out << i; }
                        TABLED() { out << ep->Id; }
                        TABLED() { out << ep->Host; }
                        TABLED() { out << ep->Port; }
                        TABLED()
                        {
                            Printf(
                                out,
                                "%08X:%08X:%d",
                                ep->SendMagic,
                                ep->RecvMagic,
                                ep->Generation);
                        }
                    }
                }
            }
        }
    }
}

bool TClient::IsAlignedDataEnabled() const
{
    return Config->AlignedDataEnabled;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

inline IOutputStream& operator<<(IOutputStream& out, TSendWr* send)
{
    out << "SEND " << TWorkRequestId(send->wr.wr_id);
    if (auto msg = send->Message()) {
        if (IsValidMessageHeader(msg)) {
            out << " [request=" << msg->ReqId << "]";
        }
    }
    return out;
}

inline IOutputStream& operator<<(IOutputStream& out, TRecvWr* recv)
{
    out << "RECV " << TWorkRequestId(recv->wr.wr_id);
    if (auto msg = recv->Message()) {
        if (IsValidMessageHeader(msg)) {
            out << " [request=" << msg->ReqId << "]";
        }
    }
    return out;
}

////////////////////////////////////////////////////////////////////////////////

IClientPtr CreateClient(
    NVerbs::IVerbsPtr verbs,
    TObservabilityProvider observabilityProvider,
    TClientConfigPtr config)
{
    return std::make_shared<TClient>(
        std::move(verbs),
        std::move(observabilityProvider),
        std::move(config));
}

}   // namespace NCloud::NStorage::NRdma
