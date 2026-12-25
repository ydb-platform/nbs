#include "volume_client_actor.h"

#include "service_actor.h"
#include "service_events_private.h"

#include <cloud/blockstore/libs/endpoints/endpoint_events.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/model/log_title.h>
#include <cloud/blockstore/libs/storage/service/service_events_private.h>

#include <cloud/storage/core/libs/common/sglist.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>

#include <contrib/ydb/core/tablet/tablet_pipe_client_cache.h>
#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NKikimr;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

// The converters copy exactly as many bytes as the request covers and the
// partitions index the buffers by block, so the buffers must match the request
// precisely. A closed SgList is not checked here: such a request fails later
// with E_REJECTED.
template <typename TRecord>
bool HasValidBufferSize(const TRecord& record)
{
    auto guard = record.Sglist.Acquire();
    if (!guard) {
        return true;
    }

    return SgListGetSize(guard.Get()) ==
           CalculateBytesCount(record, record.GetBlockSize());
}

// Partitions index a local SgList by block, so a read can skip the converter
// only if its buffers form exactly one entry per block. Larger buffers are
// split into a new list which refers to the same memory. Returns false if a
// block is split between buffers; such a request goes through the converter,
// which copies the data. Expects buffers of a valid size.
bool NormalizeReadBuffers(NProto::TReadBlocksLocalRequest& record)
{
    const ui32 blockSize = record.GetBlockSize();

    auto guard = record.Sglist.Acquire();
    if (!guard) {
        return false;
    }

    // The common case: nothing to split and nothing to allocate.
    const auto& sglist = guard.Get();
    if (AllOf(sglist, [=](const auto& b) { return b.Size() == blockSize; })) {
        return true;
    }

    auto normalized = SgListNormalize(sglist, blockSize);
    if (HasError(normalized)) {
        return false;
    }

    // The guard is shared with the caller, only this copy of the list changes.
    record.Sglist.SetSgList(normalized.ExtractResult());
    return true;
}

////////////////////////////////////////////////////////////////////////////////

NTabletPipe::TClientConfig CreateTabletPipeClientConfig(
    const TStorageConfig& config)
{
    NTabletPipe::TClientConfig clientConfig;
    clientConfig.RetryPolicy = {
        .RetryLimitCount = config.GetPipeClientRetryCount(),
        .MinRetryTime = config.GetPipeClientMinRetryTime(),
        .MaxRetryTime = config.GetPipeClientMaxRetryTime()
    };
    return clientConfig;
}

class TVolumeClientActor final
    : public TActor<TVolumeClientActor>
{
    struct TActiveRequest
    {
        IEventHandlePtr Request;
        TCallContextPtr CallContext;
        ui64 SendTime;

        TActiveRequest(
                IEventHandlePtr request,
                TCallContextPtr callContext,
                ui64 sendTime)
            : Request(std::move(request))
            , CallContext(std::move(callContext))
            , SendTime(sendTime)
        {}
    };

    using TActiveRequestMap = THashMap<ui64, TActiveRequest>;

private:
    ITraceSerializerPtr TraceSerializer;
    NServer::IEndpointEventHandlerPtr EndpointEventHandler;
    const TActorId SessionActorId;
    const TString DiskId;
    const ui64 TabletId;
    const NTabletPipe::TClientConfig ClientConfig;

    TLogTitle LogTitle;

    ui32 Generation = 0;
    ui64 RequestId = 0;

    TActiveRequestMap ActiveRequests;

    // ActiveRequests contains only requests of the current pipe: they are
    // cancelled on every reset, so HandleResponse can rely on PipeIsLocal.
    TActorId PipeClient;
    bool PipeIsLocal = false;

public:
    TVolumeClientActor(
        TStorageConfigPtr config,
        ITraceSerializerPtr traceSerializer,
        NServer::IEndpointEventHandlerPtr endpointEventHandler,
        const TActorId& sessionActorId,
        TString sessionId,
        TString clientId,
        bool temporaryServer,
        TString diskId,
        ui64 tabletId);

private:
    void OnConnectionError(
        const TActorContext& ctx,
        const NProto::TError& error);

    void CancelActiveRequests();

private:
    STFUNC(StateWork);

    void HandleConnect(
        TEvTabletPipe::TEvClientConnected::TPtr& ev,
        const TActorContext& ctx);

    void HandleDisconnect(
        TEvTabletPipe::TEvClientDestroyed::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void HandleResetPipeClient(
        TEvServicePrivate::TEvResetPipeClient::TPtr& ev,
        const TActorContext& ctx);

    template <typename TMethod>
    void HandleRequest(
        const TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev);

    template <typename TMethod>
    void HandleResponse(
        const TActorContext& ctx,
        const typename TMethod::TResponse::TPtr& ev);

    bool HandleRequests(STFUNC_SIG);
    bool LogLateMessage(ui32 evType, const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TVolumeClientActor::TVolumeClientActor(
    TStorageConfigPtr config,
    ITraceSerializerPtr traceSerializer,
    NServer::IEndpointEventHandlerPtr endpointEventHandler,
    const TActorId& sessionActorId,
    TString sessionId,
    TString clientId,
    bool temporaryServer,
    TString diskId,
    ui64 tabletId)
    : TActor(&TThis::StateWork)
    , TraceSerializer(std::move(traceSerializer))
    , EndpointEventHandler(std::move(endpointEventHandler))
    , SessionActorId(sessionActorId)
    , DiskId(std::move(diskId))
    , TabletId(tabletId)
    , ClientConfig(CreateTabletPipeClientConfig(*config))
    , LogTitle(
          GetCycleCount(),
          TLogTitle::TClient{
              .TabletId = TabletId,
              .SessionId = std::move(sessionId),
              .ClientId = std::move(clientId),
              .DiskId = DiskId,
              .TemporaryServer = temporaryServer})
{}

void TVolumeClientActor::OnConnectionError(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    LOG_WARN(
        ctx,
        TBlockStoreComponents::SERVICE,
        "%s Connection to volume failed at %s: %s",
        LogTitle.GetWithTime().c_str(),
        ToString(ctx.Now()).c_str(),
        FormatError(error).c_str());

    CancelActiveRequests();

    auto msg = std::make_unique<TEvServicePrivate::TEvVolumePipeReset>(GetCycleCount());
    NCloud::Send(ctx, SessionActorId, std::move(msg));
}

void TVolumeClientActor::CancelActiveRequests()
{
    for (auto it = ActiveRequests.begin(); it != ActiveRequests.end(); ) {
        TAutoPtr<IEventHandle> handle(it->second.Request.release());
        Receive(handle);
        ActiveRequests.erase(it++);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TVolumeClientActor::HandleConnect(
    TEvTabletPipe::TEvClientConnected::TPtr& ev,
    const TActorContext& ctx)
{
    if (!PipeClient) {
        return;
    }

    const auto* msg = ev->Get();

    if (msg->TabletId != TabletId || ev->Sender != PipeClient) {
        return;
    }

    if (msg->Status != NKikimrProto::OK) {
        auto error = MakeKikimrError(msg->Status, "Could not connect");
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::SERVICE,
            "%s Cannot connect to tablet: %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(error).c_str());
        PipeClient = {};
        PipeIsLocal = false;

        CancelActiveRequests();
        return;
    }

    PipeIsLocal = msg->ServerId.NodeId() == SelfId().NodeId();

    LOG_INFO(
        ctx,
        TBlockStoreComponents::SERVICE,
        "%s Connection to tablet has been established",
        LogTitle.GetWithTime().c_str());
    EndpointEventHandler->SwitchEndpointIfNeeded(DiskId, "volume connected");
}

void TVolumeClientActor::HandleDisconnect(
    TEvTabletPipe::TEvClientDestroyed::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    if (ev->Sender == PipeClient) {
        PipeClient = {};
        PipeIsLocal = false;

        auto error = MakeError(E_REJECTED, "Connection broken");
        OnConnectionError(ctx, error);
    }
}

void TVolumeClientActor::HandleResetPipeClient(
    TEvServicePrivate::TEvResetPipeClient::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    LOG_INFO(
        ctx,
        TBlockStoreComponents::SERVICE,
        "%s Got request to close pipe for tablet",
        LogTitle.GetWithTime().c_str());

    auto msg = std::make_unique<TEvServicePrivate::TEvVolumePipeReset>(GetCycleCount());
    NCloud::Send(ctx, SessionActorId, std::move(msg));

    CancelActiveRequests();
    NTabletPipe::CloseClient(ctx, PipeClient);
    PipeClient = {};
    PipeIsLocal = false;
}

template <typename TMethod>
void TVolumeClientActor::HandleRequest(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    // ActiveRequests contains IEventHandles without embedded messages,
    // only information about event type and sender. When we detect failure
    // in the pipe, we re-send all IEventHandle's from ActiveRequests
    // to ourself, enabling standard path for message processing.
    // So we need to handle the cases when message is re-sent or just came from
    // outside. We have to to check if message buffer is present
    // otherwise it is safe to use Get() to retrieve actual message.
    if (!ev->HasBuffer() && !ev->HasEvent()) {
        auto response = std::make_unique<typename TMethod::TResponse>(
            MakeTabletIsDeadError(E_REJECTED, __LOCATION__));

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if constexpr (IsLocalMethod<TMethod>) {
        auto& record = ev->Get()->Record;

        if (!HasValidBufferSize(record)) {
            auto response = std::make_unique<typename TMethod::TResponse>(
                MakeError(
                    E_ARGUMENT,
                    "Buffer size does not match the request size"));
            NCloud::Reply(ctx, *ev, std::move(response));
            return;
        }

        // Only reads go through a local pipe as is. The partition may still
        // use the buffers of a write after a pipe reset has completed the
        // request for the caller, so a write is always copied. A connecting
        // pipe can still resolve to a different node and is treated as remote.
        bool sendLocal = false;
        if constexpr (IsReadMethod<TMethod>) {
            sendLocal = PipeIsLocal && NormalizeReadBuffers(record);
        }

        if (!sendLocal) {
            // The converter sends an ordinary request back to this actor and
            // completes the local one when it gets the response.
            const ui64 blockSize = record.GetBlockSize();
            if constexpr (IsReadMethod<TMethod>) {
                NCloud::Register(
                    ctx,
                    CreateReadBlocksRemoteActor(ev, blockSize, SelfId()));
            } else {
                NCloud::Register(
                    ctx,
                    CreateWriteBlocksRemoteActor(ev, blockSize, SelfId()));
            }
            return;
        }
    }

    if (!PipeClient) {
        LOG_INFO(
            ctx,
            TBlockStoreComponents::SERVICE,
            "%s Creating pipe from volume client",
            LogTitle.GetWithTime().c_str());

        PipeClient = ctx.Register(CreateClient(SelfId(), TabletId, ClientConfig));
        ++Generation;
        LogTitle.SetGeneration(Generation);
    }

    LOG_TRACE(
        ctx,
        TBlockStoreComponents::SERVICE,
        "%s Forward request to volume (remote: %s)",
        LogTitle.GetWithTime().c_str(),
        ToString(PipeClient).c_str());

    ui64 requestId = ++RequestId;

    auto* msg = ev->Get();
    SetRequestGeneration(Generation, *msg);

    // so far we don't support client requests with more than 1 call context
    // except for the batched requests in partition. However in future we may
    // have batching for client requests.
    // A local pipe passes the event with its call context as is, so there is
    // nothing to serialize.
    if (!PipeIsLocal) {
        TraceSerializer->BuildTraceRequest(
            *msg->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
            msg->CallContext->LWOrbit);
    }

    auto event = std::make_unique<IEventHandle>(
        ev->Recipient,
        SelfId(),
        ev->ReleaseBase().Release(),
        0,          // flags
        requestId  // cookie
    );

    ActiveRequests.emplace(
        requestId,
        TActiveRequest(
            IEventHandlePtr(ev.Release()),
            msg->CallContext,
            GetCycleCount()));

    LWTRACK(
        RequestSentPipe,
        msg->CallContext->LWOrbit,
        TMethod::Name,
        msg->CallContext->RequestId);

    NCloud::PipeSend(ctx, PipeClient, std::move(event));
}

template <typename TMethod>
void TVolumeClientActor::HandleResponse(
    const TActorContext& ctx,
    const typename TMethod::TResponse::TPtr& ev)
{
    auto it = ActiveRequests.find(ev->Cookie);
    if (it == ActiveRequests.end()) {
        // ActiveRequests are cleared upon connection reset
        LogLateMessage(ev->GetTypeRewrite(), ctx);
        return;
    }

    auto* msg = ev->Get();
    const bool invalidSession =
        msg->GetError().GetCode() == E_BS_INVALID_SESSION;

    auto& request = it->second;

    // A local pipe shares the call context with the volume, even for requests
    // sent while the pipe was connecting. Only a remote hop has trace info and
    // delays to import.
    if (msg->Record.GetHeaders().HasTrace()) {
        if (!PipeIsLocal && request.CallContext->LWOrbit.HasShuttles()) {
            TraceSerializer->HandleTraceInfo(
                msg->Record.GetHeaders().GetTrace(),
                request.CallContext->LWOrbit,
                request.SendTime,
                GetCycleCount());
        }
        msg->Record.MutableHeaders()->ClearTrace();
    }

    if constexpr (RequiresThrottling<TMethod>) {
        NProto::TThrottlerInfo& throttler =
            *msg->Record.MutableHeaders()->MutableThrottler();
        if (!PipeIsLocal) {
            request.CallContext->AddTime(
                EProcessingStage::Postponed,
                TDuration::MicroSeconds(throttler.GetDelay()));
            request.CallContext->AddTime(
                EProcessingStage::Shaping,
                TDuration::MicroSeconds(throttler.GetShapingDelay()));
        }
        request.CallContext->SetPossiblePostponeDuration(TDuration::Zero());
        throttler.SetDelay(0);
        throttler.SetShapingDelay(0);
    }

    LWTRACK(
        ResponseReceivedPipe,
        request.CallContext->LWOrbit,
        TMethod::Name,
        request.CallContext->RequestId);

    // forward response to the caller
    std::unique_ptr<NActors::IEventHandle> event;
    if (ev->HasEvent()) {
        event = std::make_unique<IEventHandle>(
            request.Request->Sender,
            ev->Sender,
            ev->ReleaseBase().Release(),
            ev->Flags,
            request.Request->Cookie);
    } else {
        event = std::make_unique<IEventHandle>(
            ev->Type,
            ev->Flags,
            request.Request->Sender,
            ev->Sender,
            ev->ReleaseChainBuffer(),
            request.Request->Cookie);
    }

    ActiveRequests.erase(it);

    if (invalidSession) {
        // The tablet no longer recognizes this pipe. Notify the volume
        // session before returning the error to the client and create a fresh
        // tablet pipe; otherwise the remount may be answered from stale
        // service state with S_ALREADY and never execute AddClient.
        auto reset =
            std::make_unique<TEvServicePrivate::TEvVolumePipeReset>(
                GetCycleCount());
        NCloud::Send(ctx, SessionActorId, std::move(reset));

        CancelActiveRequests();
        NTabletPipe::CloseClient(ctx, PipeClient);
        PipeClient = {};
        PipeIsLocal = false;
    }

    ctx.Send(event.release());
}

void TVolumeClientActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    CancelActiveRequests();
    NTabletPipe::CloseClient(ctx, PipeClient);
    Die(ctx);
}

bool TVolumeClientActor::HandleRequests(STFUNC_SIG)
{
    auto ctx(ActorContext());
#define BLOCKSTORE_HANDLE_METHOD(name, ns)                                     \
    case ns::TEv##name##Request::EventType: {                                  \
        auto* x = reinterpret_cast<ns::TEv##name##Request::TPtr*>(&ev);        \
        HandleRequest<ns::T##name##Method>(ctx, *x);                           \
        break;                                                                 \
    }                                                                          \
    case ns::TEv##name##Response::EventType: {                                 \
        auto* x = reinterpret_cast<ns::TEv##name##Response::TPtr*>(&ev);       \
        HandleResponse<ns::T##name##Method>(ctx, *x);                          \
        break;                                                                 \
    }                                                                          \
// BLOCKSTORE_HANDLE_METHOD

    switch (ev->GetTypeRewrite()) {
        BLOCKSTORE_VOLUME_REQUESTS(BLOCKSTORE_HANDLE_METHOD, TEvVolume)
        BLOCKSTORE_VOLUME_REQUESTS_FWD_SERVICE(BLOCKSTORE_HANDLE_METHOD, TEvService)

        default:
            return false;
    }

    return true;

#undef BLOCKSTORE_HANDLE_METHOD
}

bool TVolumeClientActor::LogLateMessage(ui32 evType, const TActorContext& ctx)
{
#define BLOCKSTORE_LOG_MESSAGE(name, ns)                                       \
    case ns::TEv##name##Request::EventType: {                                  \
        LOG_ERROR(ctx, TBlockStoreComponents::SERVICE,                         \
            "%s Late request : (0x%08X) %s request",                           \
            LogTitle.GetWithTime().c_str(),                                    \
            evType,                                                            \
            #name);                                                            \
        break;                                                                 \
    }                                                                          \
    case ns::TEv##name##Response::EventType: {                                 \
        LOG_DEBUG(ctx, TBlockStoreComponents::SERVICE,                         \
            "%s Late response : (0x%08X) %s response",                         \
            LogTitle.GetWithTime().c_str(),                                    \
            evType,                                                            \
            #name);                                                            \
        break;                                                                 \
    }                                                                          \
// BLOCKSTORE_LOG_MESSAGE

    switch (evType) {
        BLOCKSTORE_VOLUME_REQUESTS(BLOCKSTORE_LOG_MESSAGE, TEvVolume)
        BLOCKSTORE_VOLUME_REQUESTS_FWD_SERVICE(BLOCKSTORE_LOG_MESSAGE, TEvService)

        default:
            return false;
    }

    return true;

#undef BLOCKSTORE_LOG_MESSAGE
}


STFUNC(TVolumeClientActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvTabletPipe::TEvClientConnected, HandleConnect);
        HFunc(TEvTabletPipe::TEvClientDestroyed, HandleDisconnect);
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvServicePrivate::TEvResetPipeClient, HandleResetPipeClient);

        default:
            if (!HandleRequests(ev)) {
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
            }
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IActorPtr CreateVolumeClient(
    TStorageConfigPtr config,
    ITraceSerializerPtr traceSerializer,
    NServer::IEndpointEventHandlerPtr endpointEventHandler,
    const TActorId& sessionActorId,
    TString sessionId,
    TString clientId,
    bool temporaryServer,
    TString diskId,
    ui64 tabletId)
{
    return std::make_unique<TVolumeClientActor>(
        std::move(config),
        std::move(traceSerializer),
        std::move(endpointEventHandler),
        sessionActorId,
        std::move(sessionId),
        std::move(clientId),
        temporaryServer,
        std::move(diskId),
        tabletId);
}

}   // namespace NCloud::NBlockStore::NStorage
