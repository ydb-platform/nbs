#include "volume_client_actor.h"

#include "service_actor.h"
#include "service_events_private.h"

#include <cloud/blockstore/libs/endpoints/endpoint_events.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/undelivered.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/model/log_title.h>

#include <cloud/storage/core/libs/common/sglist.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>

#include <contrib/ydb/core/tablet/tablet_pipe_client_cache.h>
#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>

#include <type_traits>
#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NKikimr;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

void TVolumePipeRequest::Send(
    const TActorContext& ctx,
    IEventBasePtr request) const
{
    // A converter may run after a reset. Keep the original pipe and
    // request ID so a late send cannot reach a new session.
    const auto undelivered = MakeUndeliveredHandlerServiceId();
    auto event = std::make_unique<IEventHandle>(
        PipeClient,
        VolumeClient,
        request.release(),
        IEventHandle::FlagForwardOnNondelivery,
        RequestId,
        &undelivered);
    NCloud::PipeSend(ctx, PipeClient, std::move(event));
}

namespace {

////////////////////////////////////////////////////////////////////////////////

ui64 GetLocalBlocksCount(const NProto::TReadBlocksLocalRequest& record)
{
    return record.GetBlocksCount();
}

ui64 GetLocalBlocksCount(const NProto::TWriteBlocksLocalRequest& record)
{
    return record.BlocksCount;
}

// The converters copy exactly BlocksCount blocks and the partitions index the
// buffers by block, so the buffers must cover the request precisely. A closed
// SgList is not checked here: such a request fails later with E_REJECTED.
template <typename TRecord>
bool HasValidBufferSize(const TRecord& record)
{
    auto guard = record.Sglist.Acquire();
    if (!guard) {
        return true;
    }

    return SgListGetSize(guard.Get()) ==
           GetLocalBlocksCount(record) * record.GetBlockSize();
}

// Partitions index a local SgList by block, so a read can skip the converter
// only if its buffers form exactly one entry per block. Splits larger buffers
// in place without copying. Returns false if the layout cannot be normalized;
// such a request still works through the converter, which copies the data.
bool NormalizeReadBuffers(NProto::TReadBlocksLocalRequest& record)
{
    const ui32 blockSize = record.GetBlockSize();
    const ui64 blocksCount = record.GetBlocksCount();

    auto guard = record.Sglist.Acquire();
    if (!guard || !blocksCount) {
        return false;
    }

    const auto& sglist = guard.Get();
    if (SgListGetSize(sglist) != blocksCount * blockSize) {
        return false;
    }

    // The common case: nothing to split and nothing to allocate.
    if (sglist.size() == blocksCount &&
        AllOf(sglist, [=](const auto& b) { return b.Size() == blockSize; }))
    {
        return true;
    }

    auto normalized = SgListNormalize(sglist, blockSize);
    if (HasError(normalized)) {
        return false;
    }

    auto blocks = normalized.ExtractResult();
    if (blocks.size() != blocksCount) {
        return false;
    }

    // The guard is shared with the caller, only this copy of the list changes.
    record.Sglist.SetSgList(std::move(blocks));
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
        TActorId Sender;
        ui64 Cookie;
        TCallContextPtr CallContext;
        ui64 SendTime;
        IEventBasePtr (*MakeCancellationResponse)();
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

    // ActiveRequests contains only requests for the current pipe. Cancel them
    // on every reset so HandleResponse can rely on Pipe.IsLocal.
    struct TPipe
    {
        TActorId Client;
        bool IsLocal = false;
    };

    TPipe Pipe;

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

    template <typename TMethod>
    TActiveRequest& TrackRequest(
        ui64 requestId,
        const IEventHandle& request,
        const TCallContextPtr& callContext);

    void CancelActiveRequests(const TActorContext& ctx);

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

    CancelActiveRequests(ctx);

    auto msg = std::make_unique<TEvServicePrivate::TEvVolumePipeReset>(GetCycleCount());
    NCloud::Send(ctx, SessionActorId, std::move(msg));
}

template <typename TMethod>
TVolumeClientActor::TActiveRequest& TVolumeClientActor::TrackRequest(
    ui64 requestId,
    const IEventHandle& request,
    const TCallContextPtr& callContext)
{
    LWTRACK(
        RequestSentPipe,
        callContext->LWOrbit,
        TMethod::Name,
        callContext->RequestId);

    auto [it, inserted] = ActiveRequests.emplace(
        requestId,
        TActiveRequest{
            .Sender = request.Sender,
            .Cookie = request.Cookie,
            .CallContext = callContext,
            .SendTime = GetCycleCount(),
            .MakeCancellationResponse = []() -> IEventBasePtr
            {
                return std::make_unique<typename TMethod::TResponse>(
                    MakeTabletIsDeadError(E_REJECTED, __LOCATION__));
            },
        });
    Y_DEBUG_ABORT_UNLESS(inserted);
    return it->second;
}

void TVolumeClientActor::CancelActiveRequests(const TActorContext& ctx)
{
    for (const auto& [_, request]: ActiveRequests) {
        NCloud::Reply(ctx, request, request.MakeCancellationResponse());
    }
    ActiveRequests.clear();
}

////////////////////////////////////////////////////////////////////////////////

void TVolumeClientActor::HandleConnect(
    TEvTabletPipe::TEvClientConnected::TPtr& ev,
    const TActorContext& ctx)
{
    if (!Pipe.Client) {
        return;
    }

    const auto* msg = ev->Get();

    if (msg->TabletId != TabletId || ev->Sender != Pipe.Client) {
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
        Pipe = {};

        CancelActiveRequests(ctx);
        return;
    }

    Pipe.IsLocal = msg->ServerId.NodeId() == SelfId().NodeId();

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

    if (ev->Sender == Pipe.Client) {
        Pipe = {};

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

    CancelActiveRequests(ctx);
    NTabletPipe::CloseClient(ctx, Pipe.Client);
    Pipe = {};
}

template <typename TMethod>
void TVolumeClientActor::HandleRequest(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    auto* msg = ev->Get();
    if constexpr (IsLocalMethod<TMethod>) {
        // The service supplies the volume block size for SgList conversion.
        if (!msg->Record.GetBlockSize()) {
            auto response = std::make_unique<typename TMethod::TResponse>(
                MakeError(E_ARGUMENT, "Block size must be non-zero"));
            NCloud::Reply(ctx, *ev, std::move(response));
            return;
        }

        if (!HasValidBufferSize(msg->Record)) {
            auto response = std::make_unique<typename TMethod::TResponse>(
                MakeError(
                    E_ARGUMENT,
                    "Buffer size does not match the request size"));
            NCloud::Reply(ctx, *ev, std::move(response));
            return;
        }
    }

    if (!Pipe.Client) {
        LOG_INFO(
            ctx,
            TBlockStoreComponents::SERVICE,
            "%s Creating pipe from volume client",
            LogTitle.GetWithTime().c_str());

        Pipe.Client =
            ctx.Register(CreateClient(SelfId(), TabletId, ClientConfig));
        ++Generation;
        LogTitle.SetGeneration(Generation);
    }

    LOG_TRACE(
        ctx,
        TBlockStoreComponents::SERVICE,
        "%s Forward request to volume (pipe: %s)",
        LogTitle.GetWithTime().c_str(),
        ToString(Pipe.Client).c_str());

    const ui64 requestId = ++RequestId;

    SetRequestGeneration(Generation, *msg);

    if (!Pipe.IsLocal) {
        TraceSerializer->BuildTraceRequest(
            *msg->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
            msg->CallContext->LWOrbit);
    }

    if constexpr (IsLocalMethod<TMethod>) {
        // Only reads go through a local pipe as is. The partition may still
        // use the buffers of a write after a pipe reset has completed the
        // request for the caller, so a write is always copied by the converter.
        // A connecting pipe can still resolve to a different node and is
        // treated as remote.
        bool sendLocal = false;
        if constexpr (IsReadMethod<TMethod>) {
            sendLocal = Pipe.IsLocal && NormalizeReadBuffers(msg->Record);
        }

        if (!sendLocal) {
            using TRemoteMethod = std::conditional_t<
                IsReadMethod<TMethod>,
                TEvService::TReadBlocksMethod,
                TEvService::TWriteBlocksMethod>;

            // Both a tablet reply and a cancellation must reach the converter
            // as a remote response. It retains the original local request.
            auto& active =
                TrackRequest<TRemoteMethod>(requestId, *ev, msg->CallContext);
            const TVolumePipeRequest pipeRequest{
                .VolumeClient = SelfId(),
                .PipeClient = Pipe.Client,
                .RequestId = requestId,
            };
            if constexpr (IsReadMethod<TMethod>) {
                active.Sender = NCloud::Register(
                    ctx,
                    CreateReadBlocksRemoteActor(ev, pipeRequest));
            } else {
                active.Sender = NCloud::Register(
                    ctx,
                    CreateWriteBlocksRemoteActor(ev, pipeRequest));
            }
            return;
        }
    }

    TrackRequest<TMethod>(requestId, *ev, msg->CallContext);
    auto event = std::make_unique<IEventHandle>(
        ev->Recipient,
        SelfId(),
        ev->ReleaseBase().Release(),
        0,         // flags
        requestId  // cookie
    );
    NCloud::PipeSend(ctx, Pipe.Client, std::move(event));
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

    // A local pipe shares the call context even for requests converted
    // while connecting. Only a remote hop needs to import trace and delays.
    if (msg->Record.GetHeaders().HasTrace()) {
        if (!Pipe.IsLocal && it->second.CallContext->LWOrbit.HasShuttles()) {
            TraceSerializer->HandleTraceInfo(
                msg->Record.GetHeaders().GetTrace(),
                it->second.CallContext->LWOrbit,
                it->second.SendTime,
                GetCycleCount());
        }
        msg->Record.MutableHeaders()->ClearTrace();
    }

    if constexpr (RequiresThrottling<TMethod>) {
        NProto::TThrottlerInfo& throttler =
            *msg->Record.MutableHeaders()->MutableThrottler();
        if (!Pipe.IsLocal) {
            it->second.CallContext->AddTime(
                EProcessingStage::Postponed,
                TDuration::MicroSeconds(throttler.GetDelay()));
            it->second.CallContext->AddTime(
                EProcessingStage::Shaping,
                TDuration::MicroSeconds(throttler.GetShapingDelay()));
        }
        it->second.CallContext->SetPossiblePostponeDuration(TDuration::Zero());
        throttler.SetDelay(0);
        throttler.SetShapingDelay(0);
    }

    LWTRACK(
        ResponseReceivedPipe,
        it->second.CallContext->LWOrbit,
        TMethod::Name,
        it->second.CallContext->RequestId);

    // forward response to the caller
    std::unique_ptr<NActors::IEventHandle> event;
    if (ev->HasEvent()) {
        event = std::make_unique<IEventHandle>(
            it->second.Sender,
            ev->Sender,
            ev->ReleaseBase().Release(),
            ev->Flags,
            it->second.Cookie);
    } else {
        event = std::make_unique<IEventHandle>(
            ev->Type,
            ev->Flags,
            it->second.Sender,
            ev->Sender,
            ev->ReleaseChainBuffer(),
            it->second.Cookie);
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

        CancelActiveRequests(ctx);
        NTabletPipe::CloseClient(ctx, Pipe.Client);
        Pipe = {};
    }

    ctx.Send(event.release());
}

void TVolumeClientActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    CancelActiveRequests(ctx);
    NTabletPipe::CloseClient(ctx, Pipe.Client);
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
