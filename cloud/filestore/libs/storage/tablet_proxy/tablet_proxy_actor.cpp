#include "tablet_proxy_actor.h"

#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/rdma/protocol.h>
#include <cloud/filestore/libs/service/filesystem_event.h>
#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/core/probes.h>

#include <cloud/storage/core/libs/common/connection_handler.h>
#include <cloud/storage/core/libs/common/verify.h>
#include <cloud/storage/core/libs/rdma/iface/client.h>

#include <contrib/ydb/core/base/appdata.h>

#include <util/datetime/base.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

LWTRACE_USING(FILESTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<NTabletPipe::IClientCache> CreateTabletPipeClientCache(
    const TStorageConfig& config)
{
    NTabletPipe::TClientConfig clientConfig;
    clientConfig.RetryPolicy = {
        .RetryLimitCount = config.GetPipeClientRetryCount(),
        .MinRetryTime = config.GetPipeClientMinRetryTime(),
        .MaxRetryTime = config.GetPipeClientMaxRetryTime()
    };

    return std::unique_ptr<NTabletPipe::IClientCache>(
        NTabletPipe::CreateUnboundedClientCache(clientConfig));
}

//
// The subscriptions of the client to FileSystemEvents are registered per
// pipe. The loss of the pipe to a tablet is reported to the FileSystemEvent
// handler (OnDisconnect) with this id, and the requests sent via this pipe
// carry the same id (THeaders::FileSystemEventSourceId): the tablet returns
// it along with the cache TTLs, so the data cached from the responses is
// invalidated upon the loss of the pipe.
//

ui64 GetFileSystemEventSourceId(ui64 tabletId)
{
    return tabletId;
}

TString GetLogTag(const TString& fileSystemId, ui64 tabletId)
{
    return TStringBuilder()
        << "[f:" << fileSystemId << "][t:" << tabletId << "]";
}

////////////////////////////////////////////////////////////////////////////////

template <typename TArgs, ui32 EventId>
TString GetFileSystemId(const TRequestEvent<TArgs, EventId>& request)
{
    return request.FileSystemId;
}

template <typename TArgs, ui32 EventId>
TString GetFileSystemId(const TProtoRequestEvent<TArgs, EventId>& request)
{
    return request.Record.GetFileSystemId();
}

////////////////////////////////////////////////////////////////////////////////

template <typename T>
void HandleServiceTraceInfo(
    const char* methodName,
    const NActors::TActorContext& ctx,
    const ITraceSerializerPtr& traceSerializer,
    const TCallContextBasePtr& callContext,
    T& record)
{
    const bool handled =
        HandleTraceInfo(traceSerializer, callContext, record);
    if (handled) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_PROXY,
            "%s: trace handled",
            methodName);
        return;
    }

    if constexpr (HasResponseHeaders<T>()) {
        if (record.GetHeaders().HasTrace()) {
            const auto& trace = record.GetHeaders().GetTrace();
            LOG_DEBUG(
                ctx,
                TFileStoreComponents::TABLET_PROXY,
                "%s: trace not handled: %s",
                methodName,
                trace.Utf8DebugString().Quote().c_str(),
                handled);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TRdmaConnectionHandler final
    : public IClientConnectionHandler
{
    using TCounterPtr = NMonitoring::TDynamicCounters::TCounterPtr;

private:
    TActorSystem* const ActorSystem;
    const TString LogTag;
    const TCounterPtr ConnectedEndpoints;
    const TCounterPtr Disconnects;

    bool Connected = false;

public:
    TRdmaConnectionHandler(
            TActorSystem* actorSystem,
            TString logTag,
            TCounterPtr connectedEndpoints,
            TCounterPtr disconnects)
        : ActorSystem(actorSystem)
        , LogTag(std::move(logTag))
        , ConnectedEndpoints(std::move(connectedEndpoints))
        , Disconnects(std::move(disconnects))
    {}

    void HandleConnected() override
    {
        if (!Connected) {
            Connected = true;
            ConnectedEndpoints->Inc();
        }

        LOG_INFO_S(*ActorSystem, TFileStoreComponents::TABLET_PROXY,
            LogTag << " RDMA connection established");
    }

    void HandleDisconnected() override
    {
        // comes without HandleConnected if the setup of the connection fails
        if (Connected) {
            Connected = false;
            ConnectedEndpoints->Dec();
        }
        Disconnects->Inc();

        LOG_WARN_S(*ActorSystem, TFileStoreComponents::TABLET_PROXY,
            LogTag << " RDMA connection lost");
    }

    void HandleUnavailable() override
    {
        LOG_WARN_S(*ActorSystem, TFileStoreComponents::TABLET_PROXY,
            LogTag << " RDMA endpoint is unavailable, it keeps reconnecting");
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TIndexTabletProxyActor::TIndexTabletProxyActor(
        TStorageConfigPtr config,
        ITraceSerializerPtr traceSerializer,
        IFileSystemEventHandlerPtr fileSystemEventHandler,
        NCloud::NStorage::NRdma::IClientPtr rdmaClient)
    : TActor(&TThis::StateWork)
    , Config(std::move(config))
    , TraceSerializer(std::move(traceSerializer))
    , FileSystemEventHandler(std::move(fileSystemEventHandler))
    , RdmaClient(std::move(rdmaClient))
    , ClientCache(CreateTabletPipeClientCache(*Config))
{}

TIndexTabletProxyActor::TConnection& TIndexTabletProxyActor::CreateConnection(
    const TString& fileSystemId)
{
    if (TConnection* conn = Connections.FindPtr(fileSystemId)) {
        return *conn;
    }

    ui64 connectionId = ++ConnectionId;

    auto ins = Connections.emplace(fileSystemId, TConnection(connectionId, fileSystemId));
    STORAGE_VERIFY(
        ins.second,
        TWellKnownEntityTypes::FILESYSTEM,
        fileSystemId);

    ConnectionById[connectionId] = &ins.first->second;
    return ins.first->second;
}

void TIndexTabletProxyActor::StartConnection(
    const TActorContext& ctx,
    TConnection& conn,
    ui64 tabletId,
    const TString& path)
{
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_PROXY,
        "File store %s (path: %s) resolved: %lu",
        conn.FileSystemId.c_str(),
        path.Quote().c_str(),
        tabletId);

    ConnectionByTablet[tabletId] = &conn;

    conn.State = STARTED;
    conn.TabletId = tabletId;
    conn.Path = path;
    ++conn.Generation;

    ProcessPendingRequests(ctx, conn);
}

void TIndexTabletProxyActor::DestroyConnection(
    const TActorContext& ctx,
    TConnection& conn,
    const NProto::TError& error)
{
    conn.State = STOPPED;
    conn.Error = error;

    ProcessPendingRequests(ctx, conn);
    ResetRdma(ctx, conn);

    ConnectionById.erase(conn.Id);
    ConnectionByTablet.erase(conn.TabletId);
    Connections.erase(conn.FileSystemId);
}

void TIndexTabletProxyActor::OnConnectionError(
    const TActorContext& ctx,
    TConnection& conn,
    const NProto::TError& error)
{
    LOG_WARN(ctx, TFileStoreComponents::TABLET_PROXY,
        "Connection to file store %s (path: %s) failed: %s",
        conn.FileSystemId.c_str(),
        conn.Path.Quote().c_str(),
        FormatError(error).c_str());

    // will wait for tablet to recover
    conn.State = FAILED;

    CancelActiveRequests(conn);
    ProcessPendingRequests(ctx, conn);
}

void TIndexTabletProxyActor::ProcessPendingRequests(
    const TActorContext&,
    TConnection& conn)
{
    auto requests = std::move(conn.Requests);

    for (auto& ev: requests) {
        TAutoPtr<IEventHandle> handle(ev.release());
        Receive(handle);
    }
}

void TIndexTabletProxyActor::CancelActiveRequests(TConnection& conn)
{
    for (auto it = ActiveRequests.begin(); it != ActiveRequests.end(); ) {
        if (it->second.ConnectionId == conn.Id) {
            TAutoPtr<IEventHandle> handle(it->second.Request.release());
            Receive(handle);

            ActiveRequests.erase(it++);
        } else {
            ++it;
        }
    }
}

void TIndexTabletProxyActor::PostponeRequest(
    const TActorContext& ctx,
    TConnection& conn,
    IEventHandlePtr ev)
{
    Y_UNUSED(ctx);

    conn.Requests.emplace_back(std::move(ev));
}

template <typename TMethod>
void TIndexTabletProxyActor::ForwardRequest(
    const TActorContext& ctx,
    TConnection& conn,
    const typename TMethod::TRequest::TPtr& ev)
{
    auto clientId = ClientCache->Prepare(ctx, conn.TabletId);
    ui64 requestId = ++RequestId;
    auto callContext = ev->Get()->CallContext;

    LOG_TRACE(ctx, TFileStoreComponents::TABLET_PROXY,
        "Forward request %lu as %lu to file store: %lu (remote: %s)",
        callContext->RequestId,
        requestId,
        conn.TabletId,
        ToString(clientId).c_str());

    // TODO: @yegorskii
    // SetRequestGeneration(conn.Generation, *ev->Get());

    if constexpr (requires { ev->Get()->Record.MutableHeaders(); }) {
        //
        // Every request carries the source id - the tablet decides which
        // responses allow caching and returns it along with their TTLs. The
        // requests come from the actors of this process, so accessing them
        // doesn't parse anything - unlike the responses, which come from the
        // tablets.
        //

        ev->Get()->Record.MutableHeaders()->SetFileSystemEventSourceId(
            GetFileSystemEventSourceId(conn.TabletId));
    }

    auto event = std::make_unique<IEventHandle>(
        ev->Recipient,
        SelfId(),
        ev->ReleaseBase().Release(),
        0,          // flags
        requestId,  // cookie
        // forwardOnNondelivery
        nullptr);
    NCloud::PipeSend(ctx, clientId, std::move(event));

    ActiveRequests.emplace(
        requestId,
        TActiveRequest(
            conn.Id,
            IEventHandlePtr(ev.Release()),
            std::move(callContext)));
}

void TIndexTabletProxyActor::DescribeFileStore(
    const TActorContext& ctx,
    TConnection& conn)
{
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_PROXY,
        "Describe file store %s",
        conn.FileSystemId.c_str());

    NCloud::Send(
        ctx,
        MakeSSProxyServiceId(),
        std::make_unique<TEvSSProxy::TEvDescribeFileStoreRequest>(conn.FileSystemId),
        conn.Id);
}

void TIndexTabletProxyActor::NotifyFileSystemEventHandlerDisconnected(
    const TActorContext& ctx,
    ui64 tabletId)
{
    if (!FileSystemEventHandler) {
        return;
    }

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_PROXY,
        "Pipe to tablet %lu disconnected, notifying FileSystemEvent handler",
        tabletId);

    FileSystemEventHandler->OnDisconnect(GetFileSystemEventSourceId(tabletId));
}

void TIndexTabletProxyActor::RegisterRdmaPipeClient(
    const TActorContext& ctx,
    TConnection& conn)
{
    if (!RdmaClient ||
        !conn.PipeServerId ||
        !RdmaFileSystemIds.contains(conn.FileSystemId))
    {
        return;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET_PROXY,
        "%s Register pipe %s for RDMA",
        GetLogTag(conn.FileSystemId, conn.TabletId).c_str(),
        ToString(conn.PipeServerId).c_str());

    auto request =
        std::make_unique<TEvIndexTablet::TEvRegisterRdmaPipeClientRequest>();
    request->Record.SetFileSystemId(conn.FileSystemId);

    conn.RdmaRegistrationId = ++RequestId;
    RdmaRegistrationCookie2FileSystemId[conn.RdmaRegistrationId] =
        conn.FileSystemId;

    auto event = std::make_unique<IEventHandle>(
        SelfId(),
        SelfId(),
        request.release(),
        0,          // flags
        conn.RdmaRegistrationId);
    NCloud::PipeSend(
        ctx,
        ClientCache->Prepare(ctx, conn.TabletId),
        std::move(event));
}

void TIndexTabletProxyActor::ResetRdma(
    const TActorContext& ctx,
    TConnection& conn)
{
    conn.PipeServerId = {};

    RdmaRegistrationCookie2FileSystemId.erase(conn.RdmaRegistrationId);
    conn.RdmaRegistrationId = 0;

    if (conn.RdmaEndpoint) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET_PROXY,
            "%s Stop RDMA endpoint: the pipe is gone",
            GetLogTag(conn.FileSystemId, conn.TabletId).c_str());

        conn.RdmaEndpoint->Stop();
        conn.RdmaEndpoint.reset();

        NCloud::Send<TEvService::TEvUpdateRdmaConnection>(
            ctx,
            MakeStorageServiceId(),
            0 /* cookie */,
            conn.FileSystemId,
            nullptr /* endpoint */,
            0 /* fileSystemEventSourceId */);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletProxyActor::HandleClientConnected(
    TEvTabletPipe::TEvClientConnected::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto it = ConnectionByTablet.find(msg->TabletId);
    if (it == ConnectionByTablet.end()) {
        return;
    }

    TConnection* conn = it->second;
    STORAGE_VERIFY(conn, TWellKnownEntityTypes::TABLET, it->first);

    if (!ClientCache->OnConnect(ev)) {
        auto error = MakeKikimrError(msg->Status, "Could not connect");
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_PROXY,
            "Cannot connect to tablet %lu: %s",
            msg->TabletId,
            FormatError(error).c_str());

        CancelActiveRequests(*conn);
        DestroyConnection(ctx, *conn, error);
        NotifyFileSystemEventHandlerDisconnected(ctx, msg->TabletId);
        return;
    }

    if (conn->State == FAILED) {
        // Tablet recovered
        conn->State = STARTED;
        ++conn->Generation;
    }

    conn->PipeServerId = msg->ServerId;
    RegisterRdmaPipeClient(ctx, *conn);
}

void TIndexTabletProxyActor::HandleClientDestroyed(
    TEvTabletPipe::TEvClientDestroyed::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto it = ConnectionByTablet.find(msg->TabletId);
    if (it == ConnectionByTablet.end()) {
        return;
    }

    TConnection* conn = it->second;
    STORAGE_VERIFY(conn, TWellKnownEntityTypes::TABLET, it->first);

    ClientCache->OnDisconnect(ev);

    if (conn->PipeServerId == msg->ServerId) {
        ResetRdma(ctx, *conn);
    }

    auto error = MakeError(E_REJECTED, "connection broken");
    OnConnectionError(ctx, *conn, error);
    NotifyFileSystemEventHandlerDisconnected(ctx, msg->TabletId);
}

void TIndexTabletProxyActor::HandleDescribeFileStoreResponse(
    const TEvSSProxy::TEvDescribeFileStoreResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto it = ConnectionById.find(ev->Cookie);
    if (it == ConnectionById.end()) {
        return;
    }

    TConnection* conn = it->second;
    STORAGE_VERIFY(conn, TWellKnownEntityTypes::FILESYSTEM, "");

    const auto& error = msg->GetError();
    if (FAILED(error.GetCode())) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_PROXY,
            "Could not resolve file store path %s: %s",
            msg->Path.Quote().c_str(),
            FormatError(error).c_str());

        DestroyConnection(ctx, *conn, error);
        return;
    }

    const auto& pathDescr = msg->PathDescription;
    const auto& fsDescr = pathDescr.GetFileStoreDescription();
    StartConnection(
        ctx,
        *conn,
        fsDescr.GetIndexTabletId(),
        msg->Path);
}

void TIndexTabletProxyActor::HandleFileSystemEvent(
    const TEvIndexTabletProxy::TEvFileSystemEvent::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& event = ev->Get()->Record;

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_PROXY,
        "FileSystemEvent from %s: %s",
        ev->Sender.ToString().c_str(),
        event.ShortUtf8DebugString().Quote().c_str());

    //
    // No buffering: the event is either handled right away or dropped if
    // there is no handler (e.g. in filestore-server).
    //

    if (FileSystemEventHandler) {
        FileSystemEventHandler->OnEvent(event);
    }
}

void TIndexTabletProxyActor::HandleEnableRdma(
    const TEvIndexTabletProxy::TEvEnableRdma::TPtr& ev,
    const TActorContext& ctx)
{
    TString fileSystemId = ev->Get()->FileSystemId;
    if (const auto* realId = Config->FindFileSystemIdByAlias(fileSystemId)) {
        fileSystemId = *realId;
    }

    if (!RdmaFileSystemIds.insert(fileSystemId).second) {
        return;
    }

    if (!RdmaClient) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET_PROXY,
            "[f:%s] RDMA is enabled for the filesystem, but there is no RDMA"
            " client: the requests go through the pipe",
            fileSystemId.c_str());
        return;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET_PROXY,
        "[f:%s] RDMA is enabled for the filesystem",
        fileSystemId.c_str());

    if (!RdmaCounters.ConnectedEndpoints) {
        RegisterRdmaCounters(ctx);
    }

    if (auto* conn = Connections.FindPtr(fileSystemId)) {
        RegisterRdmaPipeClient(ctx, *conn);
    }
}

void TIndexTabletProxyActor::RegisterRdmaCounters(const TActorContext& ctx)
{
    auto counters = AppData(ctx)->Counters
        ->GetSubgroup("counters", "filestore")
        ->GetSubgroup("component", "tablet_proxy");

    RdmaCounters.ConnectedEndpoints =
        counters->GetCounter("RdmaConnectedEndpoints");
    RdmaCounters.Disconnects = counters->GetCounter("RdmaDisconnects", true);
}

void TIndexTabletProxyActor::HandleRegisterRdmaPipeClientResponse(
    const TEvIndexTablet::TEvRegisterRdmaPipeClientResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto it = RdmaRegistrationCookie2FileSystemId.find(ev->Cookie);
    if (it == RdmaRegistrationCookie2FileSystemId.end()) {
        // registrations are dropped upon pipe reset
        return;
    }

    TConnection* conn = Connections.FindPtr(it->second);
    STORAGE_VERIFY(conn, TWellKnownEntityTypes::FILESYSTEM, it->second);

    RdmaRegistrationCookie2FileSystemId.erase(it);
    conn->RdmaRegistrationId = 0;

    if (HasError(msg->GetError())) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET_PROXY,
            "%s Tablet doesn't serve pipe %s over RDMA until the pipe"
            " reconnects: %s",
            GetLogTag(conn->FileSystemId, conn->TabletId).c_str(),
            ToString(conn->PipeServerId).c_str(),
            FormatError(msg->GetError()).c_str());
        return;
    }

    const auto& endpoint = msg->Record.GetEndpoint();
    if (!endpoint.GetHost() || !endpoint.GetPort()) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET_PROXY,
            "%s Tablet returned no RDMA endpoint for pipe %s, no RDMA until"
            " the pipe reconnects",
            GetLogTag(conn->FileSystemId, conn->TabletId).c_str(),
            ToString(conn->PipeServerId).c_str());
        return;
    }

    auto [rdmaEndpoint, error] = RdmaClient->StartEndpoint(
        endpoint.GetHost(),
        endpoint.GetPort(),
        std::make_shared<TRdmaConnectionHandler>(
            ctx.ActorSystem(),
            TStringBuilder()
                << GetLogTag(conn->FileSystemId, conn->TabletId)
                << "[" << endpoint.GetHost() << ":" << endpoint.GetPort()
                << "]",
            RdmaCounters.ConnectedEndpoints,
            RdmaCounters.Disconnects),
        TTabletRdmaProtocol::SerializePipeServerId(conn->PipeServerId));

    if (HasError(error)) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET_PROXY,
            "%s Cannot start RDMA endpoint %s:%u, no RDMA until the pipe"
            " reconnects: %s",
            GetLogTag(conn->FileSystemId, conn->TabletId).c_str(),
            endpoint.GetHost().c_str(),
            endpoint.GetPort(),
            FormatError(error).c_str());
        return;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET_PROXY,
        "%s Started RDMA endpoint %s:%u, pipe %s",
        GetLogTag(conn->FileSystemId, conn->TabletId).c_str(),
        endpoint.GetHost().c_str(),
        endpoint.GetPort(),
        ToString(conn->PipeServerId).c_str());

    conn->RdmaEndpoint = std::move(rdmaEndpoint);

    NCloud::Send<TEvService::TEvUpdateRdmaConnection>(
        ctx,
        MakeStorageServiceId(),
        0 /* cookie */,
        conn->FileSystemId,
        conn->RdmaEndpoint,
        GetFileSystemEventSourceId(conn->TabletId));
}

template <typename TMethod>
void TIndexTabletProxyActor::HandleRequest(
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

    const auto* msg = ev->Get();
    FILESTORE_TRACK(
        RequestReceived_TabletProxy,
        msg->CallContext,
        TMethod::Name);

    TString fileSystemId = GetFileSystemId(*msg);
    // Some filestore names can point to another filestore, set by storage config
    if (const auto* realId = Config->FindFileSystemIdByAlias(fileSystemId)) {
        fileSystemId = *realId;
    }

    TConnection& conn = CreateConnection(fileSystemId);
    switch (conn.State) {
        case INITIAL:
        case FAILED:
            conn.State = RESOLVING;
            DescribeFileStore(ctx, conn);

            // pass-through

        case RESOLVING:
            PostponeRequest(ctx, conn, IEventHandlePtr(ev.Release()));
            break;

        case STARTED:
            ForwardRequest<TMethod>(ctx, conn, ev);
            break;

        case STOPPED: {
            auto response = std::make_unique<typename TMethod::TResponse>(
                conn.Error);

            NCloud::Reply(ctx, *ev, std::move(response));
            break;
        }
    }
}

template <typename TMethod>
void TIndexTabletProxyActor::HandleResponse(
    const TActorContext& ctx,
    TAutoPtr<IEventHandle>& ev)
{
    auto it = ActiveRequests.find(ev->Cookie);
    if (it == ActiveRequests.end()) {
        // ActiveRequests are cleared upon connection reset
        if (!LogLateMessage(ev)) {
            LogUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_PROXY,
                __PRETTY_FUNCTION__);
        }
        return;
    }

    // forward response to the caller
    TAutoPtr<IEventHandle> event;
    if (ev->HasEvent()) {
        event = new IEventHandle(
            it->second.Request->Sender,
            ev->Sender,
            ev->ReleaseBase().Release(),
            ev->Flags,
            it->second.Request->Cookie,
            // undeliveredRequestActor
            nullptr);
    } else {
        event = new IEventHandle(
            ev->Type,
            ev->Flags,
            it->second.Request->Sender,
            ev->Sender,
            ev->ReleaseChainBuffer(),
            it->second.Request->Cookie,
            // undeliveredRequestActor
            nullptr);
    }

    //
    // It's important NOT to call Get() if we don't need it because it triggers
    // lazy event parsing and we want to avoid doing it in TabletProxy because
    // we have only one TabletProxy per process (i.e. it's a bottleneck).
    //

    if (it->second.CallContext->LWOrbit.HasShuttles()) {
        auto* x = reinterpret_cast<TMethod::TResponse::TPtr*>(&event);
        HandleServiceTraceInfo(
            TMethod::Name,
            ctx,
            TraceSerializer,
            it->second.CallContext,
            x->Get()->Get()->Record);
    }

    FILESTORE_TRACK(
        ResponseSent_TabletProxy,
        it->second.CallContext,
        TMethod::Name);

    auto* conn = ConnectionById[it->second.ConnectionId];
    STORAGE_VERIFY(
        conn,
        TWellKnownEntityTypes::FILESYSTEM,
        it->second.CallContext->FileSystemId);

    ctx.Send(event);
    ActiveRequests.erase(it);
}

void TIndexTabletProxyActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    for (const auto& conn: Connections) {
        ClientCache->Shutdown(ctx, conn.second.TabletId);
    }

    LOG_ERROR(ctx, TFileStoreComponents::TABLET_PROXY,
        "Someone tried to kill me: %s",
        ev->Sender.ToString().c_str());
}

bool TIndexTabletProxyActor::HandleRequests(STFUNC_SIG)
{
    auto ctx(ActorContext());
#define FILESTORE_HANDLE_METHOD(name, ns)                                      \
    case ns::TEv##name##Request::EventType: {                                  \
        auto* x = reinterpret_cast<ns::TEv##name##Request::TPtr*>(&ev);        \
        HandleRequest<ns::T##name##Method>(ctx, *x);                           \
        break;                                                                 \
    }                                                                          \
    case ns::TEv##name##Response::EventType: {                                 \
        HandleResponse<ns::T##name##Method>(ctx, ev);                          \
        break;                                                                 \
    }                                                                          \
// FILESTORE_HANDLE_METHOD

    switch (ev->GetTypeRewrite()) {
        FILESTORE_SERVICE_REQUESTS(FILESTORE_HANDLE_METHOD, TEvService)
        FILESTORE_TABLET_REQUESTS(FILESTORE_HANDLE_METHOD, TEvIndexTablet)

        default:
            return false;
    }

    return true;

#undef FILESTORE_HANDLE_METHOD
}

bool TIndexTabletProxyActor::LogLateMessage(STFUNC_SIG)
{
    auto ctx(ActorContext());
#define FILESTORE_HANDLE_METHOD(name, ns)                                      \
    case ns::TEv##name##Request::EventType: {                                  \
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_PROXY,                     \
            "Late request : (0x%08X) %s request",                              \
            ev->GetTypeRewrite(),                                              \
            #name);                                                            \
        break;                                                                 \
    }                                                                          \
    case ns::TEv##name##Response::EventType: {                                 \
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_PROXY,                     \
            "Late response : (0x%08X) %s response",                            \
            ev->GetTypeRewrite(),                                              \
            #name);                                                            \
        break;                                                                 \
    }                                                                          \
// FILESTORE_HANDLE_METHOD

    switch (ev->GetTypeRewrite()) {
        FILESTORE_SERVICE_REQUESTS(FILESTORE_HANDLE_METHOD, TEvService)
        FILESTORE_TABLET_REQUESTS(FILESTORE_HANDLE_METHOD, TEvIndexTablet)

        default:
            return false;
    }

    return true;

#undef FILESTORE_HANDLE_METHOD
}

STFUNC(TIndexTabletProxyActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvTabletPipe::TEvClientConnected, HandleClientConnected);
        HFunc(TEvTabletPipe::TEvClientDestroyed, HandleClientDestroyed);

        HFunc(TEvSSProxy::TEvDescribeFileStoreResponse, HandleDescribeFileStoreResponse);
        HFunc(TEvIndexTabletProxy::TEvFileSystemEvent, HandleFileSystemEvent);
        HFunc(TEvIndexTabletProxy::TEvEnableRdma, HandleEnableRdma);
        HFunc(
            TEvIndexTablet::TEvRegisterRdmaPipeClientResponse,
            HandleRegisterRdmaPipeClientResponse);

        default:
            if (!HandleRequests(ev)) {
                HandleUnexpectedEvent(
                    ev,
                    TFileStoreComponents::TABLET_PROXY,
                    __PRETTY_FUNCTION__);
            }
            break;
    }
}

}   // namespace NCloud::NFileStore::NStorage
