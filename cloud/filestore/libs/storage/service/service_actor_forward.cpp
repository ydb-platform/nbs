#include "service_actor.h"

#include "service_actor_control_namespace.h"

#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/model/utils.h>

#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TProtoRequest>
void CalculateRequestChecksums(
    const TProtoRequest& request,
    ui32 blockSize,
    NProto::TProfileLogRequestInfo& profileLogRequest)
{
    Y_UNUSED(request);
    Y_UNUSED(blockSize);
    Y_UNUSED(profileLogRequest);
}

void CalculateRequestChecksums(
    const NProto::TWriteDataRequest& request,
    ui32 blockSize,
    NProto::TProfileLogRequestInfo& profileLogRequest)
{
    CalculateWriteDataRequestChecksums(request, blockSize, profileLogRequest);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ui32 TStorageServiceActor::ExtractShardNoSafe(
    const NProto::TFileStore& filestore,
    ui64 entityId)
{
    ui32 shardNo = ExtractShardNo(entityId);

    //
    // It is now possible to have more than 255 shards, with the maximum
    // number specified by TStorageConfig::MaxShardCount. The current code
    // reserves the two most significant bytes for shardNo, but handles
    // created by the old code, which used only the 8th byte for shardNo,
    // may still exist. To allow for a shard count higher than 255, we first
    // need to wait until the SevenBytesHandlesCount counter is zero, and
    // only then increase MaxShardCount. The following 'if' reconciles old
    // handles with the new code.
    // TODO(#8241): Remove this code when there are no filesystems with
    // shardIds.size() <= 255 and handles that use 7th byte.
    //

    const ui32 mask = 0xFF;
    const ui32 shardCount = filestore.GetShardFileSystemIds().size();
    if (shardNo && shardCount <= mask) {
        shardNo &= mask;
    }

    return shardNo;
}

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TString> TStorageServiceActor::SelectShard(
    const NActors::TActorContext& ctx,
    const TString& sessionId,
    const ui64 seqNo,
    const bool disableMultiTabletForwarding,
    const TString& methodName,
    const ui64 requestId,
    const NProto::TFileStore& filestore,
    const ui32 shardNo) const
{
    // TODO(#8034): switch to shard topology
    const auto& shardIds = filestore.GetShardFileSystemIds();
    if (shardIds.empty()) {
        //
        // This filesystem itself might be a shard. We do not expect direct
        // requests to shards from real clients but such requests may happen
        // during some of our debugging/ops activities.
        //
        // TODO(#2566): switch to using filestore.GetShardNo() > 0 when we are
        // confident that the release with TFileStore::ShardNo is deployed
        // everywhere.
        //

        return TString();
    }

    if (!disableMultiTabletForwarding && shardNo) {
        const int shardIdx = SafeIntegerCast<int>(shardNo - 1);

        if (shardIds.size() <= shardIdx) {
            LOG_WARN(
                ctx,
                TFileStoreComponents::SERVICE,
                "[%s][%lu] forward %s #%lu - invalid shardNo: %u/%d"
                " (legacy handle or a newly added shard?)",
                sessionId.Quote().c_str(),
                seqNo,
                methodName.c_str(),
                requestId,
                shardNo,
                shardIds.size());

            auto message = TStringBuilder()
                           << "FileSystemId: " << filestore.GetFileSystemId()
                           << ", shardNo: " << shardNo
                           << ", shardCount: " << shardIds.size();

            return MakeError(E_REJECTED, std::move(message));
        }

        const auto& shardId = shardIds[shardIdx];

        LOG_DEBUG(ctx, TFileStoreComponents::SERVICE,
            "[%s][%lu] forward %s #%lu to shard %s",
            sessionId.Quote().c_str(),
            seqNo,
            methodName.c_str(),
            requestId,
            shardId.c_str());

        return shardId;
    }

    return TString();
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
TSessionInfo* TStorageServiceActor::GetAndValidateSession(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    auto* msg = ev->Get();

    const auto& clientId = GetClientId(msg->Record);
    const auto& sessionId = GetSessionId(msg->Record);
    const ui64 seqNo = GetSessionSeqNo(msg->Record);

    TSessionInfo* session = State->FindSession(sessionId, seqNo);
    if (!session || session->ClientId != clientId ||
        !session->GetSessionActor(seqNo))
    {
        auto response = std::make_unique<typename TMethod::TResponse>(
            ErrorInvalidSession(clientId, sessionId, seqNo));
        NCloud::Reply(ctx, *ev, std::move(response));
        return nullptr;
    }

    return session;
}

#define FILESTORE_DEFINE_HANDLE_GET_AND_VALIDATE_SESSION(name, ns)             \
template TSessionInfo*                                                         \
TStorageServiceActor::GetAndValidateSession<ns::T##name##Method>(              \
    const TActorContext&, const ns::TEv##name##Request::TPtr&);                \

    FILESTORE_SERVICE_REQUESTS_HANDLE(
        FILESTORE_DEFINE_HANDLE_GET_AND_VALIDATE_SESSION,
        TEvService)

#undef FILESTORE_DEFINE_HANDLE_GET_AND_VALIDATE_SESSION

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TStorageServiceActor::ForwardRequest(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    auto* msg = ev->Get();

    const auto& sessionId = GetSessionId(msg->Record);
    const ui64 seqNo = GetSessionSeqNo(msg->Record);

    LOG_DEBUG(ctx, TFileStoreComponents::SERVICE,
        "[%s][%lu] forward %s #%lu",
        sessionId.Quote().c_str(),
        seqNo,
        TMethod::Name,
        msg->CallContext->RequestId);

    auto* session = GetAndValidateSession<TMethod>(ctx, ev);
    if (!session) {
        return;
    }
    const NProto::TFileStore& filestore = session->FileStore;

    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        session->MediaKind,
        session->RequestStats,
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);
    inflight->AccessProfileLogRequest().SetClientId(session->ClientId);
    const bool blockChecksumsEnabled =
        filestore.GetFeatures().GetBlockChecksumsInProfileLogEnabled()
        || StorageConfig->GetBlockChecksumsInProfileLogEnabled();
    if (blockChecksumsEnabled) {
        CalculateRequestChecksums(
            msg->Record,
            filestore.GetBlockSize(),
            inflight->AccessProfileLogRequest());
    }
    TraceSerializer->BuildTraceRequest(
        *msg->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        msg->CallContext->LWOrbit);

    auto event = std::make_unique<IEventHandle>(
        MakeIndexTabletProxyServiceId(),
        SelfId(),
        ev->ReleaseBase().Release(),
        0,          // flags
        cookie,     // cookie
        // forwardOnNondelivery
        nullptr);

    ctx.Send(event.release());
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TStorageServiceActor::ForwardRequestWithoutSession(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::SERVICE,
        "[fs:%s] forward %s #%lu",
        msg->Record.GetFileSystemId().c_str(),
        TMethod::Name,
        msg->CallContext->RequestId);

    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        NProto::EStorageMediaKind::STORAGE_MEDIA_DEFAULT,
        StatsRegistry->GetRequestStats(),
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);
    TraceSerializer->BuildTraceRequest(
        *msg->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        msg->CallContext->LWOrbit);

    auto event = std::make_unique<IEventHandle>(
        MakeIndexTabletProxyServiceId(),
        SelfId(),
        ev->ReleaseBase().Release(),
        0,          // flags
        cookie,     // cookie
        // forwardOnNondelivery
        nullptr);

    ctx.Send(event.release());
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TStorageServiceActor::ForwardRequestToShard(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId)
{
    auto* session = GetAndValidateSession<TMethod>(ctx, ev);
    if (!session) {
        return;
    }
    ForwardRequestToShard<TMethod>(ctx, ev, forceBehaveAsShard, entityId, session);
}

template <typename TMethod>
void TStorageServiceActor::ForwardRequestToShard(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session)
{
    auto* msg = ev->Get();

    const auto& sessionId = GetSessionId(msg->Record);
    const ui64 seqNo = GetSessionSeqNo(msg->Record);

    LOG_DEBUG(ctx, TFileStoreComponents::SERVICE,
        "[%s][%lu] forward %s #%lu",
        sessionId.Quote().c_str(),
        seqNo,
        TMethod::Name,
        msg->CallContext->RequestId);

    if (ClassifyControlNamespace(entityId)) {
        return NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<typename TMethod::TResponse>(
                ControlNamespaceNotPermittedError()));
    }

    const NProto::TFileStore& filestore = session->FileStore;

    if (!forceBehaveAsShard) {
        msg->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(
            filestore.GetFeatures().GetDirectoryCreationInShardsEnabled());
    }

    const ui32 shardNo = ExtractShardNoSafe(filestore, entityId);
    auto [fsId, error] = SelectShard(
        ctx,
        sessionId,
        seqNo,
        msg->Record.GetHeaders().GetDisableMultiTabletForwarding(),
        TMethod::Name,
        msg->CallContext->RequestId,
        filestore,
        shardNo);

    if (HasError(error)) {
        auto response =
            std::make_unique<typename TMethod::TResponse>(std::move(error));
        return NCloud::Reply(ctx, *ev, std::move(response));
    }

    if (fsId) {
        msg->Record.SetFileSystemId(fsId);
    }

    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        session->MediaKind,
        session->RequestStats,
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);
    inflight->AccessProfileLogRequest().SetClientId(session->ClientId);
    TraceSerializer->BuildTraceRequest(
        *msg->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        msg->CallContext->LWOrbit);

    auto event = std::make_unique<IEventHandle>(
        MakeIndexTabletProxyServiceId(),
        SelfId(),
        ev->ReleaseBase().Release(),
        0,          // flags
        cookie,     // cookie
        // forwardOnNondelivery
        nullptr);

    ctx.Send(event.release());
}

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_FORWARD_REQUEST(name, ns)                                    \
    void TStorageServiceActor::Handle##name(                                   \
        const ns::TEv##name##Request::TPtr& ev,                                \
        const TActorContext& ctx)                                              \
    {                                                                          \
        ForwardRequest<ns::T##name##Method>(ctx, ev);                          \
    }                                                                          \

    FILESTORE_SERVICE_REQUESTS_FWD(FILESTORE_FORWARD_REQUEST, TEvService)

#undef FILESTORE_FORWARD_REQUEST

#define FILESTORE_FORWARD_REQUEST_NO_SESSION(name, ns)                         \
    void TStorageServiceActor::Handle##name(                                   \
        const ns::TEv##name##Request::TPtr& ev,                                \
        const TActorContext& ctx)                                              \
    {                                                                          \
        ForwardRequestWithoutSession<ns::T##name##Method>(ctx, ev);            \
    }                                                                          \

    FILESTORE_SERVICE_REQUESTS_FWD_NO_SESSION(
        FILESTORE_FORWARD_REQUEST_NO_SESSION,
        TEvService)

#undef FILESTORE_FORWARD_REQUEST_NO_SESSION

#define FILESTORE_FORWARD_REQUEST_TO_SHARD_BY_NODE_ID(name, ns)                \
    void TStorageServiceActor::Handle##name(                                   \
        const ns::TEv##name##Request::TPtr& ev,                                \
        const TActorContext& ctx)                                              \
    {                                                                          \
        ForwardRequestToShard<ns::T##name##Method>(                            \
            ctx,                                                               \
            ev,                                                                \
            false /* forceBehaveAsShard */,                                    \
            ev->Get()->Record.GetNodeId());                                    \
    }                                                                          \

    FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_NODE_ID(
        FILESTORE_FORWARD_REQUEST_TO_SHARD_BY_NODE_ID,
        TEvService)

#undef FILESTORE_FORWARD_REQUEST_TO_SHARD_BY_NODE_ID

#define FILESTORE_FORWARD_REQUEST_TO_SHARD_BY_HANDLE(name, ns)                 \
    void TStorageServiceActor::Handle##name(                                   \
        const ns::TEv##name##Request::TPtr& ev,                                \
        const TActorContext& ctx)                                              \
    {                                                                          \
        ForwardRequestToShard<ns::T##name##Method>(                            \
            ctx,                                                               \
            ev,                                                                \
            false /* forceBehaveAsShard */,                                    \
            ev->Get()->Record.GetHandle());                                    \
    }                                                                          \

    FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_HANDLE(
        FILESTORE_FORWARD_REQUEST_TO_SHARD_BY_HANDLE,
        TEvService)

#undef FILESTORE_FORWARD_REQUEST_TO_SHARD_BY_HANDLE

#define FILESTORE_DEFINE_HANDLE_FORWARD(name, ns)                              \
template void TStorageServiceActor::ForwardRequest<ns::T##name##Method>(       \
    const TActorContext&, const ns::TEv##name##Request::TPtr&);                \

    FILESTORE_SERVICE_REQUESTS_HANDLE(FILESTORE_DEFINE_HANDLE_FORWARD, TEvService)

#undef FILESTORE_DEFINE_HANDLE_FORWARD

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TCreateHandleMethod>(
    const TActorContext& ctx,
    const TEvService::TCreateHandleMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TGetNodeAttrMethod>(
    const TActorContext& ctx,
    const TEvService::TGetNodeAttrMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TSetNodeAttrMethod>(
    const TActorContext& ctx,
    const TEvService::TSetNodeAttrMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TRemoveNodeXAttrMethod>(
    const TActorContext& ctx,
    const TEvService::TRemoveNodeXAttrMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TRenameNodeMethod>(
    const TActorContext& ctx,
    const TEvService::TRenameNodeMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TUnlinkNodeMethod>(
    const TActorContext& ctx,
    const TEvService::TUnlinkNodeMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

template void
TStorageServiceActor::ForwardRequestToShard<TEvService::TDestroyHandleMethod>(
    const TActorContext& ctx,
    const TEvService::TDestroyHandleMethod::TRequest::TPtr& ev,
    bool forceBehaveAsShard,
    ui64 entityId,
    TSessionInfo* session);

}   // namespace NCloud::NFileStore::NStorage
