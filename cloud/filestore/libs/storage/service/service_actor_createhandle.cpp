#include "service_actor.h"

#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/tablet/model/verify.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TCreateHandleActor final: public TActorBootstrapped<TCreateHandleActor>
{
private:
    // Original request
    const TRequestInfoPtr RequestInfo;
    NProto::TCreateHandleRequest CreateHandleRequest;

    // Filesystem-specific params
    const TString LogTag;

    // Response data
    NProto::TCreateHandleResponse LeaderResponse;
    bool LeaderResponded = false;

    // Stats for reporting
    IRequestStatsPtr RequestStats;
    IProfileLogPtr ProfileLog;

    const TDuration ShardPhaseDelay;
    const bool LazyShardSessionsEnabled;

public:
    TCreateHandleActor(
        TRequestInfoPtr requestInfo,
        NProto::TCreateHandleRequest createHandleRequest,
        TString logTag,
        IRequestStatsPtr requestStats,
        IProfileLogPtr profileLog,
        TDuration shardPhaseDelay,
        bool lazyShardSessionsEnabled);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void CreateHandleInLeader(const TActorContext& ctx);

    void HandleCreateHandleResponse(
        const TEvService::TEvCreateHandleResponse::TPtr& ev,
        const TActorContext& ctx);

    void CreateSessionInShard(const TActorContext& ctx);

    void HandleCreateShardSessionResponse(
        const TEvServicePrivate::TEvCreateShardSessionResponse::TPtr& ev,
        const TActorContext& ctx);

    void CreateHandleInShard(const TActorContext& ctx);

    void HandleWakeup(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        NProto::TCreateHandleResponse shardResponse);
    void HandleError(const TActorContext& ctx, NProto::TError error);
};

////////////////////////////////////////////////////////////////////////////////

TCreateHandleActor::TCreateHandleActor(
        TRequestInfoPtr requestInfo,
        NProto::TCreateHandleRequest createHandleRequest,
        TString logTag,
        IRequestStatsPtr requestStats,
        IProfileLogPtr profileLog,
        TDuration shardPhaseDelay,
        bool lazyShardSessionsEnabled)
    : RequestInfo(std::move(requestInfo))
    , CreateHandleRequest(std::move(createHandleRequest))
    , LogTag(std::move(logTag))
    , RequestStats(std::move(requestStats))
    , ProfileLog(std::move(profileLog))
    , ShardPhaseDelay(shardPhaseDelay)
    , LazyShardSessionsEnabled(lazyShardSessionsEnabled)
{
}

void TCreateHandleActor::Bootstrap(const TActorContext& ctx)
{
    CreateHandleInLeader(ctx);
    Become(&TThis::StateWork);
}

void TCreateHandleActor::CreateHandleInLeader(const TActorContext& ctx)
{
    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Executing CreateHandle in leader for %lu, %s, %s",
        LogTag.c_str(),
        CreateHandleRequest.GetNodeId(),
        CreateHandleRequest.GetName().Quote().c_str(),
        CreateHandleRequest.GetShardFileSystemId().c_str());

    auto request = std::make_unique<TEvService::TEvCreateHandleRequest>();
    request->Record = CreateHandleRequest;

    // forward request through tablet proxy
    ctx.Send(MakeIndexTabletProxyServiceId(), request.release());
}

void TCreateHandleActor::CreateSessionInShard(const TActorContext& ctx)
{
    if (!LazyShardSessionsEnabled) {
        CreateHandleInShard(ctx);
        return;
    }

    // The shard is known only now and the session might be not created there
    // yet: the service creates it if needed.
    auto request =
        std::make_unique<TEvServicePrivate::TEvCreateShardSessionRequest>();
    request->SessionId = GetSessionId(CreateHandleRequest);
    request->SessionSeqNo = GetSessionSeqNo(CreateHandleRequest);
    request->ShardId = LeaderResponse.GetShardFileSystemId();
    request->RequestCookie = RequestInfo->Cookie;

    NCloud::Send(ctx, MakeStorageServiceId(), std::move(request));
}

void TCreateHandleActor::HandleCreateShardSessionResponse(
    const TEvServicePrivate::TEvCreateShardSessionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        HandleError(ctx, msg->GetError());
        return;
    }

    CreateHandleInShard(ctx);
}

void TCreateHandleActor::CreateHandleInShard(const TActorContext& ctx)
{
    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Executing CreateHandle in shard for %lu, %s, %s",
        LogTag.c_str(),
        CreateHandleRequest.GetNodeId(),
        CreateHandleRequest.GetName().Quote().c_str(),
        LeaderResponse.GetShardFileSystemId().c_str());

    auto request = std::make_unique<TEvService::TEvCreateHandleRequest>();
    request->Record = CreateHandleRequest;
    request->Record.SetFileSystemId(
        LeaderResponse.GetShardFileSystemId());
    request->Record.SetNodeId(RootNodeId);
    request->Record.SetName(LeaderResponse.GetShardNodeName());
    request->Record.ClearShardFileSystemId();
    request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(false);
    // E_EXCLUSIVE flag should be unset in order not to get EEXIST from the
    // shard
    const auto exclusiveFlag =
        ProtoFlag(NProto::TCreateHandleRequest::E_EXCLUSIVE);
    request->Record.SetFlags(CreateHandleRequest.GetFlags() & ~exclusiveFlag);
    // XXX if leader and shard are the same tablet, we need to avoid RequestId
    // collision
    // not the most elegant way for doing it but should work
    // if we break this logic, we'll notice it anyway via an AppCriticalEvent
    // which would be generated by the shard tablet
    if (request->Record.GetFileSystemId()
            == CreateHandleRequest.GetFileSystemId())
    {
        auto& headers = *request->Record.MutableHeaders();
        headers.SetRequestId(Max<ui64>() - headers.GetRequestId());
    }

    // forward request through tablet proxy
    ctx.Send(MakeIndexTabletProxyServiceId(), request.release());
}

////////////////////////////////////////////////////////////////////////////////

void TCreateHandleActor::HandleCreateHandleResponse(
    const TEvService::TEvCreateHandleResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        HandleError(ctx, *msg->Record.MutableError());
        return;
    }

    if (LeaderResponded) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "CreateHandle succeeded in shard: %lu, %lu",
            msg->Record.GetNodeAttr().GetId(),
            msg->Record.GetHandle());

        ReplyAndDie(ctx, std::move(msg->Record));
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "CreateHandle succeeded in leader: %s %s",
        msg->Record.GetShardFileSystemId().c_str(),
        msg->Record.GetShardNodeName().Quote().c_str());

    LeaderResponded = true;
    LeaderResponse = std::move(msg->Record);
    if (LeaderResponse.GetHandle()) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "CreateHandle - child node is managed by leader, node: %lu"
            ", handle: %lu",
            LeaderResponse.GetNodeAttr().GetId(),
            LeaderResponse.GetHandle());

        ReplyAndDie(ctx, std::move(LeaderResponse));
        return;
    }

    if (Y_UNLIKELY(ShardPhaseDelay)) {
        ctx.Schedule(ShardPhaseDelay, new TEvents::TEvWakeup());
        return;
    }
    CreateSessionInShard(ctx);
}

void TCreateHandleActor::HandleWakeup(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    CreateSessionInShard(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TCreateHandleActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    HandleError(ctx, MakeError(E_REJECTED, "request cancelled"));
}

////////////////////////////////////////////////////////////////////////////////

void TCreateHandleActor::ReplyAndDie(
    const TActorContext& ctx,
    NProto::TCreateHandleResponse shardResponse)
{
    auto response = std::make_unique<TEvService::TEvCreateHandleResponse>();
    response->Record = std::move(shardResponse);

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

void TCreateHandleActor::HandleError(
    const TActorContext& ctx,
    NProto::TError error)
{
    auto response = std::make_unique<TEvService::TEvCreateHandleResponse>(
        std::move(error));
    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TCreateHandleActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvents::TEvWakeup, HandleWakeup);

        HFunc(
            TEvService::TEvCreateHandleResponse,
            HandleCreateHandleResponse);
        HFunc(
            TEvServicePrivate::TEvCreateShardSessionResponse,
            HandleCreateShardSessionResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::SERVICE_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleCreateHandle(
    const TEvService::TEvCreateHandleRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    auto* session =
        GetAndValidateSession<TEvService::TCreateHandleMethod>(ctx, ev);
    if (!session) {
        return;
    }

    msg->Record.SetGuestPosixAclEnabled(
        session->FileStore.GetFeatures().GetGuestPosixAclEnabled());

    if (TryHandleControlNamespaceCreateHandle(ctx, ev, session)) {
        return;
    }

    if (msg->Record.GetName().empty()) {
        // handle creation by NodeId can be handled directly by the shard
        ForwardRequestToShard<TEvService::TCreateHandleMethod>(
            ctx,
            ev,
            true /* forceBehaveAsShard */,
            msg->Record.GetNodeId(),
            session);
        return;
    }

    const auto& sessionId = GetSessionId(msg->Record);
    const ui64 seqNo = GetSessionSeqNo(msg->Record);
    const NProto::TFileStore& filestore = session->FileStore;

    auto& headers = *msg->Record.MutableHeaders();
    headers.SetBehaveAsDirectoryTablet(
        filestore.GetFeatures().GetDirectoryCreationInShardsEnabled());
    if (const ui32 shardNo =
            ExtractShardNoSafe(filestore, msg->Record.GetNodeId()))
    {
        // parent directory is managed by a shard
        auto [shardId, error] = SelectShard(
            ctx,
            sessionId,
            seqNo,
            headers.GetDisableMultiTabletForwarding(),
            TEvService::TCreateHandleMethod::Name,
            msg->CallContext->RequestId,
            filestore,
            shardNo);
        if (HasError(error)) {
            auto response =
                std::make_unique<TEvService::TEvCreateHandleResponse>(
                    std::move(error));
            return NCloud::Reply(ctx, *ev, std::move(response));
        }
        if (!EnsureShardSession<TEvService::TCreateHandleMethod>(
                ctx,
                ev,
                *session,
                seqNo,
                shardId))
        {
            return;
        }
        msg->Record.SetFileSystemId(shardId);
    }

    if (msg->Record.GetHeaders().GetDisableMultiTabletForwarding() ||
        !session->HasShards())
    {
        ForwardRequest<TEvService::TCreateHandleMethod>(ctx, ev);
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "create handle in shard %s",
        msg->Record.ShortDebugString().Quote().c_str());

    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        session->MediaKind,
        session->RequestStats,
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);
    inflight->AccessProfileLogRequest().SetClientId(session->ClientId);
    inflight->SetTarget(session->SessionId, msg->Record.GetFileSystemId());

    auto requestInfo = CreateRequestInfo(SelfId(), cookie, msg->CallContext);

    auto actor = std::make_unique<TCreateHandleActor>(
        std::move(requestInfo),
        std::move(msg->Record),
        filestore.GetFileSystemId(),
        session->RequestStats,
        ProfileLog,
        StorageConfig->GetArtificialShardPhaseDelay(),
        filestore.GetFeatures().GetLazyShardSessionsEnabled());

    NCloud::Register(ctx, std::move(actor));
}

}   // namespace NCloud::NFileStore::NStorage
