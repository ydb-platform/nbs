#include "service_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/core/probes.h>
#include <cloud/filestore/libs/storage/tablet/model/verify.h>

#include <cloud/storage/core/libs/common/helpers.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

LWTRACE_USING(FILESTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

class TGetNodeAttrActor final: public TActorBootstrapped<TGetNodeAttrActor>
{
private:
    // Original request
    const TRequestInfoPtr RequestInfo;
    NProto::TGetNodeAttrRequest GetNodeAttrRequest;

    const TTabletMultiTransportSender& TabletSender;

    // Filesystem-specific params
    const TString LogTag;

    // Response data
    NProto::TGetNodeAttrResponse LeaderResponse;
    bool LeaderResponded = false;
    NProto::TError ShardError;

    // Stats for reporting
    IRequestStatsPtr RequestStats;
    IProfileLogPtr ProfileLog;
    ITraceSerializerPtr TraceSerializer;

    const bool DisableMultiTabletForwarding;
    const TDuration ShardPhaseDelay;

public:
    TGetNodeAttrActor(
        TRequestInfoPtr requestInfo,
        NProto::TGetNodeAttrRequest getNodeAttrRequest,
        const TTabletMultiTransportSender& tabletSender,
        IRequestStatsPtr requestStats,
        IProfileLogPtr profileLog,
        ITraceSerializerPtr traceSerializer,
        bool disableMultiTabletForwarding,
        TDuration shardPhaseDelay);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);
    STFUNC(StateCheck);

    void GetNodeAttrInLeader(const TActorContext& ctx);

    void HandleGetNodeAttrResponse(
        const TEvService::TEvGetNodeAttrResponse::TPtr& ev,
        const TActorContext& ctx);

    void GetNodeAttrInShard(const TActorContext& ctx);

    void CheckNodeRefInLeader(const TActorContext& ctx);

    void HandleGetNodeAttrResponseCheck(
        const TEvService::TEvGetNodeAttrResponse::TPtr& ev,
        const TActorContext& ctx);

    NProto::TError MakeConcurrentModificationError() const;

    void HandleWakeup(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        NProto::TGetNodeAttrResponse shardResponse);
    void HandleError(const TActorContext& ctx, NProto::TError error);
};

////////////////////////////////////////////////////////////////////////////////

TGetNodeAttrActor::TGetNodeAttrActor(
        TRequestInfoPtr requestInfo,
        NProto::TGetNodeAttrRequest getNodeAttrRequest,
        const TTabletMultiTransportSender& tabletSender,
        IRequestStatsPtr requestStats,
        IProfileLogPtr profileLog,
        ITraceSerializerPtr traceSerializer,
        bool disableMultiTabletForwarding,
        TDuration shardPhaseDelay)
    : RequestInfo(std::move(requestInfo))
    , GetNodeAttrRequest(std::move(getNodeAttrRequest))
    , TabletSender(tabletSender)
    , LogTag(GetNodeAttrRequest.GetFileSystemId())
    , RequestStats(std::move(requestStats))
    , ProfileLog(std::move(profileLog))
    , TraceSerializer(std::move(traceSerializer))
    , DisableMultiTabletForwarding(disableMultiTabletForwarding)
    , ShardPhaseDelay(shardPhaseDelay)
{
}

void TGetNodeAttrActor::Bootstrap(const TActorContext& ctx)
{
    GetNodeAttrInLeader(ctx);
    Become(&TThis::StateWork);
}

void TGetNodeAttrActor::GetNodeAttrInLeader(const TActorContext& ctx)
{
    FILESTORE_TRACK(
        RequestReceived_ServiceWorker,
        RequestInfo->CallContext,
        "GetNodeAttrInLeader");

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Executing GetNodeAttr in leader for %lu, %s",
        LogTag.c_str(),
        GetNodeAttrRequest.GetNodeId(),
        GetNodeAttrRequest.GetName().Quote().c_str());

    auto request = std::make_unique<TEvService::TEvGetNodeAttrRequest>();
    request->Record = GetNodeAttrRequest;
    request->CallContext = RequestInfo->CallContext;
    TraceSerializer->BuildTraceRequest(
        *request->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        request->CallContext->LWOrbit);

    TabletSender.Send<TEvService::TGetNodeAttrMethod>(
        ctx,
        std::move(request),
        0 /* cookie */,
        MaxRdmaMetadataResponseBytes);
}

void TGetNodeAttrActor::GetNodeAttrInShard(const TActorContext& ctx)
{
    FILESTORE_TRACK(
        RequestReceived_ServiceWorker,
        RequestInfo->CallContext,
        "GetNodeAttrInShard");

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Executing GetNodeAttr in shard for %lu, %s",
        LogTag.c_str(),
        GetNodeAttrRequest.GetNodeId(),
        GetNodeAttrRequest.GetName().Quote().c_str());

    auto request = std::make_unique<TEvService::TEvGetNodeAttrRequest>();
    request->Record = GetNodeAttrRequest;
    request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(false);
    request->Record.SetFileSystemId(
        LeaderResponse.GetNode().GetShardFileSystemId());
    request->Record.SetNodeId(RootNodeId);
    request->Record.SetName(LeaderResponse.GetNode().GetShardNodeName());
    request->CallContext = RequestInfo->CallContext;
    TraceSerializer->BuildTraceRequest(
        *request->Record.MutableHeaders()->MutableInternal()->MutableTrace(),
        request->CallContext->LWOrbit);

    TabletSender.Send<TEvService::TGetNodeAttrMethod>(
        ctx,
        std::move(request),
        0 /* cookie */,
        MaxRdmaMetadataResponseBytes);
}

////////////////////////////////////////////////////////////////////////////////

void TGetNodeAttrActor::HandleGetNodeAttrResponse(
    const TEvService::TEvGetNodeAttrResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        if (LeaderResponded && msg->GetError().GetCode() == E_FS_NOENT) {
            if (LeaderResponse.GetIsNodeRefLocked()) {
                LOG_INFO(
                    ctx,
                    TFileStoreComponents::SERVICE,
                    "[%s] NodeRef locked under GetNodeAttr for %lu, shard %s, "
                    "%s",
                    LogTag.c_str(),
                    GetNodeAttrRequest.GetNodeId(),
                    LeaderResponse.GetNode().GetShardFileSystemId().c_str(),
                    LeaderResponse.GetNode()
                        .GetShardNodeName()
                        .Quote()
                        .c_str());

                HandleError(ctx, MakeConcurrentModificationError());
                return;
            }

            // the node resolved by the leader is gone from the shard - either
            // the nodeRef changed between the two phases (e.g. renamed over)
            // or the node is lost, the leader tells which
            ShardError = msg->GetError();
            CheckNodeRefInLeader(ctx);
            return;
        }

        HandleError(ctx, *msg->Record.MutableError());
        return;
    }

    FILESTORE_TRACK(
        ResponseSent_ServiceWorker,
        RequestInfo->CallContext,
        LeaderResponded ? "GetNodeAttrInShard" : "GetNodeAttrInLeader");

    if (LeaderResponded) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::SERVICE,
            "GetNodeAttr succeeded in shard: %lu",
            msg->Record.GetNode().GetId());

        //
        // The client caches the NodeRef from the leader and the Node attrs
        // from the shard. The NodeRef looked up in the shard is shard-internal
        // and the shard doesn't allow caching it.
        //

        msg->Record.SetNodeRefCacheTTL(LeaderResponse.GetNodeRefCacheTTL());
        msg->Record.SetNodeRefCacheSourceId(
            LeaderResponse.GetNodeRefCacheSourceId());

        ReplyAndDie(ctx, std::move(msg->Record));
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "GetNodeAttr succeeded in leader: %s %s",
        msg->Record.GetNode().GetShardFileSystemId().c_str(),
        msg->Record.GetNode().GetShardNodeName().Quote().c_str());

    if (DisableMultiTabletForwarding
            || msg->Record.GetNode().GetShardFileSystemId().empty())
    {
        ReplyAndDie(ctx, std::move(msg->Record));
        return;
    }

    LeaderResponded = true;
    LeaderResponse = std::move(msg->Record);
    if (Y_UNLIKELY(ShardPhaseDelay)) {
        ctx.Schedule(ShardPhaseDelay, new TEvents::TEvWakeup());
        return;
    }
    GetNodeAttrInShard(ctx);
}

void TGetNodeAttrActor::HandleWakeup(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    GetNodeAttrInShard(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TGetNodeAttrActor::CheckNodeRefInLeader(const TActorContext& ctx)
{
    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Checking NodeRef in leader for %lu, %s",
        LogTag.c_str(),
        GetNodeAttrRequest.GetNodeId(),
        GetNodeAttrRequest.GetName().Quote().c_str());

    auto request = std::make_unique<TEvService::TEvGetNodeAttrRequest>();
    request->Record = GetNodeAttrRequest;
    request->CallContext = RequestInfo->CallContext;

    TabletSender.Send<TEvService::TGetNodeAttrMethod>(
        ctx,
        std::move(request),
        0 /* cookie */,
        MaxRdmaMetadataResponseBytes);

    Become(&TThis::StateCheck);
}

void TGetNodeAttrActor::HandleGetNodeAttrResponseCheck(
    const TEvService::TEvGetNodeAttrResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    bool exists = true;
    bool locked = false;
    if (HasError(msg->GetError())) {
        if (msg->GetError().GetCode() == E_FS_NOENT) {
            exists = false;
        } else {
            HandleError(ctx, *msg->Record.MutableError());
            return;
        }
    } else {
        exists = msg->Record.GetNode().GetShardNodeName() ==
                 LeaderResponse.GetNode().GetShardNodeName();
        locked = msg->Record.GetIsNodeRefLocked();
    }

    if (exists && !locked) {
        ReportNodeNotFoundInShard(
            TStringBuilder()
            << "[" << LogTag << "] Node found in leader but missing in shard "
            << LeaderResponse.GetNode().GetShardFileSystemId() << " ("
            << LeaderResponse.GetNode().GetShardNodeName().Quote() << ") for "
            << GetNodeAttrRequest.GetNodeId() << ", "
            << GetNodeAttrRequest.GetName().Quote());

        HandleError(ctx, std::move(ShardError));
        return;
    }

    // the nodeRef is being modified or has already been replaced/removed -
    // the client should retry the whole request
    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] NodeRef changed under GetNodeAttr for %lu, shard %s, %s "
        "(exists: %d, locked: %d, current: %s)",
        LogTag.c_str(),
        GetNodeAttrRequest.GetNodeId(),
        LeaderResponse.GetNode().GetShardFileSystemId().c_str(),
        LeaderResponse.GetNode().GetShardNodeName().Quote().c_str(),
        exists,
        locked,
        msg->Record.GetNode().GetShardNodeName().Quote().c_str());

    HandleError(ctx, MakeConcurrentModificationError());
}

NProto::TError TGetNodeAttrActor::MakeConcurrentModificationError() const
{
    ui32 flags = 0;
    SetProtoFlag(flags, NCloud::NProto::EF_INSTANT_RETRIABLE);
    return MakeError(
        E_REJECTED,
        TStringBuilder()
            << "concurrent directory modifications for node "
            << GetNodeAttrRequest.GetNodeId(),
        flags);
}

////////////////////////////////////////////////////////////////////////////////

void TGetNodeAttrActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    HandleError(ctx, MakeError(E_REJECTED, "request cancelled"));
}

////////////////////////////////////////////////////////////////////////////////

void TGetNodeAttrActor::ReplyAndDie(
    const TActorContext& ctx,
    NProto::TGetNodeAttrResponse shardResponse)
{
    auto response = std::make_unique<TEvService::TEvGetNodeAttrResponse>();
    response->Record = std::move(shardResponse);

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

void TGetNodeAttrActor::HandleError(
    const TActorContext& ctx,
    NProto::TError error)
{
    FILESTORE_TRACK(
        ResponseSent_ServiceWorker,
        RequestInfo->CallContext,
        LeaderResponded ? "GetNodeAttrInShard" : "GetNodeAttrInLeader");

    auto response = std::make_unique<TEvService::TEvGetNodeAttrResponse>(
        std::move(error));
    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TGetNodeAttrActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvents::TEvWakeup, HandleWakeup);

        HFunc(
            TEvService::TEvGetNodeAttrResponse,
            HandleGetNodeAttrResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::SERVICE_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

STFUNC(TGetNodeAttrActor::StateCheck)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvService::TEvGetNodeAttrResponse,
            HandleGetNodeAttrResponseCheck);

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

void TStorageServiceActor::HandleGetNodeAttr(
    const TEvService::TEvGetNodeAttrRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    auto* session =
        GetAndValidateSession<TEvService::TGetNodeAttrMethod>(ctx, ev);
    if (!session) {
        return;
    }

    if (TryHandleControlNamespaceGetNodeAttr(ctx, ev, session)) {
        return;
    }

    if (msg->Record.GetName().empty()) {
        // GetNodeAttr by NodeId can be handled directly by the shard
        ForwardRequestToShard<TEvService::TGetNodeAttrMethod>(
            ctx,
            ev,
            false /* forceBehaveAsShard */,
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
            TEvService::TGetNodeAttrMethod::Name,
            msg->CallContext->RequestId,
            filestore,
            shardNo);
        if (HasError(error)) {
            auto response =
                std::make_unique<TEvService::TEvGetNodeAttrResponse>(
                    std::move(error));
            return NCloud::Reply(ctx, *ev, std::move(response));
        }
        msg->Record.SetFileSystemId(shardId);
    }

    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        session->MediaKind,
        session->RequestStats,
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);
    inflight->AccessProfileLogRequest().SetClientId(session->ClientId);

    auto requestInfo = CreateRequestInfo(SelfId(), cookie, msg->CallContext);

    const bool disableMultiTabletForwarding =
      msg->Record.GetHeaders().GetDisableMultiTabletForwarding();
    auto actor = std::make_unique<TGetNodeAttrActor>(
        std::move(requestInfo),
        std::move(msg->Record),
        TabletSender,
        session->RequestStats,
        ProfileLog,
        TraceSerializer,
        disableMultiTabletForwarding,
        StorageConfig->GetArtificialShardPhaseDelay());

    NCloud::Register(ctx, std::move(actor));
}

}   // namespace NCloud::NFileStore::NStorage
