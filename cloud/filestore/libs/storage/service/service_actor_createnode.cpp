#include "service_actor.h"

#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/tablet/model/verify.h>

#include <util/generic/guid.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

/**
 * @brief This actor is used only for creating hard links in multi-tablet mode.
 * First it creates a hardlink in the shard, then it creates a nodeRef in the
 * leader, pointing to the hardlink in the shard.
 */
class TLinkActor final: public TActorBootstrapped<TLinkActor>
{
private:
    // Original request
    const TRequestInfoPtr RequestInfo;
    NProto::TCreateNodeRequest CreateNodeRequest;
    const TString ShardId;
    const TString ShardNodeName;

    // Filesystem-specific params
    const TString LogTag;

    // Response data
    bool ShardResponded = false;

    // Leader's rejection, stashed while UndoShardLink runs
    NProto::TError LeaderError;

    // Stats for reporting
    IProfileLogPtr ProfileLog;

public:
    TLinkActor(
        TRequestInfoPtr requestInfo,
        NProto::TCreateNodeRequest createNodeRequest,
        TString shardId,
        TString logTag,
        IProfileLogPtr profileLog);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void CreateNodeInShard(const TActorContext& ctx);

    void HandleCreateResponse(
        const TEvService::TEvCreateNodeResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleLeaderResponse(
        const TEvService::TEvCreateNodeResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleShardResponse(
        const TEvService::TEvCreateNodeResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        NProto::TCreateNodeResponse shardResponse);

    void HandleError(const TActorContext& ctx, NProto::TError error);

    void UndoShardLink(const TActorContext& ctx);

    void HandleUndoShardLinkResponse(
        const TEvService::TEvUnlinkNodeResponse::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TLinkActor::TLinkActor(
        TRequestInfoPtr requestInfo,
        NProto::TCreateNodeRequest createNodeRequest,
        TString shardId,
        TString logTag,
        IProfileLogPtr profileLog)
    : RequestInfo(std::move(requestInfo))
    , CreateNodeRequest(std::move(createNodeRequest))
    , ShardId(std::move(shardId))
    , ShardNodeName(CreateGuidAsString())
    , LogTag(std::move(logTag))
    , ProfileLog(std::move(profileLog))
{}

void TLinkActor::Bootstrap(const TActorContext& ctx)
{
    CreateNodeInShard(ctx);
    Become(&TThis::StateWork);
}

void TLinkActor::CreateNodeInShard(const TActorContext& ctx)
{
    auto request = std::make_unique<TEvService::TEvCreateNodeRequest>();

    request->Record.CopyFrom(CreateNodeRequest);
    // hard links should be located at the root node of the shard
    request->Record.SetFileSystemId(ShardId);
    request->Record.SetNodeId(RootNodeId);
    // Explicitly pick the shard name to reuse afterwards in the leader
    request->Record.SetName(ShardNodeName);

    // The `CreateNodeInShard` is sent to the shard, and thus there is no need
    // to consider this shard as a standalone filesystem
    request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(false);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Creating node in shard for %lu, %s",
        LogTag.c_str(),
        CreateNodeRequest.GetLink().GetTargetNode(),
        ShardId.c_str());

    ctx.Send(MakeIndexTabletProxyServiceId(), request.release());
}

void TLinkActor::HandleShardResponse(
    const TEvService::TEvCreateNodeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        LOG_ERROR(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Error creating link in shard for %lu, with error %s",
            LogTag.c_str(),
            CreateNodeRequest.GetLink().GetTargetNode(),
            FormatError(msg->GetError()).Quote().c_str());

        HandleError(ctx, msg->GetError());
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Link created in shard %s with nodeId %s",
        LogTag.c_str(),
        ShardId.c_str(),
        msg->Record.GetNode().DebugString().Quote().c_str());

    auto request = std::make_unique<TEvService::TEvCreateNodeRequest>();
    // By setting the shard filesystem id, we let the filesystem know that we
    // should not verify the target node existence and just create a nodeRef
    CreateNodeRequest.SetShardFileSystemId(ShardId);
    CreateNodeRequest.MutableLink()->SetTargetNode(
        msg->Record.GetNode().GetId());
    CreateNodeRequest.MutableLink()->SetShardNodeName(ShardNodeName);
    // Carry the shard node attrs so the leader can write a complete DupCache
    // entry (non-zero Id). Without this the leader stores a zero-id entry and
    // returns E_REJECTED on any retry of the same requestId.
    // TODO(#2667): remove once TLinkActor has a proper retry mechanism.
    auto shardResponse = std::move(msg->Record);
    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Creating nodeRef in leader for %s, %lu",
        LogTag.c_str(),
        shardResponse.ShortDebugString().Quote().c_str(),
        CreateNodeRequest.GetLink().GetTargetNode());

    CreateNodeRequest.MutableShardNodeAttr()->Swap(shardResponse.MutableNode());

    request->Record.CopyFrom(CreateNodeRequest);

    ctx.Send(MakeIndexTabletProxyServiceId(), request.release());

    // TODO(#2667): add proper mechanism for handling dangling links for the
    // cases, when the hardlink has been created in the shard, but the
    // nodeRef creation in the leader was not completed or failed
}

void TLinkActor::HandleLeaderResponse(
    const TEvService::TEvCreateNodeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        LOG_ERROR(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Error creating nodeRef in leader for %lu, with error %s",
            LogTag.c_str(),
            CreateNodeRequest.GetLink().GetTargetNode(),
            FormatError(msg->GetError()).Quote().c_str());

        if (GetErrorKind(msg->GetError()) == EErrorKind::ErrorRetriable) {
            // a retriable error here is ambiguous - the leader's CreateNode
            // may have actually committed. Undoing in that would create a
            // hanging link
            HandleError(ctx, msg->GetError());
            return;
        }

        LeaderError = msg->GetError();
        UndoShardLink(ctx);
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] NodeRef created in leader for %lu",
        LogTag.c_str(),
        msg->Record.GetNode().GetId());

    ReplyAndDie(ctx, std::move(msg->Record));
}

void TLinkActor::HandleCreateResponse(
    const TEvService::TEvCreateNodeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (!ShardResponded) {
        ShardResponded = true;
        HandleShardResponse(ev, ctx);
    } else {
        HandleLeaderResponse(ev, ctx);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TLinkActor::UndoShardLink(const TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Undoing shard link in %s, %s after leader rejection",
        LogTag.c_str(),
        ShardId.c_str(),
        ShardNodeName.c_str());

    auto request = std::make_unique<TEvService::TEvUnlinkNodeRequest>();
    request->Record.MutableHeaders()->CopyFrom(CreateNodeRequest.GetHeaders());
    request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(false);
    request->Record.SetFileSystemId(ShardId);
    request->Record.SetNodeId(RootNodeId);
    request->Record.SetName(ShardNodeName);

    ctx.Send(MakeIndexTabletProxyServiceId(), request.release());
}

void TLinkActor::HandleUndoShardLinkResponse(
    const TEvService::TEvUnlinkNodeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        if (GetErrorKind(msg->GetError()) == EErrorKind::ErrorRetriable) {
            LOG_WARN(
                ctx,
                TFileStoreComponents::SERVICE,
                "[%s] Failed to undo shard link in %s, %s with error %s,"
                " retrying",
                LogTag.c_str(),
                ShardId.c_str(),
                ShardNodeName.c_str(),
                FormatError(msg->GetError()).Quote().c_str());

            UndoShardLink(ctx);
            return;
        }

        if (msg->GetError().GetCode() == E_FS_NOENT) {
            LOG_INFO(
                ctx,
                TFileStoreComponents::SERVICE,
                "[%s] Shard link in %s, %s already gone",
                LogTag.c_str(),
                ShardId.c_str(),
                ShardNodeName.c_str());
        } else {
            ReportHardLinkUndoFailed(
                TStringBuilder()
                << "shard " << ShardId << ", node " << ShardNodeName << ": "
                << FormatError(msg->GetError()));
        }
    }

    HandleError(ctx, LeaderError);
}

////////////////////////////////////////////////////////////////////////////////

void TLinkActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    HandleError(ctx, MakeError(E_REJECTED, "request cancelled"));
}

////////////////////////////////////////////////////////////////////////////////

void TLinkActor::ReplyAndDie(
    const TActorContext& ctx,
    NProto::TCreateNodeResponse shardResponse)
{
    auto response = std::make_unique<TEvService::TEvCreateNodeResponse>();
    response->Record = std::move(shardResponse);

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

void TLinkActor::HandleError(const TActorContext& ctx, NProto::TError error)
{
    auto response =
        std::make_unique<TEvService::TEvCreateNodeResponse>(std::move(error));

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TLinkActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvService::TEvCreateNodeResponse, HandleCreateResponse);
        HFunc(TEvService::TEvUnlinkNodeResponse, HandleUndoShardLinkResponse);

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

void TStorageServiceActor::HandleCreateNode(
    const TEvService::TEvCreateNodeRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto* session =
        GetAndValidateSession<TEvService::TCreateNodeMethod>(ctx, ev);
    if (!session) {
        return;
    }

    msg->Record.SetGuestPosixAclEnabled(
        session->FileStore.GetFeatures().GetGuestPosixAclEnabled());
    msg->Record.ClearParentDefaultAcl();
    msg->Record.ClearChildAccessAcl();

    if (TryHandleControlNamespaceCreateNode(ctx, ev, session)) {
        return;
    }

    const auto& sessionId = GetSessionId(msg->Record);
    const ui64 seqNo = GetSessionSeqNo(msg->Record);

    const NProto::TFileStore& filestore = session->FileStore;

    // A request which had to wait for the session in a shard is handled anew
    // (see EnsureShardSession). If it creates a parentless file, it keeps the
    // shard which has been selected for it: the request is already addressed
    // to this shard. Selecting once again would send it to the next shard,
    // which may not have the session either.
    const bool parentlessFileShardSelected =
        filestore.GetFeatures().GetLazyShardSessionsEnabled() &&
        msg->Record.GetFileSystemId() != filestore.GetFileSystemId();

    auto& headers = *msg->Record.MutableHeaders();
    headers.SetBehaveAsDirectoryTablet(
        filestore.GetFeatures().GetDirectoryCreationInShardsEnabled());
    if (const ui32 shardNo =
            ExtractShardNoSafe(filestore, msg->Record.GetNodeId()))
    {
        // parent directory is managed by a shard
        TString shardId;
        if (!SelectShard<TEvService::TCreateNodeMethod>(
                ctx,
                ev,
                *session,
                headers.GetDisableMultiTabletForwarding(),
                shardNo,
                &shardId))
        {
            return;
        }
        msg->Record.SetFileSystemId(shardId);
    }

    if (filestore.GetFeatures().GetParentlessFilesOnly()) {
        if (msg->Record.HasFile()) {
            // If the filestore supports parentless files, we should create a
            // file without a parent directory. Meaning that the file should be
            // created directly in one of the shards if the filestore is
            // sharded.
            const TString shardId = parentlessFileShardSelected
                ? msg->Record.GetFileSystemId()
                : session->SelectShard();
            if (shardId && !parentlessFileShardSelected) {
                msg->Record.SetFileSystemId(shardId);
                msg->Record.SetNodeId(RootNodeId);

                msg->Record.SetName(CreateGuidAsString());
                msg->Record.ClearShardFileSystemId();
            }
            if (!EnsureShardSession<TEvService::TCreateNodeMethod>(
                    ctx,
                    ev,
                    *session,
                    seqNo,
                    shardId))
            {
                return;
            }
            LOG_DEBUG(
                ctx,
                TFileStoreComponents::SERVICE,
                "Creating parentless file %s in filestore %s",
                msg->Record.GetName().c_str(),
                msg->Record.GetFileSystemId().c_str());
        } else {
            return NCloud::Reply(
                ctx,
                *ev,
                std::make_unique<TEvService::TEvCreateNodeResponse>(
                    ErrorNotSupported(
                        "Parentless filestore only supports creating files")));
        }
    } else if (msg->Record.HasLink()) {
        const ui32 shardNo = ExtractShardNoSafe(
            filestore,
            msg->Record.GetLink().GetTargetNode());

        auto [shardId, error] = SelectShard(
            ctx,
            sessionId,
            seqNo,
            headers.GetDisableMultiTabletForwarding(),
            TEvService::TCreateNodeMethod::Name,
            msg->CallContext->RequestId,
            filestore,
            shardNo);
        if (HasError(error)) {
            auto response = std::make_unique<TEvService::TEvCreateNodeResponse>(
                std::move(error));
            return NCloud::Reply(ctx, *ev, std::move(response));
        }
        if (!shardId &&
            ExtractShardNoSafe(filestore, msg->Record.GetNodeId()) != 0)
        {
            // TODO(#5826): remove this check and support hard links from shards
            // directories to main filesystem
            HardLinkFromShardDirToMainTabletNodeCount->Inc();
            LOG_INFO(
                ctx,
                TFileStoreComponents::SERVICE,
                "%s Rejecting hard link from shard directory to main "
                "filesystem node: parent %lu, name %s, target %lu",
                LogTag(
                    msg->Record.GetFileSystemId(),
                    session->ClientId,
                    sessionId,
                    seqNo).c_str(),
                msg->Record.GetNodeId(),
                msg->Record.GetName().Quote().c_str(),
                msg->Record.GetLink().GetTargetNode());

            auto [cookie, inflight] = CreateInFlightRequest(
                TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
                session->MediaKind,
                session->RequestStats,
                ctx.Now());

            InitProfileLogRequestInfo(
                inflight->AccessProfileLogRequest(),
                msg->Record);
            inflight->AccessProfileLogRequest().SetClientId(session->ClientId);

            auto response = std::make_unique<TEvService::TEvCreateNodeResponse>(
                ErrorNotSupported(
                    "hard links from shard directories to main filesystem nodes"
                    " are not supported"));
            ctx.Send(SelfId(), response.release(), 0, cookie);
            return;
        }
        if (shardId) {
            // If the target node is located on a shard, start a worker actor
            // to separately increment the link count in the shard and insert
            // the node in the leader.

            auto [cookie, inflight] = CreateInFlightRequest(
                TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
                session->MediaKind,
                session->RequestStats,
                ctx.Now());

            InitProfileLogRequestInfo(
                inflight->AccessProfileLogRequest(),
                msg->Record);
            inflight->AccessProfileLogRequest().SetClientId(session->ClientId);
            // the request to the shard of the target node doesn't use the
            // session
            inflight->SetTarget(
                session->SessionId,
                msg->Record.GetFileSystemId());

            auto requestInfo =
                CreateRequestInfo(SelfId(), cookie, msg->CallContext);

            auto actor = std::make_unique<TLinkActor>(
                std::move(requestInfo),
                std::move(msg->Record),
                shardId,
                filestore.GetFileSystemId(),
                ProfileLog);

            NCloud::Register(ctx, std::move(actor));

            return;
        }
    }

    ForwardRequest<TEvService::TCreateNodeMethod>(ctx, ev);
}

}   // namespace NCloud::NFileStore::NStorage
