#include "tablet_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateRequest(const NProto::TUnlinkNodeRequest& request)
{
    if (request.GetNodeId() == InvalidNodeId) {
        return ErrorInvalidArgument();
    }

    if (auto error = ValidateNodeName(request.GetName()); HasError(error)) {
        return error;
    }

    return {};
}

NProto::TError ValidateRequestOnlyNodeId(
    const NProto::TUnlinkNodeRequest& request)
{
    if (request.GetNodeId() == InvalidNodeId) {
        return ErrorInvalidArgument();
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TUnlinkNodeInShardActor final
    : public TActorBootstrapped<TUnlinkNodeInShardActor>
{
private:
    const TString LogTag;
    TRequestInfoPtr RequestInfo;
    const TActorId ParentId;
    const NProtoPrivate::TUnlinkNodeInShardRequest Request;
    NProto::TProfileLogRequestInfo ProfileLogRequest;
    const ui64 RequestId;
    const ui64 OpLogEntryId;
    TUnlinkNodeInShardResult Result;

public:
    TUnlinkNodeInShardActor(
        TString logTag,
        TRequestInfoPtr requestInfo,
        const TActorId& parentId,
        NProtoPrivate::TUnlinkNodeInShardRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        ui64 requestId,
        ui64 opLogEntryId,
        TUnlinkNodeInShardResult result);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void SendRequest(const TActorContext& ctx);

    void HandleUnlinkNodeResponse(
        const TEvService::TEvUnlinkNodeResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx, NProto::TError error);
};

////////////////////////////////////////////////////////////////////////////////

TUnlinkNodeInShardActor::TUnlinkNodeInShardActor(
        TString logTag,
        TRequestInfoPtr requestInfo,
        const TActorId& parentId,
        NProtoPrivate::TUnlinkNodeInShardRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        ui64 requestId,
        ui64 opLogEntryId,
        TUnlinkNodeInShardResult result)
    : LogTag(std::move(logTag))
    , RequestInfo(std::move(requestInfo))
    , ParentId(parentId)
    , Request(std::move(request))
    , ProfileLogRequest(std::move(profileLogRequest))
    , RequestId(requestId)
    , OpLogEntryId(opLogEntryId)
    , Result(std::move(result))
{}

void TUnlinkNodeInShardActor::Bootstrap(const TActorContext& ctx)
{
    SendRequest(ctx);
    Become(&TThis::StateWork);
}

void TUnlinkNodeInShardActor::SendRequest(const TActorContext& ctx)
{
    auto request = std::make_unique<TEvService::TEvUnlinkNodeRequest>();
    request->Record.MutableHeaders()->CopyFrom(Request.GetHeaders());
    request->Record.SetFileSystemId(Request.GetFileSystemId());
    request->Record.SetNodeId(Request.GetNodeId());
    request->Record.SetName(Request.GetName());
    request->Record.SetUnlinkDirectory(Request.GetUnlinkDirectory());

    request->Record.MutableHeaders()->SetBehaveAsDirectoryTablet(false);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending UnlinkNodeRequest to shard %s, %s",
        LogTag.c_str(),
        Request.GetFileSystemId().c_str(),
        Request.GetName().c_str());

    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release());
}

void TUnlinkNodeInShardActor::HandleUnlinkNodeResponse(
    const TEvService::TEvUnlinkNodeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (msg->GetError().GetCode() == E_FS_NOENT) {
        // NOENT can arrive after a successful operation is retried, it's ok
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Shard node unlinking for %s, %s returned ENOENT %s",
            LogTag.c_str(),
            Request.GetFileSystemId().c_str(),
            Request.GetName().c_str(),
            FormatError(msg->GetError()).Quote().c_str());

        msg->Record.ClearError();
    }

    if (HasError(msg->GetError())) {
        if (GetErrorKind(msg->GetError()) == EErrorKind::ErrorRetriable) {
            LOG_WARN(
                ctx,
                TFileStoreComponents::TABLET_WORKER,
                "%s Shard node unlinking failed for %s, %s with error %s"
                ", retrying",
                LogTag.c_str(),
                Request.GetFileSystemId().c_str(),
                Request.GetName().c_str(),
                FormatError(msg->GetError()).Quote().c_str());

            SendRequest(ctx);
            return;
        }

        const auto message = Sprintf(
            "%s Shard node unlinking failed for %s, %s with error %s"
            ", will not retry",
            LogTag.c_str(),
            Request.GetFileSystemId().c_str(),
            Request.GetName().c_str(),
            FormatError(msg->GetError()).Quote().c_str());

        const ui32 code = msg->GetError().GetCode();
        if (Request.GetShouldUnlockUponCompletion() && (code == E_FS_NOTEMPTY
            || Request.GetUnlinkDirectory() && code == E_FS_NOTDIR
            || !Request.GetUnlinkDirectory() && code == E_FS_ISDIR))
        {
            //
            // These errors may happen during normal operation.
            //

            LOG_INFO(
                ctx,
                TFileStoreComponents::TABLET_WORKER,
                message.c_str());
        } else {
            //
            // Other non-retriable errors are not expected.
            //

            LOG_ERROR(
                ctx,
                TFileStoreComponents::TABLET_WORKER,
                message.c_str());
            ReportReceivedNodeOpErrorFromShard(message);
        }

        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Shard node unlinked for %s, %s",
        LogTag.c_str(),
        Request.GetFileSystemId().c_str(),
        Request.GetName().c_str());

    if (auto* x = std::get_if<NProto::TUnlinkNodeResponse>(&Result)) {
        x->SetRemovedNodeSize(msg->Record.GetRemovedNodeSize());
    }

    ReplyAndDie(ctx, {});
}

void TUnlinkNodeInShardActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    ReplyAndDie(ctx, MakeError(E_REJECTED, "tablet is shutting down"));
}

void TUnlinkNodeInShardActor::ReplyAndDie(
    const TActorContext& ctx,
    NProto::TError error)
{
    if (HasError(error)) {
        if (auto* x = std::get_if<NProto::TRenameNodeResponse>(&Result)) {
            *x->MutableError() = std::move(error);
        } else if (auto* x = std::get_if<
                NProtoPrivate::TRenameNodeInDestinationResponse>(&Result))
        {
            *x->MutableError() = std::move(error);
        } else if (auto* x = std::get_if<NProto::TUnlinkNodeResponse>(&Result)) {
            *x->MutableError() = std::move(error);
        } else {
            TABLET_VERIFY_C(
                0,
                TStringBuilder() << "bad variant index: " << Result.index());
        }
    }

    using TResponse = TEvIndexTabletPrivate::TEvNodeUnlinkedInShard;
    ctx.Send(
        ParentId,
        std::make_unique<TResponse>(
            std::move(RequestInfo),
            Request.GetHeaders().GetSessionId(),
            RequestId,
            OpLogEntryId,
            std::move(Result),
            std::move(ProfileLogRequest),
            Request.GetShouldUnlockUponCompletion(),
            Request.GetOriginalRequest()));

    Die(ctx);
}

STFUNC(TUnlinkNodeInShardActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvService::TEvUnlinkNodeResponse, HandleUnlinkNodeResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleUnlinkNode(
    const TEvService::TEvUnlinkNodeRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    const TNodeRefKey key{msg->Record.GetNodeId(), msg->Record.GetName()};

    if (auto error = IsDataOperationAllowed(); HasError(error)) {
        NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<TEvService::TEvUnlinkNodeResponse>(
                std::move(error)));

        return;
    }

    const bool behaveAsShard = BehaveAsShard(msg->Record.GetHeaders());

    NProto::TProfileLogRequestInfo profileLogRequest;
    InitTabletProfileLogRequestInfo(
        profileLogRequest,
        EFileStoreRequest::UnlinkNode,
        msg->Record,
        ctx.Now(),
        behaveAsShard);

    auto onReply = [&](const NProto::TError& error)
    {
        // If a replayed request finishes before acquiring the node reference
        // lock, there is no unlock to wake the next waiter, so resend the next
        // waiter here
        ResendNextNodeRefWaiter(ctx, key);
        FinalizeProfileLogRequestInfo(
            std::move(profileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            error,
            ProfileLog);
    };

    bool profileRequestStarted = false;

    // DupCache isn't needed for Create/UnlinkNode requests in shards
    if (!behaveAsShard) {
        auto* session = AcceptRequest<TEvService::TUnlinkNodeMethod>(
            ev,
            ctx,
            Config->GetParentlessFilesOnly() ? ValidateRequestOnlyNodeId
                                             : ValidateRequest);
        if (!session) {
            // AcceptRequest sends the error reply internally, so we finalize
            // the profile log entry without the error.
            onReply({});
            return;
        }

        profileRequestStarted = true;

        const auto requestId = GetRequestId(msg->Record);
        if (const auto* e = session->LookupDupEntry(requestId)) {
            auto response =
                std::make_unique<TEvService::TEvUnlinkNodeResponse>();
            if (GetDupCacheEntry(e, response->Record)) {
                NCloud::Reply(ctx, *ev, std::move(response));
                onReply(MakeError(S_ALREADY));
                return;
            }

            session->DropDupEntry(requestId);
        }
    }

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    if (!TryLockNodeRef(key)) {
        if (!EnqueueNodeRefWaiter(key, ev, requestInfo)) {
            auto error = MakeError(
                E_REJECTED,
                TStringBuilder() << "node ref " << msg->Record.GetNodeId()
                                 << " " << msg->Record.GetName()
                                 << " is locked for UnlinkNode");
            auto response =
                std::make_unique<TEvService::TEvUnlinkNodeResponse>(error);
            NCloud::Reply(ctx, *ev, std::move(response));
            onReply(error);
            return;
        }

        if (profileRequestStarted) {
            // AcceptRequest will start accounting again when this is resent.
            auto response =
                std::make_unique<TEvService::TEvUnlinkNodeResponse>(MakeError(
                    E_TRY_AGAIN,
                    TStringBuilder()
                        << "UnlinkNode queued until the lock on node ref "
                        << msg->Record.GetNodeId() << "/"
                        << msg->Record.GetName() << " is released."));
            CompleteResponse<TEvService::TUnlinkNodeMethod>(
                response->Record,
                msg->CallContext,
                ctx);
        }

        AddInFlightRequest<TEvService::TUnlinkNodeMethod>(*requestInfo);

        return;
    }

    AddInFlightRequest<TEvService::TUnlinkNodeMethod>(*requestInfo);

    ExecuteTx<TUnlinkNode>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Record),
        std::move(profileLogRequest));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_UnlinkNode(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TUnlinkNode& args)
{
    Y_UNUSED(ctx);

    if (!BehaveAsShard(args.Request.GetHeaders())) {
        FILESTORE_VALIDATE_DUPTX_SESSION(UnlinkNode, args);
    }

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    args.CommitId = GetCurrentCommitId();

    // validate parent node exists
    if (!ReadNode(*db, args.ParentNodeId, args.CommitId, args.ParentNode)) {
        return false;   // not ready
    }

    if (!args.ParentNode) {
        args.Error = ErrorInvalidParent(args.ParentNodeId);
        return true;
    }

    // TODO: AccessCheck

    ui64 childNodeId = InvalidNodeId;
    // if parentless mode is enabled, we will not find the target node in
    // the parent node, so we will not read the child ref
    if (!Config->GetParentlessFilesOnly()) {
        // validate target node exists
        if (!ReadNodeRef(
                *db,
                args.ParentNodeId,
                args.CommitId,
                args.Name,
                args.ChildRef))
        {
            return false;   // not ready
        }

        if (!args.ChildRef) {
            args.Error = ErrorInvalidTarget(args.ParentNodeId, args.Name);
            return true;
        }
        childNodeId = args.ChildRef->ChildNodeId;
    } else {
        // In a parentless mode we can unlink a node by its ID passed in the
        // ParentNodeId field of the request.
        childNodeId = args.ParentNodeId;
    }

    if (!ReadNode(*db, childNodeId, args.CommitId, args.ChildNode)) {
        return false;   // not ready
    }

    if (args.ChildRef && args.ChildRef->IsExternal()) {
        return true;
    }

    // TODO: AccessCheck

    if (!args.ChildNode) {
        auto message = ReportChildNodeIsNull(TStringBuilder()
            << "UnlinkNode: " << args.Request.ShortDebugString());
        args.Error = MakeError(E_INVALID_STATE, std::move(message));
        return true;
    }

    if (args.ChildNode->Attrs.GetType() == NProto::E_DIRECTORY_NODE) {
        TVector<INodeIndexTabletDatabase::TNodeRef> refs;
        // 1 entry is enough to prevent deletion
        if (!ReadNodeRefs(*db, childNodeId, args.CommitId, {}, refs, 1)) {
            return false;
        }

        if (!refs.empty()) {
            // cannot unlink non empty directory
            args.Error = ErrorIsNotEmpty(args.ChildNode->NodeId);
            return true;
        }

        if (!args.Request.GetUnlinkDirectory()) {
            // should explicitly unlink directory node
            args.Error = ErrorIsDirectory(args.ChildNode->NodeId);
            return true;
        }
    } else if (args.Request.GetUnlinkDirectory()) {
        args.Error = ErrorIsNotDirectory(args.ChildNode->NodeId);
        return true;
    }

    return true;
}

void TIndexTabletActor::ExecuteTx_UnlinkNode(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TUnlinkNode& args)
{
    FILESTORE_VALIDATE_TX_ERROR(UnlinkNode, args);

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    args.CommitId = GenerateCommitId();
    if (args.CommitId == InvalidCommitId) {
        args.OnCommitIdOverflow();
        return;
    }

    if (args.ChildRef && args.ChildRef->IsExternal()) {
        // This external node can refer both to a file and a directory. In case
        // of a file the request is not supposed to fail: we can unlink the node
        // in the leader and then unlink the external node in the shard.
        //
        // In case of a directory we can't unlink the node in the leader if it's
        // not empty. So a different approach is used here: this nodeRef is not
        // unlocked and not removed until the confirmation from the shard is
        // received that the node is unlinked.

        if (!GetFileSystem().GetDirectoryCreationInShardsEnabled()) {
            UnlinkExternalNode(
                *db,
                args.FileSystemEvents,
                args.ParentNodeId,
                args.Name,
                args.ChildRef->ShardId,
                args.ChildRef->ShardNodeName,
                args.ChildRef->MinCommitId,
                args.CommitId);

            auto parent = CopyAttrs(args.ParentNode->Attrs, E_CM_CMTIME);
            UpdateNode(
                *db,
                args.FileSystemEvents,
                args.ParentNode->NodeId,
                args.ParentNode->MinCommitId,
                args.CommitId,
                parent,
                args.ParentNode->Attrs);
        }

        // OpLogEntryId doesn't have to be a CommitId - it's just convenient to
        // use CommitId here in order not to generate some other unique ui64
        args.OpLogEntry.SetEntryId(args.CommitId);
        auto* shardRequest = args.OpLogEntry.MutableUnlinkNodeInShardRequest();
        shardRequest->MutableHeaders()->CopyFrom(args.Request.GetHeaders());
        shardRequest->SetFileSystemId(args.ChildRef->ShardId);
        shardRequest->SetNodeId(RootNodeId);
        shardRequest->SetName(args.ChildRef->ShardNodeName);
        shardRequest->SetUnlinkDirectory(args.Request.GetUnlinkDirectory());
        shardRequest->MutableOriginalRequest()->CopyFrom(args.Request);
        shardRequest->SetShouldUnlockUponCompletion(
            GetFileSystem().GetDirectoryCreationInShardsEnabled());
        const bool serialized = args.ProfileLogRequest.SerializeToString(
            args.OpLogEntry.MutableProfileLogRequest());
        if (!serialized) {
            ReportBrokenProfileLogRequest(TStringBuilder()
                << "Written OpLogEntry: "
                << args.OpLogEntry.ShortUtf8DebugString().Quote());
        }

        WriteOpLogEntry(*db, args.OpLogEntry);
    } else {
        const bool deferDestruction =
            ShouldDeferNodeDestruction(ctx, *args.ChildNode, "UnlinkNode");
        const bool removesNode =
            UnlinkDestroysNode(*args.ChildNode) && !deferDestruction;

        auto e = UnlinkNode(
            *db,
            args.FileSystemEvents,
            args.ParentNodeId,
            args.Name,
            *args.ChildNode,
            args.ChildNode->MinCommitId,
            args.CommitId,
            /* removeNodeRef */ !Config->GetParentlessFilesOnly(),
            deferDestruction);

        if (HasError(e)) {
            args.Error = std::move(e);
            return;
        }

        if (removesNode) {
            args.RemovedNodeSize = args.ChildNode->Attrs.GetSize();
        }

        // in parentless mode ParentNode is the unlinked node itself
        if (!Config->GetParentlessFilesOnly()) {
            auto parent = CopyAttrs(args.ParentNode->Attrs, E_CM_CMTIME);
            UpdateNode(
                *db,
                args.FileSystemEvents,
                args.ParentNode->NodeId,
                args.ParentNode->MinCommitId,
                args.CommitId,
                parent,
                args.ParentNode->Attrs);
        }
    }

    if (!BehaveAsShard(args.Request.GetHeaders())) {
        auto* session = FindSession(args.SessionId);
        if (!session) {
            auto message = ReportSessionNotFoundInTx(TStringBuilder()
                << "UnlinkNode: " << args.Request.ShortDebugString());
            args.Error = MakeError(E_INVALID_STATE, std::move(message));
            return;
        }

        AddDupCacheEntry(
            *db,
            session,
            args.RequestId,
            NProto::TUnlinkNodeResponse{},
            Config->GetDupCacheEntryCount());
    }
}

void TIndexTabletActor::CompleteTx_UnlinkNode(
    const TActorContext& ctx,
    TTxIndexTablet::TUnlinkNode& args)
{
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s[%s] UnlinkNode completed (%s)",
        LogTag.c_str(),
        args.SessionId.c_str(),
        FormatError(args.Error).c_str());

    if (args.ParentNodeId != InvalidNodeId) {
        InvalidateReadAheadCache(args.ParentNodeId);
    }
    if (args.ChildNode && args.ChildNode->NodeId != InvalidNodeId) {
        InvalidateReadAheadCache(args.ChildNode->NodeId);
    }

    if (!HasError(args.Error) && !args.ChildRef &&
        !Config->GetParentlessFilesOnly())
    {
        auto message = ReportChildRefIsNull(TStringBuilder()
            << "UnlinkNode: " << args.Request.ShortDebugString());
        args.Error = MakeError(E_INVALID_STATE, std::move(message));
    }

    // If the node is external and creation of directories in shards is enabled
    // for this filesystem and the request is to be forwarded to the shard, then
    // the nodeRef is not unlocked here as it is possible that the shard will
    // reject the request. In this case the nodeRef will be unlocked afterwards.
    if (HasError(args.Error) ||
        !(args.OpLogEntry.HasUnlinkNodeInShardRequest() &&
          args.OpLogEntry.GetUnlinkNodeInShardRequest()
              .GetShouldUnlockUponCompletion()))
    {
        UnlockNodeRef(ctx, {args.ParentNodeId, args.Name});
    }

    if (!HasError(args.Error)) {
        if (args.ChildRef && args.ChildRef->IsExternal()) {
            LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
                "%s Unlinking node in shard upon UnlinkNode: %s, %s",
                LogTag.c_str(),
                args.ChildRef->ShardId.c_str(),
                args.ChildRef->ShardNodeName.c_str());

            RegisterUnlinkNodeInShardActor(
                ctx,
                args.RequestInfo,
                args.OpLogEntry.GetUnlinkNodeInShardRequest(),
                std::move(args.ProfileLogRequest),
                args.RequestId,
                args.OpLogEntry.GetEntryId(),
                {});

            return;
        }

        if (!BehaveAsShard(args.Request.GetHeaders())) {
            CommitDupCacheEntry(args.SessionId, args.RequestId);
        }
    }

    RemoveInFlightRequest(*args.RequestInfo);
    EnqueueBlobIndexOpIfNeeded(ctx);

    auto& requestMetrics = args.ProfileLogRequest.GetBehaveAsShard()
        ? Metrics->UnlinkNodeInShard : Metrics->UnlinkNode;
    requestMetrics.Update(
        1,
        args.RemovedNodeSize,
        ctx.Now() - args.RequestInfo->StartedTs);

    auto response =
        std::make_unique<TEvService::TEvUnlinkNodeResponse>(args.Error);
    response->Record.SetRemovedNodeSize(args.RemovedNodeSize);
    CompleteResponse<TEvService::TUnlinkNodeMethod>(
        response->Record,
        args.RequestInfo->CallContext,
        ctx);

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));

    FinalizeProfileLogRequestInfo(
        std::move(args.ProfileLogRequest),
        ctx.Now(),
        GetFileSystemId(),
        args.Error,
        ProfileLog);
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_CompleteUnlinkNode(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCompleteUnlinkNode& args)
{
    Y_UNUSED(ctx, tx, args);

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    // TODO(2674): we should pass commitId from the request, not generate it
    args.CommitId = GetCurrentCommitId();

    // validate parent node exists
    if (!ReadNode(*db, args.ParentNodeId, args.CommitId, args.ParentNode)) {
        return false;   // not ready
    }

    if (!args.ParentNode) {
        args.Error = ErrorInvalidParent(args.ParentNodeId);
        return true;
    }

    // validate target node exists
    if (!ReadNodeRef(
            *db,
            args.ParentNodeId,
            args.CommitId,
            args.Name,
            args.ChildRef))
    {
        return false;   // not ready
    }

    if (!args.ChildRef) {
        args.Error = ErrorInvalidTarget(args.ParentNodeId, args.Name);
        return true;
    }

    if (!args.ChildRef->IsExternal()) {
        // CompleteUnlinkNode should only be called as a completion of
        // UnlinkNode for external nodes
        auto message = Sprintf(
            "CompleteUnlinkNode: %lu, %s is not external",
            args.ParentNodeId,
            args.Name.Quote().c_str());
        args.Error = MakeError(E_INVALID_STATE, std::move(message));
        return true;
    }

    return true;
}

void TIndexTabletActor::ExecuteTx_CompleteUnlinkNode(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCompleteUnlinkNode& args)
{
    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    // If the original response was an error or prepare stage failed, we don't
    // need to do anything
    if (FAILED(args.Error.GetCode())) {
        DeleteOpLogEntry(*db, args.OpLogEntryId);

        // It should be impossible to achieve this state
        LOG_ERROR(
            ctx,
            TFileStoreComponents::TABLET,
            "%s CompleteUnlinkNode is in invalid state: %s, original request: "
            "%s",
            LogTag.c_str(),
            FormatError(args.Error).c_str(),
            args.Request.ShortDebugString().c_str());
        ReportInvalidNodeRefUponCompleteUnlinkNode(
            TStringBuilder()
            << "CompleteUnlinkNode: " << args.Request.ShortDebugString()
            << ", Error: " << FormatError(args.Error));
        return;
    }
    if (FAILED(args.Response.GetError().GetCode())) {
        DeleteOpLogEntry(*db, args.OpLogEntryId);
        return;
    }

    args.CommitId = GenerateCommitId();
    if (args.CommitId == InvalidCommitId) {
        return args.OnCommitIdOverflow();
    }

    DeleteOpLogEntry(*db, args.OpLogEntryId);

    UnlinkExternalNode(
        *db,
        args.FileSystemEvents,
        args.ParentNodeId,
        args.Name,
        args.ChildRef->ShardId,
        args.ChildRef->ShardNodeName,
        args.ChildRef->MinCommitId,
        args.CommitId);

    auto parent = CopyAttrs(args.ParentNode->Attrs, E_CM_CMTIME);
    UpdateNode(
        *db,
        args.FileSystemEvents,
        args.ParentNode->NodeId,
        args.ParentNode->MinCommitId,
        args.CommitId,
        parent,
        args.ParentNode->Attrs);
}

void TIndexTabletActor::CompleteTx_CompleteUnlinkNode(
    const TActorContext& ctx,
    TTxIndexTablet::TCompleteUnlinkNode& args)
{
    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET,
        "%s[%s] CompleteUnlinkNode completed (%s)",
        LogTag.c_str(),
        args.SessionId.c_str(),
        FormatError(args.Error).c_str());

    if (args.ParentNodeId != InvalidNodeId) {
        InvalidateReadAheadCache(args.ParentNodeId);
    }
    if (args.ChildNode && args.ChildNode->NodeId != InvalidNodeId) {
        InvalidateReadAheadCache(args.ChildNode->NodeId);
    }

    if (!HasError(args.Error)) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET,
            "%s Unlinking node in shard upon CompleteUnlinkNode: %s, %s",
            LogTag.c_str(),
            args.ChildRef->ShardId.c_str(),
            args.ChildRef->ShardNodeName.c_str());

        UnlockNodeRef(ctx, {args.ParentNodeId, args.Name});
    }

    EnqueueBlobIndexOpIfNeeded(ctx);

    Y_DEFER {
        FinalizeProfileLogRequestInfo(
            std::move(args.ProfileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            args.Error,
            ProfileLog);
    };

    if (!args.RequestInfo) {
        return;
    }

    RemoveInFlightRequest(*args.RequestInfo);

    if (args.IsExplicitRequest) {
        //
        // This branch is supposed to be used only in unit tests.
        //

        using TResponse = TEvIndexTabletPrivate::TEvCompleteUnlinkNodeResponse;
        auto response = std::make_unique<TResponse>(args.Error);
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    auto& requestMetrics = args.ProfileLogRequest.GetBehaveAsShard()
        ? Metrics->UnlinkNodeInShard : Metrics->UnlinkNode;
    requestMetrics.Update(
        1,
        args.Response.GetRemovedNodeSize(),
        ctx.Now() - args.RequestInfo->StartedTs);

    auto response = std::make_unique<TEvService::TEvUnlinkNodeResponse>(
        FAILED(args.Error.GetCode()) ? args.Error : args.Response.GetError());
    CompleteResponse<TEvService::TUnlinkNodeMethod>(
        response->Record,
        args.RequestInfo->CallContext,
        ctx);

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleNodeUnlinkedInShard(
    const TEvIndexTabletPrivate::TEvNodeUnlinkedInShard::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    auto& res = msg->Result;

    NProto::TError error;
    if (auto* x = std::get_if<NProto::TRenameNodeResponse>(&res)) {
        error = x->GetError();
    } else if (auto* x = std::get_if<
            NProtoPrivate::TRenameNodeInDestinationResponse>(&res))
    {
        error = x->GetError();
    } else if (auto* x = std::get_if<NProto::TUnlinkNodeResponse>(&res)) {
        error = x->GetError();
    }

    if (msg->RequestInfo) {
        RemoveInFlightRequest(*msg->RequestInfo);
        CommitDupCacheEntry(msg->SessionId, msg->RequestId);

        if (auto* x = std::get_if<NProto::TRenameNodeResponse>(&res)) {
            auto response =
                std::make_unique<TEvService::TEvRenameNodeResponse>();
            response->Record = std::move(*x);

            CompleteResponse<TEvService::TRenameNodeMethod>(
                response->Record,
                msg->RequestInfo->CallContext,
                ctx);

            Metrics->RenameNode.Update(
                1,
                0,
                ctx.Now() - msg->RequestInfo->StartedTs);

            NCloud::Reply(ctx, *msg->RequestInfo, std::move(response));
        } else if (auto* x = std::get_if<
                NProtoPrivate::TRenameNodeInDestinationResponse>(&res))
        {
            auto response = std::make_unique<
                TEvIndexTablet::TEvRenameNodeInDestinationResponse>();
            response->Record = std::move(*x);

            CompleteResponse<TEvIndexTablet::TRenameNodeInDestinationMethod>(
                response->Record,
                msg->RequestInfo->CallContext,
                ctx);

            Metrics->RenameNode.Update(
                1,
                0,
                ctx.Now() - msg->RequestInfo->StartedTs);

            NCloud::Reply(ctx, *msg->RequestInfo, std::move(response));
        } else if (auto* x = std::get_if<NProto::TUnlinkNodeResponse>(&res)) {
            // If the node is external and its lock has not been released yet,
            // we should not respond to the client yet. We should remove the
            // node ref (if the request was successful) and unlock the node ref
            if (!msg->ShouldUnlockUponCompletion) {
                auto response =
                    std::make_unique<TEvService::TEvUnlinkNodeResponse>();
                response->Record = std::move(*x);

                CompleteResponse<TEvService::TUnlinkNodeMethod>(
                    response->Record,
                    msg->RequestInfo->CallContext,
                    ctx);

                auto& requestMetrics = msg->ProfileLogRequest.GetBehaveAsShard()
                    ? Metrics->UnlinkNodeInShard : Metrics->UnlinkNode;
                requestMetrics.Update(
                    1,
                    response->Record.GetRemovedNodeSize(),
                    ctx.Now() - msg->RequestInfo->StartedTs);

                NCloud::Reply(ctx, *msg->RequestInfo, std::move(response));
            }
        } else {
            TABLET_VERIFY_C(
                0,
                TStringBuilder() << "bad variant index: " << res.index());
        }
    }

    // only if it is unlink operation and we should unlock node ref upon
    // completion
    WorkerActors.erase(ev->Sender);
    if (std::holds_alternative<NProto::TUnlinkNodeResponse>(res) &&
        msg->ShouldUnlockUponCompletion)
    {
        const auto& originalRequest = msg->OriginalRequest;
        auto response = std::get<NProto::TUnlinkNodeResponse>(res);

        if (msg->RequestInfo) {
            AddInFlightRequest<TEvService::TUnlinkNodeMethod>(
                *msg->RequestInfo);
        }

        ExecuteTx<TCompleteUnlinkNode>(
            ctx,
            msg->RequestInfo,
            originalRequest,
            std::move(msg->ProfileLogRequest),
            msg->OpLogEntryId,
            response,
            false /* isExplicitRequest */);
    } else {
        ExecuteTx<TDeleteOpLogEntry>(
            ctx,
            TRequestInfoPtr() /* requestInfo */,
            msg->OpLogEntryId);

        FinalizeProfileLogRequestInfo(
            std::move(msg->ProfileLogRequest),
            ctx.Now(),
            GetFileSystemId(),
            error,
            ProfileLog);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::RegisterUnlinkNodeInShardActor(
    const NActors::TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    NProtoPrivate::TUnlinkNodeInShardRequest request,
    NProto::TProfileLogRequestInfo profileLogRequest,
    ui64 requestId,
    ui64 opLogEntryId,
    TUnlinkNodeInShardResult result)
{
    auto actor = std::make_unique<TUnlinkNodeInShardActor>(
        LogTag,
        std::move(requestInfo),
        ctx.SelfID,
        std::move(request),
        std::move(profileLogRequest),
        requestId,
        opLogEntryId,
        std::move(result));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleCompleteUnlinkNode(
    const TEvIndexTabletPrivate::TEvCompleteUnlinkNodeRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);

    AddInFlightRequest<TEvIndexTabletPrivate::TCompleteUnlinkNodeMethod>(
        *requestInfo);

    ExecuteTx<TCompleteUnlinkNode>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Request),
        NProto::TProfileLogRequestInfo{},
        msg->OpLogEntryId,
        std::move(msg->Response),
        true /* isExplicitRequest */);
}

}   // namespace NCloud::NFileStore::NStorage
