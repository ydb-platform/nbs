#include "tablet_actor.h"
#include "shard_request_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TDestroyShardSessionsActor = TShardRequestActor<
    TEvIndexTablet::TEvDestroySessionRequest,
    TEvIndexTablet::TEvDestroySessionResponse>;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleDestroySession(
    const TEvIndexTablet::TEvDestroySessionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    if (auto error = IsDataOperationAllowed(); HasError(error)) {
        NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<TEvIndexTablet::TEvDestroySessionResponse>(
                std::move(error)));

        return;
    }

    auto* msg = ev->Get();

    const auto& clientId = GetClientId(msg->Record);
    const auto& sessionId = GetSessionId(msg->Record);
    const auto sessionSeqNo = GetSessionSeqNo(msg->Record);

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s DestroySession c:%s, s:%s n:%lu",
        LogTag.c_str(),
        clientId.c_str(),
        sessionId.c_str(),
        sessionSeqNo);

    auto* session = FindSession(sessionId);
    if (!session) {
        auto response =
            std::make_unique<TEvIndexTablet::TEvDestroySessionResponse>();

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (session->GetClientId() != clientId) {
        auto response =
            std::make_unique<TEvIndexTablet::TEvDestroySessionResponse>(
                ErrorInvalidSession(clientId, sessionId, sessionSeqNo));

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (IsSessionBeingSynced(clientId)) {
        auto response =
            std::make_unique<TEvIndexTablet::TEvDestroySessionResponse>(
                MakeError(
                    E_REJECTED,
                    "the session is being synced with the shards"));

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (IsMainTablet()
            && Config->GetLazyShardSessionsEnabled()
            && SessionRequestsInFlight.contains(clientId))
    {
        // see HandleResetSession
        auto response =
            std::make_unique<TEvIndexTablet::TEvDestroySessionResponse>(
                MakeError(
                    E_REJECTED,
                    "another session request of the client is in flight"));

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    requestInfo->SessionClientId = clientId;
    AddInFlightRequest<TEvIndexTablet::TDestroySessionMethod>(*requestInfo);

    ExecuteTx<TDestroySession>(
        ctx,
        std::move(requestInfo),
        sessionId,
        sessionSeqNo,
        Config->GetMaxDeleteSessionHandlesPerTx(),
        false /* isContinuation */,
        std::move(msg->Record));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_DestroySession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TDestroySession& args)
{
    Y_UNUSED(ctx);

    auto* session = FindSession(args.SessionId);
    if (!session) {
        return true;
    }

    const auto scope = args.Request.GetScope();
    if (scope == NProtoPrivate::DESTROY_SESSION_SCOPE_SUBSESSION) {
        return true;
    }

    if (!CheckSessionForDestroy(
            session,
            args.SessionSeqNo,
            scope == NProtoPrivate::DESTROY_SESSION_SCOPE_SESSION))
    {
        return true;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s Wipe session s:%s n:%lu",
        LogTag.c_str(),
        args.SessionId.c_str(),
        args.SessionSeqNo);

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    return ReadNodesToRemoveForSessionHandles(
        *db,
        *session,
        args.MaxHandlesPerTx,
        args.Nodes);
}

void TIndexTabletActor::ExecuteTx_DestroySession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TDestroySession& args)
{
    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    auto* session = FindSession(args.SessionId);
    if (!session) {
        if (args.IsContinuation) {
            args.Error = MakeError(
                E_REJECTED,
                "session destroy interrupted: session destroyed");
            ReportDestroySessionInterrupted(TStringBuilder()
                << LogTag << " DestroySession s:" << args.SessionId
                << " n:" << args.SessionSeqNo
                << " interrupted: session destroyed");
        }
        args.Completed = true;
        return;
    }

    // The main tablet tells its shards what to destroy, see
    // CompleteTx_DestroySession.
    const auto scope = args.Request.GetScope();
    if (scope == NProtoPrivate::DESTROY_SESSION_SCOPE_SUBSESSION) {
        // the session stays even if the shard has no other subsessions
        session->DeleteSubSession(args.SessionSeqNo);
        db->WriteSession(*session);
        args.Completed = true;
        return;
    }

    if (!CheckSessionForDestroy(
            session,
            args.SessionSeqNo,
            scope == NProtoPrivate::DESTROY_SESSION_SCOPE_SESSION))
    {
        if (args.IsContinuation) {
            args.Error = MakeError(
                E_REJECTED,
                "session destroy interrupted: session recovered");
            ReportDestroySessionInterrupted(TStringBuilder()
                << LogTag << " DestroySession s:" << args.SessionId
                << " n:" << args.SessionSeqNo
                << " interrupted: session recovered");
            args.Completed = true;
            return;
        }

        if (session->DeleteSubSession(args.SessionSeqNo)) {
            db->WriteSession(*session);
            args.Completed = true;
            args.SubSessionOnly = true;
            return;
        }
    }

    args.CommitId = GenerateCommitId();
    if (args.CommitId == InvalidCommitId) {
        args.OnCommitIdOverflow();
        args.Completed = true;
        return;
    }

    DestroySessionHandlesAndRemoveNodes(
        *db,
        args.FileSystemEvents,
        ctx,
        session,
        args.CommitId,
        args.MaxHandlesPerTx,
        args.IsContinuation,
        args.Nodes,
        "session destroy");

    if (session->Handles.Empty()) {
        RemoveSession(*db, args.SessionId);
        args.Completed = true;
    }
}

void TIndexTabletActor::CompleteTx_DestroySession(
    const TActorContext& ctx,
    TTxIndexTablet::TDestroySession& args)
{
    if (!args.Completed) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s Destroy session s:%s n:%lu continues in the next tx",
            LogTag.c_str(),
            args.SessionId.c_str(),
            args.SessionSeqNo);

        ExecuteTx<TDestroySession>(
            ctx,
            std::move(args.RequestInfo),
            args.SessionId,
            args.SessionSeqNo,
            args.MaxHandlesPerTx,
            true /* isContinuation */,
            std::move(args.Request));
        return;
    }

    RemoveInFlightRequest(*args.RequestInfo);

    auto response =
        std::make_unique<TEvIndexTablet::TEvDestroySessionResponse>(args.Error);

    if (HasError(args.Error)) {
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    DeleteUnconfirmedDataForSession(args.SessionId, ctx);

    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();
    // session will be deleted in other shards via the code in the main tablet
    if (!IsMainTablet() || shardIds.empty()) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s DestroySession completed",
            LogTag.c_str());

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    if (Config->GetLazyShardSessionsEnabled()) {
        // The shards get the sessions lazily and may have missed some changes
        // of the session, so a shard can't decide by its own subsessions
        // whether the request destroys the whole session. The main tablet
        // has decided it and tells the shards what it has destroyed. A shard
        // which is told to destroy the session checks only that it has no
        // newer subsession.
        args.Request.SetScope(
            args.SubSessionOnly
                ? NProtoPrivate::DESTROY_SESSION_SCOPE_SUBSESSION
                : NProtoPrivate::DESTROY_SESSION_SCOPE_SESSION);
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s DestroySession completed - local"
        ", destroying shard sessions (%s)",
        LogTag.c_str(),
        JoinSeq(",", GetFileSystem().GetShardFileSystemIds()).c_str());

    // the request is in flight until the shards respond
    AddSessionRequestInFlight(*args.RequestInfo);

    auto actor = std::make_unique<TDestroyShardSessionsActor>(
        LogTag,
        SelfId(),
        std::move(args.RequestInfo),
        std::move(args.Request),
        TVector<TString>(shardIds.begin(), shardIds.end()),
        std::move(response));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

}   // namespace NCloud::NFileStore::NStorage
