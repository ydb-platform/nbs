#include "tablet_actor.h"
#include "shard_request_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TResetShardSessionsActor = TShardRequestActor<
    TEvService::TEvResetSessionRequest,
    TEvService::TEvResetSessionResponse>;

////////////////////////////////////////////////////////////////////////////////

// The main tablet has checked the seqno of the request and has reset the
// session, see CompleteTx_ResetSession.
bool IsSessionResetByMainTablet(const NProto::TResetSessionRequest& request)
{
    return request.GetHeaders().GetInternal().GetSessionResetByMainTablet();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleResetSession(
    const TEvService::TEvResetSessionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const auto& clientId = GetClientId(msg->Record);
    const auto& sessionId = GetSessionId(msg->Record);
    const auto seqNo = GetSessionSeqNo(msg->Record);

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s ResetSession c:%s, s:%s n:%lu",
        LogTag.c_str(),
        clientId.c_str(),
        sessionId.c_str(),
        seqNo);

    auto* session = FindSession(sessionId);
    if (!session && !IsMainTablet()) {
        // The main tablet sends ResetSession to all the shards, but a shard
        // may not have the session: the shards get the sessions lazily. Such
        // a shard has nothing to reset. DestroySession works the same way.
        auto response = std::make_unique<TEvService::TEvResetSessionResponse>();

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (!session || session->GetClientId() != clientId) {
        auto response = std::make_unique<TEvService::TEvResetSessionResponse>(
            ErrorInvalidSession(
                clientId,
                sessionId,
                seqNo));

        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (IsSessionBeingSynced(clientId)) {
        auto response = std::make_unique<TEvService::TEvResetSessionResponse>(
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
        // The request goes to all the shards. If it were started while
        // another session request of the client is in flight - e.g. it's a
        // retry of a request which is still being sent to the shards - each
        // retry would add one more request per shard.
        auto response = std::make_unique<TEvService::TEvResetSessionResponse>(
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
    AddInFlightRequest<TEvService::TResetSessionMethod>(*requestInfo);

    ExecuteTx<TResetSession>(
        ctx,
        std::move(requestInfo),
        sessionId,
        seqNo,
        Config->GetMaxDeleteSessionHandlesPerTx(),
        false /* isContinuation */,
        std::move(msg->Record));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_ResetSession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TResetSession& args)
{
    Y_UNUSED(ctx);

    auto* session = FindSession(args.SessionId);
    if (!session) {
        return true;
    }

    if (!CheckSessionForDestroy(
            session,
            args.SessionSeqNo,
            IsSessionResetByMainTablet(args.Request)))
    {
        return true;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s Reset session s:%s n:%lu l:%lu",
        LogTag.c_str(),
        args.SessionId.c_str(),
        args.SessionSeqNo,
        args.Request.GetSessionState().size());

    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    return ReadNodesToRemoveForSessionHandles(
        *db,
        *session,
        args.MaxHandlesPerTx,
        args.Nodes);
}

void TIndexTabletActor::ExecuteTx_ResetSession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TResetSession& args)
{
    auto db = CreateIndexTabletDatabaseProxy(tx.DB, args.NodeUpdates);

    auto* session = FindSession(args.SessionId);
    if (!session) {
        if (args.IsContinuation) {
            args.Error = MakeError(
                E_REJECTED,
                "session reset interrupted: session destroyed");
            ReportResetSessionInterrupted(TStringBuilder()
                << LogTag << " ResetSession s:" << args.SessionId
                << " n:" << args.SessionSeqNo
                << " interrupted: session destroyed");
        }
        args.Completed = true;
        return;
    }

    if (!CheckSessionForDestroy(
            session,
            args.SessionSeqNo,
            IsSessionResetByMainTablet(args.Request)))
    {
        if (args.IsContinuation) {
            args.Error = MakeError(
                E_REJECTED,
                "session reset interrupted: session recovered");
            ReportResetSessionInterrupted(TStringBuilder()
                << LogTag << " ResetSession s:" << args.SessionId
                << " n:" << args.SessionSeqNo
                << " interrupted: session recovered");
        }
        args.Completed = true;
        return;
    }

    auto commitId = GenerateCommitId();
    if (commitId == InvalidCommitId) {
        args.OnCommitIdOverflow();
        args.Completed = true;
        return;
    }

    DestroySessionHandlesAndRemoveNodes(
        *db,
        args.FileSystemEvents,
        ctx,
        session,
        commitId,
        args.MaxHandlesPerTx,
        args.IsContinuation,
        args.Nodes,
        "session reset");

    if (session->Handles.Empty()) {
        ResetSession(*db, session, args.Request.GetSessionState());
        args.Completed = true;
        args.SessionReset = true;
    }
}

void TIndexTabletActor::CompleteTx_ResetSession(
    const TActorContext& ctx,
    TTxIndexTablet::TResetSession& args)
{
    if (!args.Completed) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s Reset session s:%s n:%lu continues in the next tx",
            LogTag.c_str(),
            args.SessionId.c_str(),
            args.SessionSeqNo);

        ExecuteTx<TResetSession>(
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
        std::make_unique<TEvService::TEvResetSessionResponse>(args.Error);

    if (HasError(args.Error)) {
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();
    // session will be reset in other shards via the code in the main tablet
    if (!IsMainTablet() || shardIds.empty()) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s ResetSession completed",
            LogTag.c_str());

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        return;
    }

    if (Config->GetLazyShardSessionsEnabled()) {
        // The shards get the sessions lazily and may have missed some changes
        // of the session, so a shard can't check itself that the request
        // comes from the latest subsession. The main tablet has checked it:
        // the shards get the request only if the session has been reset
        // here, and they are told so. A shard checks only that it has no
        // newer subsession.
        if (!args.SessionReset) {
            NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
            return;
        }

        auto* headers = args.Request.MutableHeaders();
        headers->MutableInternal()->SetSessionResetByMainTablet(true);
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s ResetSession completed - local"
        ", resetting shard sessions (%s)",
        LogTag.c_str(),
        JoinSeq(",", GetFileSystem().GetShardFileSystemIds()).c_str());

    // the request is in flight until the shards respond
    AddSessionRequestInFlight(*args.RequestInfo);

    auto actor = std::make_unique<TResetShardSessionsActor>(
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
