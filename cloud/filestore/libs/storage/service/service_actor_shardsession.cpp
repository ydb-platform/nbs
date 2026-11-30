#include "service_actor.h"

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleInvalidSession(
    const TEvServicePrivate::TEvInvalidSession::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto* session = State->FindSession(msg->SessionId);
    if (!session
            || !session->FileStore.GetFeatures().GetLazyShardSessionsEnabled())
    {
        return;
    }

    // The shard hasn't got the session yet or has lost it (e.g. the shard has
    // been restarted). The client creates its session anew upon this error:
    // the session is created in the shard then, see CreateShardSessions.
    if (session->ShardsWithoutSession.insert(msg->ShardId).second) {
        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "[s:%s] shard %s doesn't have the session",
            msg->SessionId.c_str(),
            msg->ShardId.c_str());
    }
}

void TStorageServiceActor::CreateShardSessions(
    const TActorContext& ctx,
    TSessionInfo& session,
    ui64 seqNo,
    ui64 createSessionCookie,
    std::unique_ptr<TEvService::TEvCreateSessionResponse> response)
{
    const ui64 requestId = ++LastShardSessionsRequestId;

    auto& request = ShardSessionsRequests[requestId];
    request.SessionId = session.SessionId;
    request.CreateSessionCookie = createSessionCookie;
    request.Response = std::move(response);
    // The shards stay in the session until they get it: a request which
    // fails is repeated when the client creates its session once more.
    request.ShardIds.assign(
        session.ShardsWithoutSession.begin(),
        session.ShardsWithoutSession.end());
    request.ResponsesLeft = request.ShardIds.size();

    for (const auto& shardId: request.ShardIds) {
        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "%s creating session in shard %s",
            LogTag(
                session.FileStore.GetFileSystemId(),
                session.ClientId,
                session.SessionId,
                seqNo)
                .c_str(),
            shardId.c_str());

        // the session is created in the shard by the main tablet
        auto createSession =
            std::make_unique<TEvIndexTablet::TEvCreateSessionRequest>();
        auto& record = createSession->Record;
        record.SetFileSystemId(session.FileStore.GetFileSystemId());
        record.SetShardFileSystemId(shardId);
        record.SetMountSeqNumber(seqNo);
        record.MutableHeaders()->SetClientId(session.ClientId);
        record.MutableHeaders()->SetSessionId(session.SessionId);
        record.MutableHeaders()->SetSessionSeqNo(seqNo);

        NCloud::Send(
            ctx,
            MakeIndexTabletProxyServiceId(),
            std::move(createSession),
            requestId);
    }
}

void TStorageServiceActor::HandleShardSessionCreated(
    const TEvIndexTablet::TEvCreateSessionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto it = ShardSessionsRequests.find(ev->Cookie);
    if (it == ShardSessionsRequests.end()) {
        LOG_WARN(
            ctx,
            TFileStoreComponents::SERVICE,
            "unexpected CreateSession response, cookie: %lu",
            ev->Cookie);
        return;
    }

    auto& request = it->second;
    if (HasError(msg->GetError()) && !HasError(request.Error)) {
        request.Error = msg->GetError();
    }

    if (--request.ResponsesLeft) {
        return;
    }

    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[s:%s] session created in %lu shard(s) (%s)",
        request.SessionId.c_str(),
        request.ShardIds.size(),
        FormatError(request.Error).c_str());

    auto response = std::move(request.Response);
    if (HasError(request.Error)) {
        // The client retries its CreateSession, and the session is created
        // in the shards once more. The code of the error is not passed on:
        // the client would take E_FS_INVALID_SESSION for the loss of the
        // whole session.
        response = std::make_unique<TEvService::TEvCreateSessionResponse>(
            MakeError(
                E_REJECTED,
                TStringBuilder() << "failed to create session in shards: "
                    << FormatError(request.Error)));
    } else if (auto* session = State->FindSession(request.SessionId)) {
        for (const auto& shardId: request.ShardIds) {
            session->ShardsWithoutSession.erase(shardId);
        }
    }

    const ui64 createSessionCookie = request.CreateSessionCookie;
    ShardSessionsRequests.erase(it);

    auto* inflight = FindInFlightRequest(createSessionCookie);
    if (!inflight) {
        LOG_CRIT(
            ctx,
            TFileStoreComponents::SERVICE,
            "failed to complete CreateSession: invalid cookie (%lu)",
            createSessionCookie);
        return;
    }

    const auto error = response->GetError();
    NCloud::Reply(ctx, *inflight, std::move(response));

    InFlightRequests->CompleteAndErase(
        ctx.Now(),
        error,
        *inflight,
        createSessionCookie);
}

}   // namespace NCloud::NFileStore::NStorage
