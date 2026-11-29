#include "service_actor.h"

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TCreateShardSessionMethod
{
    using TRequest = TEvServicePrivate::TEvCreateShardSessionRequest;
    using TResponse = TEvServicePrivate::TEvCreateShardSessionResponse;
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

bool TStorageServiceActor::IsShardSessionCreated(
    const TSessionInfo& session,
    const TString& shardId) const
{
    const auto& features = session.FileStore.GetFeatures();
    if (shardId.empty() || !features.GetLazyShardSessionsEnabled()) {
        return true;
    }

    const auto* shardSession = session.ShardSessions.FindPtr(shardId);
    return shardSession && shardSession->Created;
}

void TStorageServiceActor::CreateShardSession(
    const TActorContext& ctx,
    TSessionInfo& session,
    ui64 seqNo,
    const TString& shardId,
    TPostponedRequest request)
{
    // the session is either absent in the shard or is being created there
    auto [it, inserted] = session.ShardSessions.emplace(
        shardId,
        TSessionInfo::TShardSession{});
    auto& requestId = it->second.RequestId;
    if (inserted) {
        requestId = ++LastShardSessionRequestId;

        auto& shardSessionRequest = ShardSessionRequests[requestId];
        shardSessionRequest.SessionId = session.SessionId;
        shardSessionRequest.ShardId = shardId;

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

    ShardSessionRequests[requestId].PostponedRequests.push_back(
        std::move(request));
}

void TStorageServiceActor::HandleShardSessionCreated(
    const TEvIndexTablet::TEvCreateSessionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto it = ShardSessionRequests.find(ev->Cookie);
    if (it == ShardSessionRequests.end()) {
        LOG_WARN(
            ctx,
            TFileStoreComponents::SERVICE,
            "unexpected CreateSession response, cookie: %lu",
            ev->Cookie);
        return;
    }

    auto request = std::move(it->second);
    ShardSessionRequests.erase(it);

    const auto& error = msg->GetError();

    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[s:%s] session created in shard %s (%s)",
        request.SessionId.c_str(),
        request.ShardId.c_str(),
        FormatError(error).c_str());

    // the request is outdated if the client has created the session anew
    auto* session = State->FindSession(request.SessionId);
    if (session) {
        auto& shardSessions = session->ShardSessions;
        auto shardIt = shardSessions.find(request.ShardId);
        if (shardIt != shardSessions.end()
                && shardIt->second.RequestId == ev->Cookie)
        {
            if (HasError(error)) {
                shardSessions.erase(shardIt);
            } else {
                shardIt->second.Created = true;
            }
        }

        if (!HasError(error) && msg->Record.GetAdapterModeEnabled()) {
            // The shard doesn't support some features, and the client hasn't
            // sent it anything yet: the requests are postponed until now.
            session->OnAdapterShardFound();
        }
    }

    // see SelectShardByRoundRobin
    PostponedRequestShardId = request.ShardId;
    for (auto& postponed: request.PostponedRequests) {
        if (HasError(error)) {
            postponed.Reject(ctx, *postponed.Event, error);
        } else {
            // the request is handled from the very beginning
            TAutoPtr<IEventHandle> handle(postponed.Event.release());
            Receive(handle);
        }
    }
    PostponedRequestShardId.clear();
}

void TStorageServiceActor::HandleCreateShardSession(
    const TEvServicePrivate::TEvCreateShardSessionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    using TResponse = TEvServicePrivate::TEvCreateShardSessionResponse;

    auto* session = State->FindSession(msg->SessionId, msg->SessionSeqNo);
    if (!session) {
        auto response = std::make_unique<TResponse>(ErrorInvalidSession(
            {},   // clientId
            msg->SessionId,
            msg->SessionSeqNo));
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    if (auto* inflight = FindInFlightRequest(msg->RequestCookie)) {
        // from now on the request is the one to the shard
        inflight->SetTarget(session->SessionId, msg->ShardId);
    }

    const bool created = EnsureShardSession<TCreateShardSessionMethod>(
        ctx,
        ev,
        *session,
        msg->SessionSeqNo,
        msg->ShardId);
    if (!created) {
        // the request will be handled again after the session is created
        return;
    }

    NCloud::Reply(ctx, *ev, std::make_unique<TResponse>());
}

void TStorageServiceActor::HandleInvalidSession(
    const TEvServicePrivate::TEvInvalidSession::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    // A shard which doesn't have the session anymore (e.g. the shard has been
    // restarted) gets it again before the next request of the client to this
    // shard. The other shards are not affected.
    auto* session = State->FindSession(msg->SessionId);
    if (!session) {
        return;
    }

    // a request which is creating the session in the shard is not affected
    auto it = session->ShardSessions.find(msg->FileSystemId);
    if (it != session->ShardSessions.end() && it->second.Created) {
        session->ShardSessions.erase(it);

        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "[s:%s] shard %s doesn't have the session",
            msg->SessionId.c_str(),
            msg->FileSystemId.c_str());
    }
}

}   // namespace NCloud::NFileStore::NStorage
