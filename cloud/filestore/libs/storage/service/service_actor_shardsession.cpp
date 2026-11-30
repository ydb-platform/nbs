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

void TStorageServiceActor::CreateShardSession(
    const TActorContext& ctx,
    TSessionInfo& session,
    ui64 seqNo,
    const TString& shardId,
    TPostponedRequest request)
{
    // the session is found by this seqno
    auto* subSession = session.SubSessions.FindPtr(seqNo);
    Y_ABORT_UNLESS(subSession);

    // a request which is already creating the subsession in the shard is
    // joined
    auto [it, inserted] = subSession->BeingCreatedInShards.emplace(shardId, 0);
    auto& requestId = it->second;
    if (inserted) {
        requestId = ++LastShardSessionRequestId;

        auto& shardSessionRequest = ShardSessionRequests[requestId];
        shardSessionRequest.SessionId = session.SessionId;
        shardSessionRequest.SeqNo = seqNo;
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

    // the request is outdated if the subsession is gone or if the client has
    // been restarted since then
    auto* session = State->FindSession(request.SessionId, request.SeqNo);
    if (session) {
        auto& subSession = session->SubSessions[request.SeqNo];
        auto& requestIds = subSession.BeingCreatedInShards;
        auto shardIt = requestIds.find(request.ShardId);
        if (shardIt != requestIds.end() && shardIt->second == ev->Cookie) {
            requestIds.erase(shardIt);
            if (!HasError(error)) {
                subSession.CreatedInShards.insert(request.ShardId);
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

    auto* session = State->FindSession(msg->SessionId);
    if (!session) {
        return;
    }

    // The shard doesn't have the session anymore (e.g. the shard has been
    // restarted), so each subsession is created there again before its next
    // request to this shard. The other shards are not affected.
    bool forgotten = false;
    for (auto& [seqNo, subSession]: session->SubSessions) {
        if (subSession.CreatedInShards.erase(msg->ShardId)) {
            forgotten = true;
        }
    }

    if (forgotten) {
        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "[s:%s] shard %s doesn't have the session",
            msg->SessionId.c_str(),
            msg->ShardId.c_str());
    }
}

}   // namespace NCloud::NFileStore::NStorage
