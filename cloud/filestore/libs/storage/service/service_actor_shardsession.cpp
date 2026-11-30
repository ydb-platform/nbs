#include "service_actor.h"

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

#include <cloud/storage/core/libs/common/helpers.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleInvalidShardSession(
    const TEvServicePrivate::TEvInvalidShardSession::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    const auto* request = FindInFlightRequest(msg->RequestCookie);
    if (!request) {
        LOG_CRIT(
            ctx,
            TFileStoreComponents::SERVICE,
            "failed to complete request: invalid cookie (%lu)",
            msg->RequestCookie);
        return;
    }

    const auto& callContext = *request->CallContext;

    const auto* session = State->FindSession(callContext.SessionId);
    if (!session
            || !session->FileStore.GetFeatures().GetLazyShardSessionsEnabled())
    {
        // The sessions are not lazy: all the shards are expected to have
        // the session. The client gets the error of the shard and creates
        // its session anew, as it does without the lazy sessions.
        CompleteShardRequest(
            ctx,
            msg->RequestCookie,
            msg->MakeResponse,
            msg->GetError());
        return;
    }

    const TString key = TStringBuilder() << session->SessionId
        << '/' << callContext.SessionSeqNo
        << '/' << callContext.ShardId;

    const auto [it, inserted] =
        ShardSessionRequestCookies.emplace(key, msg->RequestCookie);
    auto& shardSession = ShardSessionRequests[it->second];
    shardSession.Requests.emplace_back(msg->RequestCookie, msg->MakeResponse);
    if (!inserted) {
        // the session is already being created in the shard
        return;
    }

    shardSession.Key = key;

    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "%s shard %s doesn't have the session, creating it",
        LogTag(
            session->FileStore.GetFileSystemId(),
            session->ClientId,
            session->SessionId,
            callContext.SessionSeqNo)
            .c_str(),
        callContext.ShardId.c_str());

    // the session is created in the shard by the main tablet
    auto createSession =
        std::make_unique<TEvIndexTablet::TEvCreateSessionRequest>();
    auto& record = createSession->Record;
    record.SetFileSystemId(session->FileStore.GetFileSystemId());
    record.SetShardFileSystemId(callContext.ShardId);
    record.SetMountSeqNumber(callContext.SessionSeqNo);
    record.MutableHeaders()->SetClientId(session->ClientId);
    record.MutableHeaders()->SetSessionId(session->SessionId);
    record.MutableHeaders()->SetSessionSeqNo(callContext.SessionSeqNo);

    NCloud::Send(
        ctx,
        MakeIndexTabletProxyServiceId(),
        std::move(createSession),
        msg->RequestCookie);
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

    const auto shardSession = std::move(it->second);
    ShardSessionRequests.erase(it);
    ShardSessionRequestCookies.erase(shardSession.Key);

    // The shard has the session now: the client should retry the requests.
    // If the session can't be created, the client gets the error of
    // CreateSession. E_FS_INVALID_SESSION means that the main tablet doesn't
    // have the session either: the client creates its session anew then.
    auto error = msg->GetError();
    if (!HasError(error)) {
        ui32 flags = 0;
        SetProtoFlag(flags, NCloud::NProto::EF_INSTANT_RETRIABLE);
        error = MakeError(
            E_REJECTED,
            "the session has just been created in the shard",
            flags);
    }

    for (const auto& [cookie, makeResponse]: shardSession.Requests) {
        CompleteShardRequest(ctx, cookie, makeResponse, error);
    }
}

void TStorageServiceActor::CompleteShardRequest(
    const TActorContext& ctx,
    ui64 requestCookie,
    TMakeShardResponse* makeResponse,
    const NProto::TError& error)
{
    auto* request = FindInFlightRequest(requestCookie);
    if (!request) {
        LOG_CRIT(
            ctx,
            TFileStoreComponents::SERVICE,
            "failed to complete request: invalid cookie (%lu)",
            requestCookie);
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::SERVICE,
        "#%lu completed (%s)",
        request->CallContext->RequestId,
        FormatError(error).c_str());

    NCloud::Reply(ctx, *request, makeResponse(error));

    InFlightRequests->CompleteAndErase(
        ctx.Now(),
        error,
        *request,
        requestCookie);
}

}   // namespace NCloud::NFileStore::NStorage
