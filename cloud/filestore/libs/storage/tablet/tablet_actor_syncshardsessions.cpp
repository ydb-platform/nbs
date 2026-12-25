#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/hash.h>
#include <util/generic/maybe.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The sync of the shard sessions with LazyShardSessionsEnabled. A shard is
// synced in three steps:
// 1. DescribeSessions to the shard;
// 2. PrepareSyncShardSessions to the tablet: which sessions the shard needs;
// 3. SyncShardSessions to the shard, if it needs sessions.
// A shard which is being synced has one request in flight, and at most
// MaxRequestsInFlight requests are in flight: when a shard is done, the next
// one is started. A request to a shard waits for the response for Timeout at
// most. A shard which fails or doesn't respond in time is skipped, and the
// sync completes with the last error.
class TBatchedSyncShardSessionsActor final
    : public TActorBootstrapped<TBatchedSyncShardSessionsActor>
{
private:
    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // 0 - no limit
    const ui32 MaxRequestsInFlight;
    // 0 - the requests to the shards are not limited in time
    const TDuration Timeout;
    const TRequestInfoPtr RequestInfo;

    // the shards [0, NextShardIdx) have been started
    ui32 NextShardIdx = 0;
    // The requests in flight. A shard which is being synced has one: to the
    // shard or to the tablet.
    THashMap<ui64, ui32> Cookie2ShardIdx;
    ui64 LastCookie = 0;
    TVector<ui32> ShardIdx2SentSessionCount;

    // The result, see TEvSyncSessionsCompleted: the last error and the shards
    // which have confirmed their sessions (the tablet logs them).
    NProto::TError Error;
    TVector<TEvIndexTabletPrivate::TShardSessionsInfo> ShardSessionsInfos;

public:
    TBatchedSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        ui32 maxRequestsInFlight,
        TDuration timeout,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    ui64 StartRequest(ui32 shardIdx);
    TMaybe<ui32> FinishRequest(ui64 cookie);

    template <typename TRequest>
    void SendToShard(
        const TActorContext& ctx,
        ui32 shardIdx,
        std::unique_ptr<TRequest> request);

    void SyncNextShards(const TActorContext& ctx);

    void HandleDescribeSessionsResponse(
        const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePrepareSyncShardSessionsResponse(
        const TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsResponse::TPtr&
            ev,
        const TActorContext& ctx);

    void HandleSyncShardSessionsResponse(
        const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleTimeout(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TBatchedSyncShardSessionsActor::TBatchedSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        ui32 maxRequestsInFlight,
        TDuration timeout,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , MaxRequestsInFlight(maxRequestsInFlight)
    , Timeout(timeout)
    , RequestInfo(std::move(requestInfo))
    , ShardIdx2SentSessionCount(ShardIds.size())
{}

void TBatchedSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    SyncNextShards(ctx);
}

////////////////////////////////////////////////////////////////////////////////

// Returns the cookie of a new request about the shard.
ui64 TBatchedSyncShardSessionsActor::StartRequest(ui32 shardIdx)
{
    const ui64 cookie = ++LastCookie;
    Cookie2ShardIdx[cookie] = shardIdx;
    return cookie;
}

// Returns the shard of the request. A request to a shard is finished by its
// response or by its timeout, whichever comes first: the other one gets
// nothing.
TMaybe<ui32> TBatchedSyncShardSessionsActor::FinishRequest(ui64 cookie)
{
    // the cookies of the requests are [1, LastCookie]
    TABLET_VERIFY(0 < cookie && cookie <= LastCookie);

    const auto it = Cookie2ShardIdx.find(cookie);
    if (it == Cookie2ShardIdx.end()) {
        return Nothing();
    }

    const ui32 shardIdx = it->second;
    Cookie2ShardIdx.erase(it);
    return shardIdx;
}

template <typename TRequest>
void TBatchedSyncShardSessionsActor::SendToShard(
    const TActorContext& ctx,
    ui32 shardIdx,
    std::unique_ptr<TRequest> request)
{
    request->Record.SetFileSystemId(ShardIds[shardIdx]);

    const ui64 cookie = StartRequest(shardIdx);
    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release(),
        {},   // flags
        cookie);

    if (Timeout) {
        // the tag of the wakeup is the cookie of the request
        ctx.Schedule(Timeout, new TEvents::TEvWakeup(cookie));
    }
}

////////////////////////////////////////////////////////////////////////////////

// Called when the sync begins and when a shard is done.
void TBatchedSyncShardSessionsActor::SyncNextShards(const TActorContext& ctx)
{
    while (NextShardIdx < ShardIds.size()
            && (!MaxRequestsInFlight
                || Cookie2ShardIdx.size() < MaxRequestsInFlight))
    {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending DescribeSessionsRequest to shard %s",
            LogTag.c_str(),
            ShardIds[NextShardIdx].c_str());

        using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
        SendToShard(ctx, NextShardIdx, std::make_unique<TRequest>());
        ++NextShardIdx;
    }

    if (Cookie2ShardIdx.empty()) {
        // all the shards are done
        ReplyAndDie(ctx);
    }
}

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto shardIdx = FinishRequest(ev->Cookie);
    if (!shardIdx) {
        return;
    }

    auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %lu (error %s)",
        LogTag.c_str(),
        ShardIds[*shardIdx].c_str(),
        msg->Record.SessionsSize(),
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError())) {
        Error = msg->GetError();
        SyncNextShards(ctx);
        return;
    }

    using TRequest = TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsRequest;
    auto request = std::make_unique<TRequest>();
    request->DescribeSessionsResponse = std::move(msg->Record);
    NCloud::Send(ctx, Tablet, std::move(request), StartRequest(*shardIdx));
}

void TBatchedSyncShardSessionsActor::HandlePrepareSyncShardSessionsResponse(
    const TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        // the tablet is not in StateWork and rejects the requests
        Error = msg->GetError();
        ReplyAndDie(ctx);
        return;
    }

    const auto shardIdx = FinishRequest(ev->Cookie);
    if (!shardIdx) {
        return;
    }

    auto& record = msg->SyncShardSessionsRequest;

    const ui32 sessionCount = record.SessionsToCreateSize();
    if (!sessionCount) {
        // the shard is up to date
        SyncNextShards(ctx);
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending %u sessions to shard %s",
        LogTag.c_str(),
        sessionCount,
        ShardIds[*shardIdx].c_str());

    ShardIdx2SentSessionCount[*shardIdx] = sessionCount;

    using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
    auto request = std::make_unique<TRequest>();
    request->Record = std::move(record);
    SendToShard(ctx, *shardIdx, std::move(request));
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto shardIdx = FinishRequest(ev->Cookie);
    if (!shardIdx) {
        return;
    }

    const auto& shardId = ShardIds[*shardIdx];
    const auto& error = ev->Get()->GetError();
    if (HasError(error)) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] failed to create sessions: %s",
            LogTag.c_str(),
            shardId.c_str(),
            FormatError(error).c_str());

        Error = error;
    } else {
        ShardSessionsInfos.push_back(
            {shardId, ShardIdx2SentSessionCount[*shardIdx]});
    }

    SyncNextShards(ctx);
}

void TBatchedSyncShardSessionsActor::HandleTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    const auto shardIdx = FinishRequest(ev->Get()->Tag);
    if (!shardIdx) {
        return;
    }

    LOG_WARN(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] request timed out",
        LogTag.c_str(),
        ShardIds[*shardIdx].c_str());

    Error = MakeError(E_TIMEOUT, "shard hasn't responded in time");
    SyncNextShards(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TBatchedSyncShardSessionsActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Error = MakeError(E_REJECTED, "tablet is shutting down");
    ReplyAndDie(ctx);
}

void TBatchedSyncShardSessionsActor::ReplyAndDie(const TActorContext& ctx)
{
    {
        // notify tablet
        using TCompletion = TEvIndexTabletPrivate::TEvSyncSessionsCompleted;
        auto response = std::make_unique<TCompletion>(Error);
        response->ShardSessionsInfos = std::move(ShardSessionsInfos);
        NCloud::Send(ctx, Tablet, std::move(response));
    }

    if (RequestInfo->Sender != Tablet) {
        // reply to caller
        using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;
        auto response = std::make_unique<TResponse>(Error);
        NCloud::Reply(ctx, *RequestInfo, std::move(response));
    }

    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TBatchedSyncShardSessionsActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvents::TEvWakeup, HandleTimeout);

        HFunc(
            TEvIndexTablet::TEvDescribeSessionsResponse,
            HandleDescribeSessionsResponse);
        HFunc(
            TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsResponse,
            HandlePrepareSyncShardSessionsResponse);
        HFunc(
            TEvIndexTablet::TEvSyncShardSessionsResponse,
            HandleSyncShardSessionsResponse);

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

void TIndexTabletActor::StartBatchedSyncShardSessions(
    const TActorContext& ctx,
    TVector<TString> shardIds,
    TRequestInfoPtr requestInfo)
{
    auto actor = std::make_unique<TBatchedSyncShardSessionsActor>(
        LogTag,
        ctx.SelfID,
        std::move(shardIds),
        Config->GetMaxSyncShardSessionsRequestsInFlight(),
        Config->GetSyncShardSessionsRequestTimeout(),
        std::move(requestInfo));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

void TIndexTabletActor::HandlePrepareSyncShardSessions(
    const TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    using TResponse =
        TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsResponse;
    auto response = std::make_unique<TResponse>();
    auto& shardRequest = response->SyncShardSessionsRequest;

    const auto& describeResponse = ev->Get()->DescribeSessionsResponse;

    // the sessions which are not sent to the shard
    THashSet<TString> upToDateSessions;
    for (const auto& shardSession: describeResponse.GetSessions()) {
        const auto* session = FindSession(shardSession.GetSessionId());

        if (!session) {
            // TODO(#8091): the shard should destroy this session
            // (SessionsToDestroy)
            continue;
        }

        // Up to date: not an orphan, and the shard knows the latest subsession
        // which writes.
        // TODO(#8091): compare MaxSeqNo too. The latest subsession may only
        // read: a shard which doesn't know it isn't told about it.
        if (!shardSession.GetIsOrphan()
                && shardSession.GetMaxRwSeqNo() >= session->GetMaxRwSeqNo())
        {
            upToDateSessions.insert(shardSession.GetSessionId());
        }
    }

    for (auto& request: BuildCreateSessionRequests(upToDateSessions)) {
        *shardRequest.AddSessionsToCreate() = std::move(request);
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
