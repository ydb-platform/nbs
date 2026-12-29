#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/hash.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The sync of the shard sessions with LazyShardSessionsEnabled. A shard is
// synced in three steps:
// 1. DescribeSessions to the shard;
// 2. PrepareSyncShardSessions to the tablet: which sessions the shard should
//    create and which ones it should destroy;
// 3. SyncShardSessions to the shard, if it has something to do.
// Each shard being synced has one request in flight, with at most
// MaxRequestsInFlight requests in flight across all shards.
// A shard which fails or doesn't respond for Timeout is skipped, and the sync
// completes with the last error.
class TSyncShardSessionsActor final
    : public TActorBootstrapped<TSyncShardSessionsActor>
{
private:
    enum class EStep
    {
        DescribeSessions,           // the request is sent to the shard
        PrepareSyncShardSessions,   // the request is sent to the tablet
        SyncShardSessions,          // the request is sent to the shard
    };

    // A shard which has been started and is not done.
    struct TShardInFlight
    {
        EStep Step = EStep::DescribeSessions;
        ui32 SentSessionCount = 0;
    };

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
    THashMap<ui32, TShardInFlight> ShardIdx2ShardInFlight;

    // The result, see TEvSyncSessionsCompleted: the last error and the shards
    // which have confirmed their sessions (the tablet logs them).
    NProto::TError Error;
    TVector<TEvIndexTabletPrivate::TShardSessionsInfo> ShardSessionsInfos;

public:
    TSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        ui32 maxRequestsInFlight,
        TDuration timeout,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void SyncNextShards(const TActorContext& ctx);
    void FinishShard(const TActorContext& ctx, ui32 shardIdx);
    TShardInFlight* FindShard(ui32 shardIdx, EStep step);

    template <typename TMethod>
    void SendToShard(
        const TActorContext& ctx,
        ui32 shardIdx,
        std::unique_ptr<typename TMethod::TRequest> request);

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

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TSyncShardSessionsActor::TSyncShardSessionsActor(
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
{}

void TSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    SyncNextShards(ctx);
}

////////////////////////////////////////////////////////////////////////////////

// Called when the sync begins and when a shard is done.
void TSyncShardSessionsActor::SyncNextShards(const TActorContext& ctx)
{
    while (NextShardIdx < ShardIds.size()
            && (!MaxRequestsInFlight
                || ShardIdx2ShardInFlight.size() < MaxRequestsInFlight))
    {
        const ui32 shardIdx = NextShardIdx++;
        ShardIdx2ShardInFlight[shardIdx].Step = EStep::DescribeSessions;

        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s Sending DescribeSessionsRequest to shard %s",
            LogTag.c_str(),
            ShardIds[shardIdx].c_str());

        using TMethod = TEvIndexTablet::TDescribeSessionsMethod;
        SendToShard<TMethod>(
            ctx,
            shardIdx,
            std::make_unique<TMethod::TRequest>());
    }

    if (ShardIdx2ShardInFlight.empty()) {
        // all the shards are done
        ReplyAndDie(ctx);
    }
}

void TSyncShardSessionsActor::FinishShard(
    const TActorContext& ctx,
    ui32 shardIdx)
{
    ShardIdx2ShardInFlight.erase(shardIdx);
    SyncNextShards(ctx);
}

// Returns the shard if it waits for the response of the step.
TSyncShardSessionsActor::TShardInFlight* TSyncShardSessionsActor::FindShard(
    ui32 shardIdx,
    EStep step)
{
    auto* shard = ShardIdx2ShardInFlight.FindPtr(shardIdx);
    return shard && shard->Step == step ? shard : nullptr;
}

// The cookie of the request is the index of the shard.
template <typename TMethod>
void TSyncShardSessionsActor::SendToShard(
    const TActorContext& ctx,
    ui32 shardIdx,
    std::unique_ptr<typename TMethod::TRequest> request)
{
    request->Record.SetFileSystemId(ShardIds[shardIdx]);

    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release(),
        {},         // flags
        shardIdx);  // cookie

    if (Timeout) {
        // The actor gets this response in Timeout. It's handled if the shard
        // hasn't responded by then, see FindShard.
        auto response = std::make_unique<typename TMethod::TResponse>(
            MakeError(E_TIMEOUT, "shard hasn't responded in time"));
        ctx.Schedule(
            Timeout,
            std::make_unique<IEventHandle>(
                ctx.SelfID,     // recipient
                ctx.SelfID,     // sender
                response.release(),
                0,              // flags
                shardIdx));     // cookie
    }
}

////////////////////////////////////////////////////////////////////////////////

void TSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto shardIdx = static_cast<ui32>(ev->Cookie);
    auto* shard = FindShard(shardIdx, EStep::DescribeSessions);
    if (!shard) {
        return;
    }

    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] failed to describe sessions: %s",
            LogTag.c_str(),
            ShardIds[shardIdx].c_str(),
            FormatError(msg->GetError()).c_str());

        Error = msg->GetError();
        FinishShard(ctx, shardIdx);
        return;
    }

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %lu",
        LogTag.c_str(),
        ShardIds[shardIdx].c_str(),
        msg->Record.SessionsSize());

    shard->Step = EStep::PrepareSyncShardSessions;

    using TRequest = TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsRequest;
    auto request = std::make_unique<TRequest>();
    request->DescribeSessionsResponse = std::move(msg->Record);
    NCloud::Send(
        ctx,
        Tablet,
        std::move(request),
        shardIdx);  // cookie
}

void TSyncShardSessionsActor::HandlePrepareSyncShardSessionsResponse(
    const TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        // the tablet rejects the requests: it's not in StateWork or it's frozen
        Error = msg->GetError();
        ReplyAndDie(ctx);
        return;
    }

    const auto shardIdx = static_cast<ui32>(ev->Cookie);
    auto* shard = FindShard(shardIdx, EStep::PrepareSyncShardSessions);
    if (!shard) {
        return;
    }

    auto& record = msg->SyncShardSessionsRequest;

    const ui32 sessionCount =
        record.SessionsToCreateSize() + record.SessionsToDestroySize();
    if (!sessionCount) {
        // the shard is up to date
        FinishShard(ctx, shardIdx);
        return;
    }

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s Sending %d sessions to create and %d to destroy to shard %s",
        LogTag.c_str(),
        record.SessionsToCreateSize(),
        record.SessionsToDestroySize(),
        ShardIds[shardIdx].c_str());

    shard->Step = EStep::SyncShardSessions;
    shard->SentSessionCount = sessionCount;

    using TMethod = TEvIndexTablet::TSyncShardSessionsMethod;
    auto request = std::make_unique<TMethod::TRequest>();
    request->Record = std::move(record);
    SendToShard<TMethod>(ctx, shardIdx, std::move(request));
}

void TSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto shardIdx = static_cast<ui32>(ev->Cookie);
    auto* shard = FindShard(shardIdx, EStep::SyncShardSessions);
    if (!shard) {
        return;
    }

    const auto& shardId = ShardIds[shardIdx];
    const auto& error = ev->Get()->GetError();
    if (HasError(error)) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] failed to sync sessions: %s",
            LogTag.c_str(),
            shardId.c_str(),
            FormatError(error).c_str());

        Error = error;
    } else {
        ShardSessionsInfos.push_back({shardId, shard->SentSessionCount});
    }

    FinishShard(ctx, shardIdx);
}

////////////////////////////////////////////////////////////////////////////////

void TSyncShardSessionsActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Error = MakeError(E_REJECTED, "tablet is shutting down");
    ReplyAndDie(ctx);
}

void TSyncShardSessionsActor::ReplyAndDie(const TActorContext& ctx)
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

STFUNC(TSyncShardSessionsActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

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

void TIndexTabletActor::StartSyncShardSessions(
    const TActorContext& ctx,
    TVector<TString> shardIds,
    TRequestInfoPtr requestInfo)
{
    if (SyncSessionsInProgress) {
        // The syncs don't overlap. A periodic one is skipped: the timer is
        // set again when the running sync completes.
        if (requestInfo->Sender != SelfId()) {
            using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;
            auto response = std::make_unique<TResponse>(MakeError(
                E_TRY_AGAIN,
                "sync of the shard sessions is in progress"));
            NCloud::Reply(ctx, *requestInfo, std::move(response));
        }
        return;
    }

    SyncSessionsInProgress = true;
    SyncSessionsRequested = false;

    auto actor = std::make_unique<TSyncShardSessionsActor>(
        LogTag,
        ctx.SelfID,
        std::move(shardIds),
        Config->GetMaxSyncShardSessionsRequestsInFlight(),
        Config->GetSyncShardSessionsRequestTimeout(),
        std::move(requestInfo));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

void TIndexTabletActor::RequestSyncSessions(const TActorContext& ctx)
{
    if (SyncSessionsInProgress) {
        // The running sync might have already processed some shards, so one
        // more is started when it completes.
        SyncSessionsRequested = true;
        return;
    }

    auto requestInfo = CreateRequestInfo(
        SelfId(),
        0,   // cookie
        MakeIntrusive<TCallContext>());
    requestInfo->StartedTs = ctx.Now();

    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();
    StartSyncShardSessions(
        ctx,
        TVector<TString>(shardIds.begin(), shardIds.end()),
        std::move(requestInfo));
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
            // only the shard has the session
            shardRequest.AddSessionsToDestroy(shardSession.GetSessionId());
            continue;
        }

        if (session->IsShardSessionUpToDate(shardSession)) {
            upToDateSessions.insert(shardSession.GetSessionId());
        }
    }

    for (auto& request: BuildCreateSessionRequests(upToDateSessions)) {
        *shardRequest.AddSessionsToCreate() = std::move(request);
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
