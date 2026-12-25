#include "tablet_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/map.h>
#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The sync of the shard sessions with LazyShardSessionsEnabled. A shard is
// synced in three steps:
// 1. DescribeSessions to the shard;
// 2. PrepareSyncShardSessions to the tablet: which sessions the shard needs.
//    The tablet processes one such request at a time. A shard which describes
//    its sessions while the tablet is free goes to the tablet at once, alone.
//    The shards which do it while the tablet is busy go together, as a batch,
//    when the tablet responds;
// 3. SyncShardSessions to the shard, if it needs sessions.
// At most MaxRequestsInFlight shards are synced at a time, and each of them
// has at most one request in flight: when a shard is done, the next one is
// started. A shard which fails or doesn't respond for Timeout is skipped, and
// the sync completes with the last error.
class TBatchedSyncShardSessionsActor final
    : public TActorBootstrapped<TBatchedSyncShardSessionsActor>
{
private:
    enum class EStep
    {
        DescribeSessions,           // the request is sent to the shard
        WaitForBatch,               // the tablet is busy with another batch
        PrepareSyncShardSessions,   // the batch is sent to the tablet
        SyncShardSessions,          // the request is sent to the shard
    };

    // A shard which has been started and is not done.
    struct TShardInFlight
    {
        EStep Step = EStep::DescribeSessions;
        NProtoPrivate::TDescribeSessionsResponse DescribeSessionsResponse;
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
    TMap<ui32, TShardInFlight> ShardIdx2ShardInFlight;
    // the shards at the step PrepareSyncShardSessions
    ui32 BatchSize = 0;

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

    void SyncBatch(const TActorContext& ctx);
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
{}

void TBatchedSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    SyncNextShards(ctx);
}

////////////////////////////////////////////////////////////////////////////////

// Called when the sync begins and when shards are done.
void TBatchedSyncShardSessionsActor::SyncNextShards(const TActorContext& ctx)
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

void TBatchedSyncShardSessionsActor::FinishShard(
    const TActorContext& ctx,
    ui32 shardIdx)
{
    ShardIdx2ShardInFlight.erase(shardIdx);
    SyncNextShards(ctx);
}

// Returns the shard if it waits for the response of the step. A request to a
// shard may get two responses: the one of the shard and the E_TIMEOUT one of
// SendToShard. The first one is handled, the second one doesn't find the shard
// at the step.
TBatchedSyncShardSessionsActor::TShardInFlight*
TBatchedSyncShardSessionsActor::FindShard(ui32 shardIdx, EStep step)
{
    // the requests go to the shards [0, NextShardIdx)
    TABLET_VERIFY(shardIdx < NextShardIdx);

    const auto it = ShardIdx2ShardInFlight.find(shardIdx);
    if (it == ShardIdx2ShardInFlight.end() || it->second.Step != step) {
        return nullptr;
    }

    return &it->second;
}

// The cookie of the request is the index of the shard.
template <typename TMethod>
void TBatchedSyncShardSessionsActor::SendToShard(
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

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto shardIdx = static_cast<ui32>(ev->Cookie);
    auto* shard = FindShard(shardIdx, EStep::DescribeSessions);
    if (!shard) {
        return;
    }

    auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %lu (error %s)",
        LogTag.c_str(),
        ShardIds[shardIdx].c_str(),
        msg->Record.SessionsSize(),
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError())) {
        Error = msg->GetError();
        FinishShard(ctx, shardIdx);
        return;
    }

    shard->Step = EStep::WaitForBatch;
    shard->DescribeSessionsResponse = std::move(msg->Record);
    if (!BatchSize) {
        // the tablet is free
        SyncBatch(ctx);
    }
}

// Sends the tablet a batch: the shards which wait for it.
void TBatchedSyncShardSessionsActor::SyncBatch(const TActorContext& ctx)
{
    using TRequest = TEvIndexTabletPrivate::TEvPrepareSyncShardSessionsRequest;
    auto request = std::make_unique<TRequest>();
    for (auto& [_, shard]: ShardIdx2ShardInFlight) {
        if (shard.Step == EStep::WaitForBatch) {
            shard.Step = EStep::PrepareSyncShardSessions;
            request->DescribeSessionsResponses.push_back(
                std::move(shard.DescribeSessionsResponse));
        }
    }

    BatchSize = static_cast<ui32>(request->DescribeSessionsResponses.size());
    if (!BatchSize) {
        return;
    }

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s Sending PrepareSyncShardSessionsRequest for %u shards",
        LogTag.c_str(),
        BatchSize);

    NCloud::Send(ctx, Tablet, std::move(request));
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

    if (msg->SyncShardSessionsRequests.size() != BatchSize) {
        auto message = ReportPrepareSyncShardSessionsRequestResponseMismatch(
            TStringBuilder() << LogTag << " shards in the response: "
                << msg->SyncShardSessionsRequests.size()
                << ", in the request: " << BatchSize);
        Error = MakeError(E_INVALID_STATE, std::move(message));
        ReplyAndDie(ctx);
        return;
    }

    // The request and the response have the shards of the batch in the order
    // of ShardIdx2ShardInFlight.
    ui32 i = 0;
    auto it = ShardIdx2ShardInFlight.begin();
    while (it != ShardIdx2ShardInFlight.end()) {
        const ui32 shardIdx = it->first;
        auto& shard = it->second;
        if (shard.Step != EStep::PrepareSyncShardSessions) {
            ++it;
            continue;
        }

        auto& record = msg->SyncShardSessionsRequests[i++];

        const ui32 sessionCount = record.SessionsToCreateSize();
        if (!sessionCount) {
            // the shard is up to date: it's done
            it = ShardIdx2ShardInFlight.erase(it);
            continue;
        }

        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s Sending %u sessions to shard %s",
            LogTag.c_str(),
            sessionCount,
            ShardIds[shardIdx].c_str());

        shard.Step = EStep::SyncShardSessions;
        shard.SentSessionCount = sessionCount;

        using TMethod = TEvIndexTablet::TSyncShardSessionsMethod;
        auto request = std::make_unique<TMethod::TRequest>();
        request->Record = std::move(record);
        SendToShard<TMethod>(ctx, shardIdx, std::move(request));
        ++it;
    }

    SyncBatch(ctx);
    SyncNextShards(ctx);
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsResponse(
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
            "%s[%s] failed to create sessions: %s",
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

    for (const auto& describeResponse: ev->Get()->DescribeSessionsResponses) {
        auto& shardRequest = response->SyncShardSessionsRequests.emplace_back();

        // the sessions which are not sent to the shard
        THashSet<TString> upToDateSessions;
        for (const auto& shardSession: describeResponse.GetSessions()) {
            const auto* session = FindSession(shardSession.GetSessionId());

            if (!session) {
                // TODO(#8091): the shard should destroy this session
                // (SessionsToDestroy)
                continue;
            }

            // Up to date: not an orphan, and the shard knows the latest
            // subsession which writes.
            // TODO(#8091): compare MaxSeqNo too. The latest subsession may
            // only read: a shard which doesn't know it isn't told about it.
            if (!shardSession.GetIsOrphan()
                    && shardSession.GetMaxRwSeqNo() >= session->GetMaxRwSeqNo())
            {
                upToDateSessions.insert(shardSession.GetSessionId());
            }
        }

        for (auto& request: BuildCreateSessionRequests(upToDateSessions)) {
            *shardRequest.AddSessionsToCreate() = std::move(request);
        }
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
