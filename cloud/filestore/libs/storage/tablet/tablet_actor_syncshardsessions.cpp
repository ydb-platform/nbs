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
//    The tablet processes one such request at a time, and a request is about
//    a batch: all the shards which have described their sessions by then;
// 3. SyncShardSessions to the shard, if it needs sessions.
// At most MaxRequestsInFlight shards are synced at a time, and each of them
// has at most one request in flight: when a shard is done, the next one is
// started. A request to a shard waits for the response for Timeout at most. A
// shard which fails or doesn't respond in time is skipped, and the sync
// completes with the last error.
class TBatchedSyncShardSessionsActor final
    : public TActorBootstrapped<TBatchedSyncShardSessionsActor>
{
private:
    enum class EStep
    {
        // DescribeSessions is sent to the shard
        DescribeSessions,
        // the shard has described its sessions and waits for the next batch
        WaitForBatch,
        // PrepareSyncShardSessions about the batch of the shard is sent to the
        // tablet
        PrepareSyncShardSessions,
        // SyncShardSessions is sent to the shard
        SyncShardSessions,
    };

    // A shard which has been started and is not done.
    struct TShardInFlight
    {
        EStep Step = EStep::DescribeSessions;
        // kept at the step WaitForBatch
        NProtoPrivate::TDescribeSessionsResponse DescribeSessionsResponse;
        // set at the step SyncShardSessions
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

    // The cookie of a request to a shard: the step of the request and the
    // index of the shard. The wakeup which times the request out has it as the
    // tag.
    static ui64 MakeCookie(EStep step, ui32 shardIdx)
    {
        return (static_cast<ui64>(step) << 32) | shardIdx;
    }

    static EStep GetStep(ui64 cookie)
    {
        return static_cast<EStep>(cookie >> 32);
    }

    static ui32 GetShardIdx(ui64 cookie)
    {
        return static_cast<ui32>(cookie);
    }

    TShardInFlight* FindShard(ui64 cookie);

    template <typename TRequest>
    void SendToShard(
        const TActorContext& ctx,
        ui32 shardIdx,
        std::unique_ptr<TRequest> request);

    void SyncNextShards(const TActorContext& ctx);
    void FinishShard(const TActorContext& ctx, ui32 shardIdx);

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
{}

void TBatchedSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    SyncNextShards(ctx);
}

////////////////////////////////////////////////////////////////////////////////

// Returns the shard of a request if it's still at the step of the request. A
// request to a shard is finished by its response or by its timeout, whichever
// comes first: the other one doesn't find the shard.
TBatchedSyncShardSessionsActor::TShardInFlight*
TBatchedSyncShardSessionsActor::FindShard(ui64 cookie)
{
    // the requests go to the shards [0, NextShardIdx)
    TABLET_VERIFY(GetShardIdx(cookie) < NextShardIdx);

    const auto it = ShardIdx2ShardInFlight.find(GetShardIdx(cookie));
    if (it == ShardIdx2ShardInFlight.end()
            || it->second.Step != GetStep(cookie))
    {
        return nullptr;
    }

    return &it->second;
}

template <typename TRequest>
void TBatchedSyncShardSessionsActor::SendToShard(
    const TActorContext& ctx,
    ui32 shardIdx,
    std::unique_ptr<TRequest> request)
{
    request->Record.SetFileSystemId(ShardIds[shardIdx]);

    const ui64 cookie =
        MakeCookie(ShardIdx2ShardInFlight[shardIdx].Step, shardIdx);
    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release(),
        {},   // flags
        cookie);

    if (Timeout) {
        ctx.Schedule(Timeout, new TEvents::TEvWakeup(cookie));
    }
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

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending DescribeSessionsRequest to shard %s",
            LogTag.c_str(),
            ShardIds[shardIdx].c_str());

        using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
        SendToShard(ctx, shardIdx, std::make_unique<TRequest>());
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

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* shard = FindShard(ev->Cookie);
    if (!shard) {
        return;
    }

    const ui32 shardIdx = GetShardIdx(ev->Cookie);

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
        // the tablet is not processing a batch
        SyncBatch(ctx);
    }
}

// Asks the tablet about the shards which have described their sessions by now.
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

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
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

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending %u sessions to shard %s",
            LogTag.c_str(),
            sessionCount,
            ShardIds[shardIdx].c_str());

        shard.Step = EStep::SyncShardSessions;
        shard.SentSessionCount = sessionCount;

        using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
        auto request = std::make_unique<TRequest>();
        request->Record = std::move(record);
        SendToShard(ctx, shardIdx, std::move(request));
        ++it;
    }

    SyncBatch(ctx);
    SyncNextShards(ctx);
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* shard = FindShard(ev->Cookie);
    if (!shard) {
        return;
    }

    const ui32 shardIdx = GetShardIdx(ev->Cookie);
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

void TBatchedSyncShardSessionsActor::HandleTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    // the tag is the cookie of the request
    const ui64 cookie = ev->Get()->Tag;
    if (!FindShard(cookie)) {
        return;
    }

    const ui32 shardIdx = GetShardIdx(cookie);

    LOG_WARN(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] request timed out",
        LogTag.c_str(),
        ShardIds[shardIdx].c_str());

    Error = MakeError(E_TIMEOUT, "shard hasn't responded in time");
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
