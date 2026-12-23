#include "tablet_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The sync of the shard sessions with LazyShardSessionsEnabled. The shards are
// processed in batches of at most BatchSize, one batch at a time:
// 1. DescribeSessions to the shards of the batch;
// 2. SyncShardSessionsBatch to the tablet: which sessions each shard needs;
// 3. SyncShardSessions to the shards which need sessions.
// The steps 1 and 3 wait for the shards for Timeout at most. A shard which
// fails or doesn't respond in time is skipped, and the sync completes with
// the last error.
class TBatchedSyncShardSessionsActor final
    : public TActorBootstrapped<TBatchedSyncShardSessionsActor>
{
private:
    using TBatchRequest =
        TEvIndexTabletPrivate::TEvSyncShardSessionsBatchRequest;

    // the steps which wait for the shards
    enum class EWait
    {
        DescribeSessions,
        SyncShardSessions,
    };

    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // 0 - all the shards are in one batch
    const ui32 BatchSize;
    // 0 - the waits are not limited
    const TDuration Timeout;
    const TRequestInfoPtr RequestInfo;

    // the current batch: ShardIds[BatchBegin, BatchEnd)
    ui32 BatchBegin = 0;
    ui32 BatchEnd = 0;
    // BatchRequest->Shards[i] has the sessions of ShardIds[DescribedShards[i]]
    TVector<ui32> DescribedShards;
    std::unique_ptr<TBatchRequest> BatchRequest;
    // SentSessionCounts[shardIdx]: the sessions sent to the shard at step 3
    TVector<ui32> SentSessionCounts;

    EWait Wait = EWait::DescribeSessions;
    // the requests of the current wait which have no response yet
    ui32 PendingShardRequests = 0;
    // Incremented when a wait ends. The requests have it in the cookie and
    // the wakeup in the tag: the ones of an ended wait are ignored.
    ui32 WaitNo = 0;

    // The result, see TEvSyncSessionsCompleted: the last error and the shards
    // which have confirmed their sessions (the tablet logs them).
    NProto::TError Error;
    TVector<TEvIndexTabletPrivate::TShardSessionsInfo> ShardSessionsInfos;

public:
    TBatchedSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        ui32 batchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    // sends the request to ShardIds[shardIdx] as a request of the current wait
    template <typename TRequest>
    void SendToShard(
        const TActorContext& ctx,
        ui32 shardIdx,
        std::unique_ptr<TRequest> request);

    void StartWait(const TActorContext& ctx, EWait wait);
    // false: the response is to a request of an ended wait
    bool IsWaitInProgress(ui64 cookie) const;
    static ui32 GetShardIdx(ui64 cookie);
    void HandleWakeup(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);
    void FinishWait(const TActorContext& ctx);

    void DescribeNextBatch(const TActorContext& ctx);
    void HandleDescribeSessionsResponse(
        const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void SyncBatch(const TActorContext& ctx);
    void HandleSyncShardSessionsBatchResponse(
        const TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse::TPtr& ev,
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
        ui32 batchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , BatchSize(batchSize)
    , Timeout(timeout)
    , RequestInfo(std::move(requestInfo))
    , SentSessionCounts(ShardIds.size())
{}

void TBatchedSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    DescribeNextBatch(ctx);
}

////////////////////////////////////////////////////////////////////////////////

template <typename TRequest>
void TBatchedSyncShardSessionsActor::SendToShard(
    const TActorContext& ctx,
    ui32 shardIdx,
    std::unique_ptr<TRequest> request)
{
    request->Record.SetFileSystemId(ShardIds[shardIdx]);

    // WaitNo in the high 32 bits, shardIdx in the low ones
    const ui64 cookie = (static_cast<ui64>(WaitNo) << 32) | shardIdx;
    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release(),
        {}, // flags
        cookie);
    ++PendingShardRequests;
}

void TBatchedSyncShardSessionsActor::StartWait(
    const TActorContext& ctx,
    EWait wait)
{
    Wait = wait;
    if (Timeout) {
        ctx.Schedule(Timeout, new TEvents::TEvWakeup(WaitNo));
    }
}

bool TBatchedSyncShardSessionsActor::IsWaitInProgress(ui64 cookie) const
{
    return (cookie >> 32) == WaitNo;
}

ui32 TBatchedSyncShardSessionsActor::GetShardIdx(ui64 cookie)
{
    return static_cast<ui32>(cookie);
}

void TBatchedSyncShardSessionsActor::HandleWakeup(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    if (ev->Get()->Tag != WaitNo) {
        // the wakeup of an ended wait
        return;
    }

    LOG_WARN(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s %u requests to the shards [%u, %u) timed out",
        LogTag.c_str(),
        PendingShardRequests,
        BatchBegin,
        BatchEnd);

    Error = MakeError(E_TIMEOUT, "shards haven't responded in time");
    FinishWait(ctx);
}

// all the responses have come, or the timeout has expired
void TBatchedSyncShardSessionsActor::FinishWait(const TActorContext& ctx)
{
    ++WaitNo;
    PendingShardRequests = 0;

    switch (Wait) {
        case EWait::DescribeSessions:
            SyncBatch(ctx);
            break;
        case EWait::SyncShardSessions:
            DescribeNextBatch(ctx);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

void TBatchedSyncShardSessionsActor::DescribeNextBatch(
    const TActorContext& ctx)
{
    BatchBegin = BatchEnd;
    if (BatchBegin == ShardIds.size()) {
        // all the shards are processed
        ReplyAndDie(ctx);
        return;
    }

    BatchEnd = static_cast<ui32>(ShardIds.size());
    if (BatchSize) {
        BatchEnd = Min(BatchEnd, BatchBegin + BatchSize);
    }

    DescribedShards.clear();
    BatchRequest = std::make_unique<TBatchRequest>();

    for (ui32 shardIdx = BatchBegin; shardIdx < BatchEnd; ++shardIdx) {
        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending DescribeSessionsRequest to shard %s",
            LogTag.c_str(),
            ShardIds[shardIdx].c_str());

        using TRequest = TEvIndexTablet::TEvDescribeSessionsRequest;
        SendToShard(ctx, shardIdx, std::make_unique<TRequest>());
    }

    StartWait(ctx, EWait::DescribeSessions);
}

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (!IsWaitInProgress(ev->Cookie)) {
        return;
    }

    auto* msg = ev->Get();

    const ui32 shardIdx = GetShardIdx(ev->Cookie);
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %lu (error %s)",
        LogTag.c_str(),
        ShardIds[shardIdx].c_str(),
        msg->Record.SessionsSize(),
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError())) {
        Error = msg->GetError();
    } else {
        DescribedShards.push_back(shardIdx);
        BatchRequest->Shards.push_back(std::move(msg->Record));
    }

    if (--PendingShardRequests == 0) {
        FinishWait(ctx);
    }
}

void TBatchedSyncShardSessionsActor::SyncBatch(const TActorContext& ctx)
{
    if (DescribedShards.empty()) {
        // no shard of the batch has described its sessions
        DescribeNextBatch(ctx);
        return;
    }

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending SyncShardSessionsBatchRequest for %lu shards",
        LogTag.c_str(),
        DescribedShards.size());

    NCloud::Send(ctx, Tablet, std::move(BatchRequest));
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsBatchResponse(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        // the tablet is not in StateWork and rejects the batches
        Error = msg->GetError();
        ReplyAndDie(ctx);
        return;
    }

    if (msg->ShardRequests.size() != DescribedShards.size()) {
        // ShardRequests[i] is for the shard DescribedShards[i]
        auto message = ReportSyncShardSessionsBatchRequestResponseMismatch(
            TStringBuilder() << LogTag << " shards in the response: "
                << msg->ShardRequests.size() << ", in the request: "
                << DescribedShards.size());
        Error = MakeError(E_INVALID_STATE, std::move(message));
        ReplyAndDie(ctx);
        return;
    }

    for (ui32 i = 0; i < DescribedShards.size(); ++i) {
        const ui32 shardIdx = DescribedShards[i];
        auto& shardRequest = msg->ShardRequests[i];

        const ui32 sessionCount = shardRequest.SessionsToCreateSize();
        if (!sessionCount) {
            // the shard is up to date
            continue;
        }

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending %u sessions to shard %s",
            LogTag.c_str(),
            sessionCount,
            ShardIds[shardIdx].c_str());

        SentSessionCounts[shardIdx] = sessionCount;

        using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
        auto request = std::make_unique<TRequest>();
        request->Record = std::move(shardRequest);
        SendToShard(ctx, shardIdx, std::move(request));
    }

    if (PendingShardRequests) {
        StartWait(ctx, EWait::SyncShardSessions);
    } else {
        // nothing is sent: all the shards of the batch are up to date
        DescribeNextBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (!IsWaitInProgress(ev->Cookie)) {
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
        ShardSessionsInfos.push_back({shardId, SentSessionCounts[shardIdx]});
    }

    if (--PendingShardRequests == 0) {
        FinishWait(ctx);
    }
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

STFUNC(TBatchedSyncShardSessionsActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvents::TEvWakeup, HandleWakeup);

        HFunc(
            TEvIndexTablet::TEvDescribeSessionsResponse,
            HandleDescribeSessionsResponse);
        HFunc(
            TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse,
            HandleSyncShardSessionsBatchResponse);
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
        Config->GetSyncShardSessionsBatchSize(),
        Config->GetSyncShardSessionsBatchTimeout(),
        std::move(requestInfo));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

void TIndexTabletActor::HandleSyncShardSessionsBatch(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsBatchRequest::TPtr& ev,
    const TActorContext& ctx)
{
    using TResponse = TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse;
    auto response = std::make_unique<TResponse>();

    for (const auto& shard: ev->Get()->Shards) {
        // the sessions which are not sent to the shard
        THashSet<TString> upToDateSessions;
        for (const auto& shardSession: shard.GetSessions()) {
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

        auto& shardRequest = response->ShardRequests.emplace_back();
        for (auto& request: BuildCreateSessionRequests(upToDateSessions)) {
            *shardRequest.AddSessionsToCreate() = std::move(request);
        }
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
