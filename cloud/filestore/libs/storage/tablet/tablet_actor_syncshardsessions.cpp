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
// processed in batches of at most BatchSize, one batch at a time. A batch has
// three steps:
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

    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // 0 - all the shards are in one batch
    const ui32 BatchSize;
    // 0 - the steps 1 and 3 are not limited in time
    const TDuration Timeout;
    const TRequestInfoPtr RequestInfo;

    // the current batch: ShardIds[BatchBegin, BatchEnd)
    ui32 BatchBegin = 0;
    ui32 BatchEnd = 0;
    std::unique_ptr<TBatchRequest> BatchRequest;
    TVector<ui32> ShardIdx2SentSessionCount;

    ui32 PendingShardRequests = 0;
    // The tag of the wakeup which ends the current step. The wakeup of a step
    // which has ended in time has another tag and is ignored.
    ui64 TimeoutTag = 0;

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
    STFUNC(StateDescribeSessions);
    STFUNC(StateSyncBatch);
    STFUNC(StateSyncShardSessions);

    template <typename TRequest>
    void SendToShard(
        const TActorContext& ctx,
        ui32 shardIdx,
        std::unique_ptr<TRequest> request);
    bool IsInBatch(ui32 shardIdx) const;
    void ScheduleTimeout(const TActorContext& ctx);
    bool HandleTimeout(
        const TActorContext& ctx,
        const TEvents::TEvWakeup& msg);

    void DescribeNextBatch(const TActorContext& ctx);
    void HandleDescribeSessionsResponse(
        const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
        const TActorContext& ctx);
    void HandleDescribeSessionsTimeout(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void SyncBatch(const TActorContext& ctx);
    void HandleSyncShardSessionsBatchResponse(
        const TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleSyncShardSessionsResponse(
        const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
        const TActorContext& ctx);
    void HandleSyncShardSessionsTimeout(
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
        ui32 batchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , BatchSize(batchSize)
    , Timeout(timeout)
    , RequestInfo(std::move(requestInfo))
    , ShardIdx2SentSessionCount(ShardIds.size())
{}

void TBatchedSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    DescribeNextBatch(ctx);
}

////////////////////////////////////////////////////////////////////////////////

template <typename TRequest>
void TBatchedSyncShardSessionsActor::SendToShard(
    const TActorContext& ctx,
    ui32 shardIdx,
    std::unique_ptr<TRequest> request)
{
    // The cookie of a request is the index of its shard. The requests go only
    // to the shards of the current batch, see IsInBatch.
    TABLET_VERIFY(IsInBatch(shardIdx));

    request->Record.SetFileSystemId(ShardIds[shardIdx]);

    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release(),
        {},         // flags
        shardIdx);  // cookie
    ++PendingShardRequests;
}

// false: a late response of a shard of a previous batch
bool TBatchedSyncShardSessionsActor::IsInBatch(ui32 shardIdx) const
{
    return BatchBegin <= shardIdx && shardIdx < BatchEnd;
}

void TBatchedSyncShardSessionsActor::ScheduleTimeout(const TActorContext& ctx)
{
    if (Timeout) {
        ctx.Schedule(Timeout, new TEvents::TEvWakeup(++TimeoutTag));
    }
}

// false: the wakeup of a step which has ended in time
bool TBatchedSyncShardSessionsActor::HandleTimeout(
    const TActorContext& ctx,
    const TEvents::TEvWakeup& msg)
{
    if (msg.Tag != TimeoutTag) {
        return false;
    }

    LOG_WARN(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s %u requests to the shards [%u, %u) timed out",
        LogTag.c_str(),
        PendingShardRequests,
        BatchBegin,
        BatchEnd);

    Error = MakeError(E_TIMEOUT, "shards haven't responded in time");
    return true;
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

    Become(&TThis::StateDescribeSessions);

    BatchRequest = std::make_unique<TBatchRequest>();
    BatchRequest->DescribeSessionsResponses.resize(BatchEnd - BatchBegin);

    PendingShardRequests = 0;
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

    ScheduleTimeout(ctx);
}

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    // the cookie is the index of a shard which a request has gone to
    TABLET_VERIFY(ev->Cookie < BatchEnd);
    const auto shardIdx = static_cast<ui32>(ev->Cookie);
    if (!IsInBatch(shardIdx)) {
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
    } else {
        BatchRequest->DescribeSessionsResponses[shardIdx - BatchBegin] =
            std::move(msg->Record);
    }

    if (--PendingShardRequests == 0) {
        SyncBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    if (HandleTimeout(ctx, *ev->Get())) {
        SyncBatch(ctx);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TBatchedSyncShardSessionsActor::SyncBatch(const TActorContext& ctx)
{
    Become(&TThis::StateSyncBatch);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending SyncShardSessionsBatchRequest for shards [%u, %u)",
        LogTag.c_str(),
        BatchBegin,
        BatchEnd);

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

    const ui32 batchSize = BatchEnd - BatchBegin;
    if (msg->SyncShardSessionsRequests.size() != batchSize) {
        auto message = ReportSyncShardSessionsBatchRequestResponseMismatch(
            TStringBuilder() << LogTag << " shards in the response: "
                << msg->SyncShardSessionsRequests.size()
                << ", in the request: " << batchSize);
        Error = MakeError(E_INVALID_STATE, std::move(message));
        ReplyAndDie(ctx);
        return;
    }

    Become(&TThis::StateSyncShardSessions);

    PendingShardRequests = 0;
    for (ui32 shardIdx = BatchBegin; shardIdx < BatchEnd; ++shardIdx) {
        auto& record = msg->SyncShardSessionsRequests[shardIdx - BatchBegin];

        const ui32 sessionCount = record.SessionsToCreateSize();
        if (!sessionCount) {
            // The shard is up to date, or it hasn't described its sessions:
            // DescribeSessions has failed or timed out.
            continue;
        }

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending %u sessions to shard %s",
            LogTag.c_str(),
            sessionCount,
            ShardIds[shardIdx].c_str());

        ShardIdx2SentSessionCount[shardIdx] = sessionCount;

        using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
        auto request = std::make_unique<TRequest>();
        request->Record = std::move(record);
        SendToShard(ctx, shardIdx, std::move(request));
    }

    if (PendingShardRequests) {
        ScheduleTimeout(ctx);
    } else {
        DescribeNextBatch(ctx);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    // the cookie is the index of a shard which a request has gone to
    TABLET_VERIFY(ev->Cookie < BatchEnd);
    const auto shardIdx = static_cast<ui32>(ev->Cookie);
    if (!IsInBatch(shardIdx)) {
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
        ShardSessionsInfos.push_back(
            {shardId, ShardIdx2SentSessionCount[shardIdx]});
    }

    if (--PendingShardRequests == 0) {
        DescribeNextBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    if (HandleTimeout(ctx, *ev->Get())) {
        DescribeNextBatch(ctx);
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

////////////////////////////////////////////////////////////////////////////////

STFUNC(TBatchedSyncShardSessionsActor::StateDescribeSessions)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvIndexTablet::TEvDescribeSessionsResponse,
            HandleDescribeSessionsResponse);
        HFunc(TEvents::TEvWakeup, HandleDescribeSessionsTimeout);

        IgnoreFunc(TEvIndexTablet::TEvSyncShardSessionsResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

STFUNC(TBatchedSyncShardSessionsActor::StateSyncBatch)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse,
            HandleSyncShardSessionsBatchResponse);

        IgnoreFunc(TEvIndexTablet::TEvDescribeSessionsResponse);
        IgnoreFunc(TEvIndexTablet::TEvSyncShardSessionsResponse);
        IgnoreFunc(TEvents::TEvWakeup);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

STFUNC(TBatchedSyncShardSessionsActor::StateSyncShardSessions)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvIndexTablet::TEvSyncShardSessionsResponse,
            HandleSyncShardSessionsResponse);
        HFunc(TEvents::TEvWakeup, HandleSyncShardSessionsTimeout);

        IgnoreFunc(TEvIndexTablet::TEvDescribeSessionsResponse);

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

    for (const auto& describeResponse: ev->Get()->DescribeSessionsResponses) {
        auto& shardRequest = response->SyncShardSessionsRequests.emplace_back();
        if (!describeResponse) {
            // The shard hasn't described its sessions: DescribeSessions has
            // failed (e.g. the shard is restarting) or timed out. It's not
            // known which sessions the shard needs, so nothing is sent to it.
            continue;
        }

        // the sessions which are not sent to the shard
        THashSet<TString> upToDateSessions;
        for (const auto& shardSession: describeResponse->GetSessions()) {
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
