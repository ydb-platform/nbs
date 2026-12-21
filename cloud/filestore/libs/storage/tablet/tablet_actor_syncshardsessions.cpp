#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Syncs the sessions of the main tablet with the shards if the shard sessions
// are created lazily (see TStorageConfig::LazyShardSessionsEnabled). The
// shards are processed in batches, one by one. A batch is a limited number of
// shards:
// 1. the shards describe their sessions;
// 2. the tablet tells which sessions each of these shards needs;
// 3. a shard gets all its sessions in a single SyncShardSessions request.
//
// The sync doesn't wait for the shards longer than the timeout, neither at
// the first step nor at the third one: it goes on with the shards which have
// responded and completes with E_TIMEOUT.
class TBatchedSyncShardSessionsActor final
    : public TActorBootstrapped<TBatchedSyncShardSessionsActor>
{
private:
    using TBatchRequest =
        TEvIndexTabletPrivate::TEvSyncShardSessionsBatchRequest;

    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // the max number of shards in a batch, 0 - all the shards
    const ui32 MaxBatchSize;
    // 0 - no timeout
    const TDuration Timeout;
    const TRequestInfoPtr RequestInfo;

    // The current batch: the shards [BatchBegin, BatchEnd).
    ui32 BatchBegin = 0;
    ui32 BatchEnd = 0;
    // The shards of the batch which have described their sessions (their
    // indices in ShardIds), in the order of BatchRequest, and what they have
    // described. The request is sent to the tablet when the shards have
    // described their sessions.
    TVector<ui32> DescribedShards;
    std::unique_ptr<TBatchRequest> BatchRequest;
    // the requests to the shards which haven't been responded to yet
    ui32 Requests = 0;
    // The sync waits for the shards twice per batch, see the steps 1 and 3.
    // The number of the wait is the tag of its timeout and a part of the
    // cookie of its requests, see MakeCookie: the timeouts and the responses
    // of the previous waits are ignored.
    ui32 WaitNo = 0;

    NProto::TError Error;
    TVector<TEvIndexTabletPrivate::TShardSessionsInfo> ShardSessionsInfos;

public:
    TBatchedSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        ui32 maxBatchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void StartWait(const TActorContext& ctx);
    ui64 MakeCookie(ui32 shardIdx) const;
    // false: the response is late, the sync doesn't wait for it anymore
    bool IsWaitedFor(ui64 cookie) const;
    // the shard of the current batch whose request has the cookie
    ui32 GetShardIdx(ui64 cookie) const;
    void HandleWakeup(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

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
        ui32 maxBatchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , MaxBatchSize(maxBatchSize)
    , Timeout(timeout)
    , RequestInfo(std::move(requestInfo))
{}

void TBatchedSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    DescribeNextBatch(ctx);
}

void TBatchedSyncShardSessionsActor::StartWait(const TActorContext& ctx)
{
    ++WaitNo;
    if (Timeout) {
        ctx.Schedule(Timeout, new TEvents::TEvWakeup(WaitNo));
    }
}

ui64 TBatchedSyncShardSessionsActor::MakeCookie(ui32 shardIdx) const
{
    return (static_cast<ui64>(WaitNo) << 32) | shardIdx;
}

bool TBatchedSyncShardSessionsActor::IsWaitedFor(ui64 cookie) const
{
    return (cookie >> 32) == WaitNo;
}

ui32 TBatchedSyncShardSessionsActor::GetShardIdx(ui64 cookie) const
{
    const auto shardIdx = static_cast<ui32>(cookie);
    TABLET_VERIFY(BatchBegin <= shardIdx && shardIdx < BatchEnd);
    return shardIdx;
}

void TBatchedSyncShardSessionsActor::HandleWakeup(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    if (ev->Get()->Tag != WaitNo || !Requests) {
        // the shards have responded in time
        return;
    }

    LOG_WARN(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s %u requests to the shards [%u, %u) timed out",
        LogTag.c_str(),
        Requests,
        BatchBegin,
        BatchEnd);

    Error = MakeError(E_TIMEOUT, "shards haven't responded in time");

    // the sync doesn't wait for these requests anymore
    ++WaitNo;
    Requests = 0;

    if (BatchRequest) {
        // the shards were describing their sessions
        SyncBatch(ctx);
    } else {
        // the shards were getting their sessions
        DescribeNextBatch(ctx);
    }
}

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
    if (MaxBatchSize) {
        BatchEnd = Min(BatchEnd, BatchBegin + MaxBatchSize);
    }

    DescribedShards.clear();
    BatchRequest = std::make_unique<TBatchRequest>();

    StartWait(ctx);
    for (ui32 shardIdx = BatchBegin; shardIdx < BatchEnd; ++shardIdx) {
        auto request =
            std::make_unique<TEvIndexTablet::TEvDescribeSessionsRequest>();
        request->Record.SetFileSystemId(ShardIds[shardIdx]);

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending DescribeSessionsRequest to shard %s",
            LogTag.c_str(),
            ShardIds[shardIdx].c_str());

        ctx.Send(
            MakeIndexTabletProxyServiceId(),
            request.release(),
            {}, // flags
            MakeCookie(shardIdx));
        ++Requests;
    }
}

void TBatchedSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (!IsWaitedFor(ev->Cookie)) {
        return;
    }

    auto* msg = ev->Get();

    const ui32 shardIdx = GetShardIdx(ev->Cookie);
    const auto& shardId = ShardIds[shardIdx];
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %d (error %s)",
        LogTag.c_str(),
        shardId.c_str(),
        msg->Record.SessionsSize(),
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError())) {
        Error = msg->GetError();
    } else {
        DescribedShards.push_back(shardIdx);
        BatchRequest->Shards.push_back(std::move(msg->Record));
    }

    TABLET_VERIFY(Requests);
    if (--Requests == 0) {
        SyncBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::SyncBatch(const TActorContext& ctx)
{
    if (DescribedShards.empty()) {
        // none of the shards of the batch has described its sessions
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
        // the tablet doesn't process the requests, the next batches would
        // get the same
        Error = msg->GetError();
        ReplyAndDie(ctx);
        return;
    }

    TABLET_VERIFY(msg->Sessions.size() == DescribedShards.size());

    StartWait(ctx);
    for (ui32 i = 0; i < DescribedShards.size(); ++i) {
        const ui32 shardIdx = DescribedShards[i];
        const auto& shardId = ShardIds[shardIdx];
        auto& sessions = msg->Sessions[i];

        const ui32 sessionCount = sessions.SessionsToCreateSize();
        if (!sessionCount) {
            // the shard has all the sessions
            continue;
        }

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending %u sessions to shard %s",
            LogTag.c_str(),
            sessionCount,
            shardId.c_str());

        ShardSessionsInfos.push_back({shardId, sessionCount});

        using TRequest = TEvIndexTablet::TEvSyncShardSessionsRequest;
        auto request = std::make_unique<TRequest>();
        request->Record = std::move(sessions);
        request->Record.SetFileSystemId(shardId);

        ctx.Send(
            MakeIndexTabletProxyServiceId(),
            request.release(),
            {}, // flags
            MakeCookie(shardIdx));
        ++Requests;
    }

    if (!Requests) {
        // the shards of the batch have all the sessions
        DescribeNextBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTablet::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (!IsWaitedFor(ev->Cookie)) {
        return;
    }

    const ui32 shardIdx = GetShardIdx(ev->Cookie);
    const auto& error = ev->Get()->GetError();
    if (HasError(error)) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] failed to create sessions: %s",
            LogTag.c_str(),
            ShardIds[shardIdx].c_str(),
            FormatError(error).c_str());

        Error = error;
    }

    TABLET_VERIFY(Requests);
    if (--Requests == 0) {
        DescribeNextBatch(ctx);
    }
}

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

void TIndexTabletActor::StartBatchedSyncSessions(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo)
{
    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();

    auto actor = std::make_unique<TBatchedSyncShardSessionsActor>(
        LogTag,
        ctx.SelfID,
        TVector<TString>(shardIds.begin(), shardIds.end()),
        Config->GetMaxShardSessionsSyncInflight(),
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
        THashSet<TString> filter;
        for (const auto& s: shard.GetSessions()) {
            const auto* session = FindSession(s.GetSessionId());

            if (!session) {
                // TODO(#8091): the main tablet doesn't have the session, the
                // shard should destroy it (SessionsToDestroy)
                continue;
            }

            // The shard doesn't need the session if it's active there and if
            // the shard isn't behind the main tablet: it knows the latest
            // subsession which writes.
            // TODO(#8091): the latest subsession may be one which only reads.
            // A shard which doesn't know it is not taken for one which is
            // behind, and such a subsession is not sent to the shards.
            if (!s.GetIsOrphan()
                    && s.GetMaxRwSeqNo() >= session->GetMaxRwSeqNo())
            {
                filter.insert(s.GetSessionId());
            }
        }

        auto& sessions = response->Sessions.emplace_back();
        for (auto& request: BuildCreateSessionRequests(filter)) {
            *sessions.AddSessionsToCreate() = std::move(request);
        }
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NFileStore::NStorage
