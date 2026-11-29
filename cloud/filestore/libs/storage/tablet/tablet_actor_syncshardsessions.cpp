#include "tablet_actor.h"

#include "shard_request_actor.h"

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
// 3. a shard gets all its sessions in a single CreateSessions request. A
//    shard which can't process it - it works in adapter mode or doesn't know
//    this request yet - gets a CreateSession request per session.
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

    // a shard of the current batch
    struct TShard
    {
        // the shard can get all its sessions in a single request
        bool CreateSessionsSupported = false;
        // the sessions which are sent to the shard
        ui32 SessionCount = 0;
    };

    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // the max number of shards in a batch, 0 - all the shards
    const ui32 MaxBatchSize;
    // 0 - no timeout
    const TDuration Timeout;
    const TRequestInfoPtr RequestInfo;

    // The current batch: the shards [BatchBegin, BatchBegin + Batch.size()).
    ui32 BatchBegin = 0;
    TVector<TShard> Batch;
    // The shards of the batch which have described their sessions, in the
    // order of BatchRequest, and what they have described. The request is
    // sent to the tablet when the shards have described their sessions.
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

    TShard& GetShard(ui64 shardIdx);

    void StartWait(const TActorContext& ctx);
    ui64 MakeCookie(ui32 shardIdx) const;
    // false: the response is late, the sync doesn't wait for it anymore
    bool IsWaitedFor(ui64 cookie) const;
    static ui32 GetShardIdx(ui64 cookie);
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

    void HandleCreateSessionsResponse(
        const TEvIndexTablet::TEvCreateSessionsResponse::TPtr& ev,
        const TActorContext& ctx);
    void HandleCreateSessionResponse(
        const TEvIndexTablet::TEvCreateSessionResponse::TPtr& ev,
        const TActorContext& ctx);
    void OnSessionsCreated(
        const TActorContext& ctx,
        ui64 cookie,
        const NProto::TError& error);

    void CompleteBatch(const TActorContext& ctx);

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

TBatchedSyncShardSessionsActor::TShard&
TBatchedSyncShardSessionsActor::GetShard(ui64 shardIdx)
{
    TABLET_VERIFY(
        shardIdx >= BatchBegin && shardIdx < BatchBegin + Batch.size());
    return Batch[shardIdx - BatchBegin];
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

ui32 TBatchedSyncShardSessionsActor::GetShardIdx(ui64 cookie)
{
    return static_cast<ui32>(cookie);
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
        "%s %u requests to the shards [%u, %lu) timed out",
        LogTag.c_str(),
        Requests,
        BatchBegin,
        BatchBegin + Batch.size());

    Error = MakeError(E_TIMEOUT, "shards haven't responded in time");

    // the sync doesn't wait for these requests anymore
    ++WaitNo;
    Requests = 0;

    if (BatchRequest) {
        // the shards were describing their sessions
        SyncBatch(ctx);
    } else {
        CompleteBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::DescribeNextBatch(
    const TActorContext& ctx)
{
    BatchBegin += Batch.size();
    if (BatchBegin == ShardIds.size()) {
        // all the shards are processed
        ReplyAndDie(ctx);
        return;
    }

    ui32 batchSize = static_cast<ui32>(ShardIds.size()) - BatchBegin;
    if (MaxBatchSize) {
        batchSize = Min(batchSize, MaxBatchSize);
    }

    Batch.clear();
    Batch.resize(batchSize);
    DescribedShards.clear();
    BatchRequest = std::make_unique<TBatchRequest>();

    StartWait(ctx);
    for (ui32 i = 0; i < batchSize; ++i) {
        const ui32 shardIdx = BatchBegin + i;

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
    auto& shard = GetShard(shardIdx);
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
        shard.CreateSessionsSupported =
            msg->Record.GetCreateSessionsSupported();
        DescribedShards.push_back(shardIdx);
        BatchRequest->Shards.push_back({shardId, std::move(msg->Record)});
    }

    if (--Requests == 0) {
        SyncBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::SyncBatch(const TActorContext& ctx)
{
    if (DescribedShards.empty()) {
        // none of the shards of the batch has described its sessions
        CompleteBatch(ctx);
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
        // the tablet hasn't processed the request
        Error = msg->GetError();
        CompleteBatch(ctx);
        return;
    }

    if (msg->SessionsLeftOut) {
        Error = MakeError(
            E_REJECTED,
            "the sessions which have requests in flight are left out");
    }

    TABLET_VERIFY(msg->Sessions.size() == DescribedShards.size());

    StartWait(ctx);
    for (ui32 i = 0; i < DescribedShards.size(); ++i) {
        const ui32 shardIdx = DescribedShards[i];
        const auto& shardId = ShardIds[shardIdx];
        auto& shard = GetShard(shardIdx);
        auto& sessions = msg->Sessions[i];

        shard.SessionCount = sessions.SessionsSize();
        if (!shard.SessionCount) {
            continue;
        }

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET_WORKER,
            "%s Sending %u sessions to shard %s",
            LogTag.c_str(),
            shard.SessionCount,
            shardId.c_str());

        if (shard.CreateSessionsSupported) {
            using TRequest = TEvIndexTablet::TEvCreateSessionsRequest;
            auto request = std::make_unique<TRequest>();
            request->Record = std::move(sessions);
            request->Record.SetFileSystemId(shardId);

            ctx.Send(
                MakeIndexTabletProxyServiceId(),
                request.release(),
                {}, // flags
                MakeCookie(shardIdx));
            ++Requests;
            continue;
        }

        // the shard can't get its sessions in a single request
        for (auto& session: *sessions.MutableSessions()) {
            using TRequest = TEvIndexTablet::TEvCreateSessionRequest;
            auto request = std::make_unique<TRequest>();
            request->Record = std::move(session);
            request->Record.SetFileSystemId(shardId);

            ctx.Send(
                MakeIndexTabletProxyServiceId(),
                request.release(),
                {}, // flags
                MakeCookie(shardIdx));
            ++Requests;
        }
    }

    if (!Requests) {
        // the shards of the batch have all the sessions
        CompleteBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::HandleCreateSessionsResponse(
    const TEvIndexTablet::TEvCreateSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    OnSessionsCreated(ctx, ev->Cookie, ev->Get()->GetError());
}

void TBatchedSyncShardSessionsActor::HandleCreateSessionResponse(
    const TEvIndexTablet::TEvCreateSessionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    OnSessionsCreated(ctx, ev->Cookie, ev->Get()->GetError());
}

void TBatchedSyncShardSessionsActor::OnSessionsCreated(
    const TActorContext& ctx,
    ui64 cookie,
    const NProto::TError& error)
{
    if (!IsWaitedFor(cookie)) {
        return;
    }

    if (HasError(error)) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] failed to create sessions: %s",
            LogTag.c_str(),
            ShardIds[GetShardIdx(cookie)].c_str(),
            FormatError(error).c_str());

        Error = error;
    }

    if (--Requests == 0) {
        CompleteBatch(ctx);
    }
}

void TBatchedSyncShardSessionsActor::CompleteBatch(const TActorContext& ctx)
{
    for (ui32 i = 0; i < Batch.size(); ++i) {
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] sessions synced: %u",
            LogTag.c_str(),
            ShardIds[BatchBegin + i].c_str(),
            Batch[i].SessionCount);

        ShardSessionsInfos.push_back(
            {ShardIds[BatchBegin + i], Batch[i].SessionCount});
    }

    if (!DescribedShards.empty()) {
        // the tablet has been asked about the batch
        using TCompletion =
            TEvIndexTabletPrivate::TEvSyncShardSessionsBatchCompleted;
        NCloud::Send(ctx, Tablet, std::make_unique<TCompletion>());
    }

    DescribeNextBatch(ctx);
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
            TEvIndexTablet::TEvCreateSessionsResponse,
            HandleCreateSessionsResponse);
        HFunc(
            TEvIndexTablet::TEvCreateSessionResponse,
            HandleCreateSessionResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

using TDestroyStaleShardSessionActor = TShardRequestActor<
    TEvIndexTablet::TEvDestroySessionRequest,
    TEvIndexTablet::TEvDestroySessionResponse>;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::StartBatchedSyncSessions(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo)
{
    if (SyncSessionsInProgress) {
        // The running sync might have already processed some shards, so one
        // more is started right after it.
        SyncSessionsRequested = true;

        if (requestInfo->Sender != SelfId()) {
            using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;
            auto response = std::make_unique<TResponse>(MakeError(
                E_REJECTED,
                "sync of the shard sessions is postponed"));
            NCloud::Reply(ctx, *requestInfo, std::move(response));
        }

        // it might be the regular sync
        ScheduleSyncSessions(ctx);
        return;
    }

    SyncSessionsInProgress = true;
    SyncSessionsRequested = false;

    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();

    auto actor = std::make_unique<TBatchedSyncShardSessionsActor>(
        LogTag,
        ctx.SelfID,
        TVector<TString>(shardIds.begin(), shardIds.end()),
        Config->GetMaxShardSessionsSyncInflight(),
        Config->GetShardSessionsSyncTimeout(),
        std::move(requestInfo));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

void TIndexTabletActor::RequestSyncSessions(const TActorContext& ctx)
{
    auto requestInfo = CreateRequestInfo(
        SelfId(),
        0,   // cookie
        MakeIntrusive<TCallContext>());
    requestInfo->StartedTs = ctx.Now();

    StartBatchedSyncSessions(ctx, std::move(requestInfo));
}

void TIndexTabletActor::HandleSyncShardSessionsBatch(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsBatchRequest::TPtr& ev,
    const TActorContext& ctx)
{
    using TResponse = TEvIndexTabletPrivate::TEvSyncShardSessionsBatchResponse;
    auto response = std::make_unique<TResponse>();

    for (auto& shard: ev->Get()->Shards) {
        THashSet<TString> filter;
        for (auto& s: *shard.Sessions.MutableSessions()) {
            const auto* session = FindSession(s.GetSessionId());

            // The shard has a session the main tablet doesn't know about at
            // all (not even as orphan) - stale, remove it. See
            // HandleSyncShardSessions.
            if (!session) {
                NProtoPrivate::TDestroySessionRequest request;
                request.MutableHeaders()->SetClientId(s.GetClientId());
                request.MutableHeaders()->SetSessionId(s.GetSessionId());

                auto actor = std::make_unique<TDestroyStaleShardSessionActor>(
                    LogTag,
                    SelfId(),
                    nullptr,   // requestInfo
                    std::move(request),
                    TVector<TString>{shard.ShardId},
                    nullptr);   // response

                auto actorId = NCloud::Register(ctx, std::move(actor));
                WorkerActors.insert(actorId);
                continue;
            }

            // The shard doesn't need the session if it's active there and if
            // the shard isn't behind the main tablet: it knows the latest
            // subsession which writes.
            if (!s.GetIsOrphan()
                    && s.GetMaxRwSeqNo() >= session->GetMaxRwSeqNo())
            {
                filter.insert(*s.MutableSessionId());
            }
        }

        auto& sessions = response->Sessions.emplace_back();
        for (auto& request: BuildCreateSessionRequests(filter)) {
            const auto& clientId = GetClientId(request);
            if (SessionRequestsInFlight.contains(clientId)) {
                // the session is being changed by a request of its client, or
                // it might be
                response->SessionsLeftOut = true;
                continue;
            }

            // the session requests of the client are rejected until the
            // batch is completed
            SessionsBeingSynced.insert(clientId);

            // the shards don't need it, see CreateSessionsInShards
            request.SetNoFileStoreInfo(true);
            *sessions.AddSessions() = std::move(request);
        }
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

void TIndexTabletActor::HandleSyncShardSessionsBatchCompleted(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsBatchCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s The shards have got a batch of sessions",
        LogTag.c_str());

    SessionsBeingSynced.clear();
}

bool TIndexTabletActor::IsSessionBeingSynced(const TString& clientId) const
{
    return SessionsBeingSynced.contains(clientId);
}

}   // namespace NCloud::NFileStore::NStorage
