#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Syncs the sessions of the main tablet with the shards. The shards are
// processed in batches, one by one: the shards of a batch describe their
// sessions, then the tablet sends them the sessions which they need. A shard
// which doesn't respond in time is not waited for: it's reported as failed.
class TSyncShardSessionsActor final
    : public TActorBootstrapped<TSyncShardSessionsActor>
{
private:
    using TShard = TEvIndexTabletPrivate::TSyncShardSessionsRequest::TShard;

    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // The shards which get all their sessions in a single request. The
    // sessions of the other shards are created by per-session requests.
    const THashSet<TString> BatchShardIds;
    // the max number of shards in a batch, 0 - all the shards
    const ui32 MaxBatchSize;
    // the shards are not waited for longer than this, zero - no timeout
    const TDuration Timeout;
    const TRequestInfoPtr RequestInfo;

    // the first shard of the next batch
    ui32 NextShardIdx = 0;
    // the shards of the current batch which haven't described their sessions
    THashSet<ui32> DescribingShards;
    // the shards of the current batch which have described their sessions
    TVector<TShard> Shards;

    NProto::TError Error;
    TMap<TString, TEvIndexTabletPrivate::TShardSessionsInfo> Shard2Info;

public:
    TSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        THashSet<TString> batchShardIds,
        ui32 maxBatchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void ProcessNextBatch(const TActorContext& ctx);

    void DescribeSessions(const TActorContext& ctx, ui32 shardIdx);
    void HandleDescribeSessionsResponse(
        const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
        const TActorContext& ctx);
    void HandleDescribeSessionsTimeout(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);
    void OnShardFailed(const TString& shardId, const NProto::TError& error);

    void SyncShardSessions(const TActorContext& ctx);
    void HandleSyncShardSessionsResponse(
        const TEvIndexTabletPrivate::TEvSyncShardSessionsResponse::TPtr& ev,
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
        THashSet<TString> batchShardIds,
        ui32 maxBatchSize,
        TDuration timeout,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , BatchShardIds(std::move(batchShardIds))
    , MaxBatchSize(maxBatchSize)
    , Timeout(timeout)
    , RequestInfo(std::move(requestInfo))
{}

void TSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    ProcessNextBatch(ctx);
}

void TSyncShardSessionsActor::ProcessNextBatch(const TActorContext& ctx)
{
    if (NextShardIdx == ShardIds.size()) {
        // all the shards are processed
        ReplyAndDie(ctx);
        return;
    }

    ui32 batchSize = static_cast<ui32>(ShardIds.size()) - NextShardIdx;
    if (MaxBatchSize) {
        batchSize = Min(batchSize, MaxBatchSize);
    }

    for (ui32 i = 0; i < batchSize; ++i) {
        DescribingShards.insert(NextShardIdx);
        DescribeSessions(ctx, NextShardIdx++);
    }

    if (Timeout != TDuration::Zero()) {
        // the tag tells the batch which the timeout is scheduled for
        ctx.Schedule(Timeout, new TEvents::TEvWakeup(NextShardIdx));
    }
}

void TSyncShardSessionsActor::DescribeSessions(
    const TActorContext& ctx,
    ui32 shardIdx)
{
    const auto& shardId = ShardIds[shardIdx];

    auto request =
        std::make_unique<TEvIndexTablet::TEvDescribeSessionsRequest>();
    request->Record.SetFileSystemId(shardId);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending DescribeSessionsRequest to shard %s",
        LogTag.c_str(),
        shardId.c_str());

    ctx.Send(
        MakeIndexTabletProxyServiceId(),
        request.release(),
        {}, // flags
        shardIdx);
}

void TSyncShardSessionsActor::HandleDescribeSessionsResponse(
    const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    TABLET_VERIFY(ev->Cookie < ShardIds.size());
    const auto& shardId = ShardIds[ev->Cookie];
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %lu (error %s)",
        LogTag.c_str(),
        shardId.c_str(),
        msg->Record.SessionsSize(),
        FormatError(msg->GetError()).c_str());

    if (!DescribingShards.erase(static_cast<ui32>(ev->Cookie))) {
        // the shard hasn't responded in time, it's not waited for anymore
        return;
    }

    if (HasError(msg->GetError())) {
        OnShardFailed(shardId, msg->GetError());
    } else {
        Shards.push_back({
            shardId,
            BatchShardIds.contains(shardId),
            std::move(msg->Record)});
    }

    if (DescribingShards.empty()) {
        SyncShardSessions(ctx);
    }
}

void TSyncShardSessionsActor::HandleDescribeSessionsTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    if (ev->Get()->Tag != NextShardIdx || DescribingShards.empty()) {
        // the shards of that batch have described their sessions
        return;
    }

    for (const auto shardIdx: DescribingShards) {
        const auto& shardId = ShardIds[shardIdx];
        LOG_ERROR(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] sessions are not described in time",
            LogTag.c_str(),
            shardId.c_str());

        OnShardFailed(
            shardId,
            MakeError(E_TIMEOUT, "the shard hasn't responded in time"));
    }
    DescribingShards.clear();

    SyncShardSessions(ctx);
}

void TSyncShardSessionsActor::OnShardFailed(
    const TString& shardId,
    const NProto::TError& error)
{
    Error = error;

    // there is no other info about a shard which has failed to describe its
    // sessions
    auto& info = Shard2Info[shardId];
    info.ShardId = shardId;
    info.Error = error;
}

void TSyncShardSessionsActor::SyncShardSessions(const TActorContext& ctx)
{
    if (Shards.empty()) {
        // none of the shards of the batch has described its sessions
        ProcessNextBatch(ctx);
        return;
    }

    using TRequest = TEvIndexTabletPrivate::TEvSyncShardSessionsRequest;
    auto request = std::make_unique<TRequest>();
    request->Shards = std::move(Shards);
    Shards = {};

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending SyncShardSessionsRequest for %lu shards",
        LogTag.c_str(),
        request->Shards.size());

    NCloud::Send(ctx, Tablet, std::move(request));
}

void TSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        // the batch is not processed
        Error = msg->GetError();
    }

    for (auto& info: msg->ShardSessionsInfos) {
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] sessions synced: %u (error %s)",
            LogTag.c_str(),
            info.ShardId.c_str(),
            info.SessionCount,
            FormatError(info.Error).c_str());

        if (HasError(info.Error)) {
            Error = info.Error;
        }

        const auto shardId = info.ShardId;
        Shard2Info[shardId] = std::move(info);
    }

    // the shards of the batch have got their sessions
    ProcessNextBatch(ctx);
}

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
        for (auto& x: Shard2Info) {
            response->ShardSessionsInfos.push_back(std::move(x.second));
        }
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

STFUNC(TSyncShardSessionsActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvents::TEvWakeup, HandleDescribeSessionsTimeout);

        HFunc(
            TEvIndexTablet::TEvDescribeSessionsResponse,
            HandleDescribeSessionsResponse);

        HFunc(
            TEvIndexTabletPrivate::TEvSyncShardSessionsResponse,
            HandleSyncShardSessionsResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

class TCleanupSessionsActor final
    : public TActorBootstrapped<TCleanupSessionsActor>
{
private:
    const TString LogTag;
    const TActorId Tablet;
    const TRequestInfoPtr RequestInfo;
    const TVector<NProto::TSession> Sessions;

    size_t ResponsesCollected = 0;

public:
    TCleanupSessionsActor(
        TString logTag,
        TActorId tablet,
        TRequestInfoPtr requestInfo,
        TVector<NProto::TSession> sessions);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void DestroySessions(const TActorContext& ctx);
    void HandleSessionDestroyed(
        const TEvIndexTablet::TEvDestroySessionResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        const NProto::TError& error = {});
};

////////////////////////////////////////////////////////////////////////////////

TCleanupSessionsActor::TCleanupSessionsActor(
        TString logTag,
        TActorId tablet,
        TRequestInfoPtr requestInfo,
        TVector<NProto::TSession> sessions)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , RequestInfo(std::move(requestInfo))
    , Sessions(std::move(sessions))
{}

void TCleanupSessionsActor::Bootstrap(const TActorContext& ctx)
{
    DestroySessions(ctx);
    Become(&TThis::StateWork);
}

void TCleanupSessionsActor::DestroySessions(const TActorContext& ctx)
{
    for (size_t i = 0; i < Sessions.size(); ++i) {
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] initiating session cleanup",
            LogTag.c_str(),
            Sessions[i].GetSessionId().c_str());

        auto request =
            std::make_unique<TEvIndexTablet::TEvDestroySessionRequest>();

        auto* headers = request->Record.MutableHeaders();
        headers->SetSessionId(Sessions[i].GetSessionId());
        headers->SetClientId(Sessions[i].GetClientId());
        headers->SetSessionSeqNo(Sessions[i].GetMaxSeqNo());

        NCloud::Send(ctx, Tablet, std::move(request), i);
    }
}

void TCleanupSessionsActor::HandleSessionDestroyed(
    const TEvIndexTablet::TEvDestroySessionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    TABLET_VERIFY(ev->Cookie < Sessions.size());
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] session cleaned: (error %s)",
        LogTag.c_str(),
        Sessions[ev->Cookie].GetSessionId().c_str(),
        FormatError(msg->GetError()).c_str());

    if (++ResponsesCollected == Sessions.size()) {
        ReplyAndDie(ctx);
    }
}

void TCleanupSessionsActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    ReplyAndDie(ctx, MakeError(E_REJECTED, "tablet is shutting down"));
}

void TCleanupSessionsActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    {
        // notify tablet
        using TCompletion = TEvIndexTabletPrivate::TEvCleanupSessionsCompleted;
        auto response = std::make_unique<TCompletion>(error);
        NCloud::Send(ctx, Tablet, std::move(response));
    }

    if (RequestInfo->Sender != Tablet) {
        // reply to caller
        using TResponse = TEvIndexTabletPrivate::TEvCleanupSessionsResponse;
        auto response = std::make_unique<TResponse>(error);
        NCloud::Reply(ctx, *RequestInfo, std::move(response));
    }

    Die(ctx);
}

STFUNC(TCleanupSessionsActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvIndexTablet::TEvDestroySessionResponse, HandleSessionDestroyed);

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

void TIndexTabletActor::ScheduleSyncSessions(const TActorContext& ctx)
{
    if (!SyncSessionsScheduled) {
        auto period = Config->GetIdleSessionTimeout() / 3;
        if (Config->GetLazyShardSessionsEnabled()) {
            // the shards get the sessions mostly from the sync
            period = Min(period, Config->GetShardSessionsSyncPeriod());
        }

        ctx.Schedule(
            period,
            new TEvIndexTabletPrivate::TEvSyncSessionsRequest());
        SyncSessionsScheduled = true;
    }
}

void TIndexTabletActor::ScheduleSyncSessionsRetry(const TActorContext& ctx)
{
    const auto period = Config->GetShardSessionsSyncRetryPeriod();
    if (SyncSessionsRetryScheduled
            || SyncSessionsFailedShardIds.empty()
            || !Config->GetLazyShardSessionsEnabled()
            || period == TDuration::Zero())
    {
        return;
    }

    // The shards get the sessions mostly from the sync, so the ones which
    // have failed don't wait for the next regular sync.
    auto request =
        std::make_unique<TEvIndexTabletPrivate::TEvSyncSessionsRequest>();
    request->FailedShardsOnly = true;
    ctx.Schedule(period, request.release());
    SyncSessionsRetryScheduled = true;
}

void TIndexTabletActor::HandleSyncSessions(
    const TEvIndexTabletPrivate::TEvSyncSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (msg->FailedShardsOnly) {
        SyncSessionsRetryScheduled = false;
    } else {
        SyncSessionsScheduled = false;
    }

    using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;

    // session sync should be enabled only in the main tablet
    if (!IsMainTablet() || GetFileSystem().GetShardFileSystemIds().empty()) {
        auto response = std::make_unique<TResponse>();
        NCloud::Reply(ctx, *ev, std::move(response));

        LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
            "%s SyncSessions dud",
            LogTag.c_str());

        ScheduleSyncSessions(ctx);
        return;
    }

    if (Config->GetLazyShardSessionsEnabled() && SyncSessionsInProgress) {
        if (!msg->FailedShardsOnly) {
            // one more sync will be started right after the running one
            SyncSessionsRequested = true;
        }
        // The shards which have failed don't need it: the running sync
        // schedules their sync anew if they fail again.

        auto response = std::make_unique<TResponse>(MakeError(
            E_REJECTED,
            "sync of the shard sessions is postponed"));
        NCloud::Reply(ctx, *ev, std::move(response));

        ScheduleSyncSessions(ctx);
        return;
    }

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    StartSyncSessions(ctx, std::move(requestInfo), msg->FailedShardsOnly);
}

void TIndexTabletActor::StartSyncSessions(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    bool failedShardsOnly)
{
    SyncSessionsInProgress = true;
    SyncSessionsRequested = false;

    const auto& fileSystem = GetFileSystem();
    TVector<TString> shardIds;
    if (failedShardsOnly) {
        shardIds = SyncSessionsFailedShardIds;
    } else {
        shardIds.assign(
            fileSystem.GetShardFileSystemIds().begin(),
            fileSystem.GetShardFileSystemIds().end());
    }

    // The shards which work in adapter mode can't get all their sessions in
    // a single request, their sessions are created by per-session requests.
    THashSet<TString> batchShardIds;
    if (Config->GetLazyShardSessionsEnabled()) {
        const auto fastShardIds = GetFastShardIds(fileSystem);
        for (const auto& shardId: shardIds) {
            if (!fastShardIds.contains(shardId)) {
                batchShardIds.insert(shardId);
            }
        }
    }

    auto actor = std::make_unique<TSyncShardSessionsActor>(
        LogTag,
        ctx.SelfID,
        std::move(shardIds),
        std::move(batchShardIds),
        Config->GetMaxShardSessionsSyncInflight(),
        Config->GetShardSessionsSyncTimeout(),
        std::move(requestInfo));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

void TIndexTabletActor::RequestSyncSessions(const TActorContext& ctx)
{
    SyncSessionsRequested = true;
    StartSyncSessionsIfRequested(ctx);
}

void TIndexTabletActor::StartSyncSessionsIfRequested(const TActorContext& ctx)
{
    if (!SyncSessionsRequested || SyncSessionsInProgress) {
        return;
    }

    auto requestInfo = CreateRequestInfo(
        SelfId(),
        0,   // cookie
        MakeIntrusive<TCallContext>());
    requestInfo->StartedTs = ctx.Now();

    StartSyncSessions(
        ctx,
        std::move(requestInfo),
        false);  // failedShardsOnly
}

void TIndexTabletActor::OnSessionRequestStarted(const TString& clientId)
{
    ++SessionSyncStates[clientId].InProgress;
}

void TIndexTabletActor::OnSessionRequestCompleted(
    const TActorContext& ctx,
    const TString& clientId)
{
    auto it = SessionSyncStates.find(clientId);
    if (it == SessionSyncStates.end() || !it->second.InProgress) {
        Y_DEBUG_ABORT_UNLESS(0);
        return;
    }

    auto& state = it->second;
    if (--state.InProgress) {
        return;
    }

    const bool skippedBySync = state.SkippedBySync;
    state.SkippedBySync = false;
    if (!state.BeingSynced) {
        SessionSyncStates.erase(it);
    }

    if (skippedBySync) {
        // the session of the client has been left out by the sync
        RequestSyncSessions(ctx);
    }
}

void TIndexTabletActor::OnSessionSyncStarted(const TString& clientId)
{
    ++SessionSyncStates[clientId].BeingSynced;
}

void TIndexTabletActor::OnSessionSyncCompleted(const TString& clientId)
{
    auto it = SessionSyncStates.find(clientId);
    if (it == SessionSyncStates.end() || !it->second.BeingSynced) {
        Y_DEBUG_ABORT_UNLESS(0);
        return;
    }

    auto& state = it->second;
    if (--state.BeingSynced == 0 && state.InProgress == 0) {
        SessionSyncStates.erase(it);
    }
}

bool TIndexTabletActor::IsSessionBeingSynced(const TString& clientId) const
{
    // A session request of a client is sent to all the shards, so it overlaps
    // with the batch which the sync is sending if the batch has a (client,
    // shard) pair of this client and the shard hasn't responded yet.
    const auto* state = SessionSyncStates.FindPtr(clientId);
    return state && state->BeingSynced;
}

void TIndexTabletActor::HandleSyncSessionsCompleted(
    const TEvIndexTabletPrivate::TEvSyncSessionsCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s SyncSessions completed (%s)",
        LogTag.c_str(),
        FormatError(msg->GetError()).c_str());

    ui32 sessionsSynced = 0;
    // each sync processes all the shards which have failed before it
    SyncSessionsFailedShardIds.clear();
    for (const auto& shardSessionsInfo: msg->ShardSessionsInfos) {
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
            "%s Synced %u sessions for shard %s (%s)",
            LogTag.c_str(),
            shardSessionsInfo.SessionCount,
            shardSessionsInfo.ShardId.c_str(),
            FormatError(shardSessionsInfo.Error).c_str());

        sessionsSynced += shardSessionsInfo.SessionCount;
        if (HasError(shardSessionsInfo.Error)) {
            SyncSessionsFailedShardIds.push_back(shardSessionsInfo.ShardId);
        }
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s Synced %u sessions for %lu shards, %lu shards have failed",
        LogTag.c_str(),
        sessionsSynced,
        msg->ShardSessionsInfos.size(),
        SyncSessionsFailedShardIds.size());

    WorkerActors.erase(ev->Sender);
    SyncSessionsInProgress = false;

    ScheduleSyncSessions(ctx);
    ScheduleSyncSessionsRetry(ctx);
    StartSyncSessionsIfRequested(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::ScheduleCleanupSessions(const TActorContext& ctx)
{
    if (!CleanupSessionsScheduled) {
        ctx.Schedule(
            Config->GetIdleSessionTimeout(),
            new TEvIndexTabletPrivate::TEvCleanupSessionsRequest());
        CleanupSessionsScheduled = true;
    }
}

void TIndexTabletActor::HandleCleanupSessions(
    const TEvIndexTabletPrivate::TEvCleanupSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    CleanupSessionsScheduled = false;

    Metrics->SessionCleanupAttempts.fetch_add(
        1,
        std::memory_order_relaxed);

    auto sessions = GetTimedOutSessions(ctx.Now());
    if (sessions.empty()) {
        // nothing to do
        using TResponse = TEvIndexTabletPrivate::TEvCleanupSessionsResponse;
        auto response = std::make_unique<TResponse>();
        NCloud::Reply(ctx, *ev, std::move(response));

        ScheduleCleanupSessions(ctx);
        return;
    }

    Metrics->SessionTimeouts.fetch_add(
        sessions.size(),
        std::memory_order_relaxed);

    TVector<NProto::TSession> list(sessions.size());
    for (size_t i = 0; i < sessions.size(); ++i) {
        list[i].CopyFrom(*sessions[i]);
    }

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    auto actor = std::make_unique<TCleanupSessionsActor>(
        LogTag,
        ctx.SelfID,
        std::move(requestInfo),
        std::move(list));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

void TIndexTabletActor::HandleCleanupSessionsCompleted(
    const TEvIndexTabletPrivate::TEvCleanupSessionsCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s CleanupSessions completed (%s)",
        LogTag.c_str(),
        FormatError(msg->GetError()).c_str());

    WorkerActors.erase(ev->Sender);
    ScheduleCleanupSessions(ctx);
}

}   // namespace NCloud::NFileStore::NStorage
