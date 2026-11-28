#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/algorithm.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TSyncShardSessionsActor final
    : public TActorBootstrapped<TSyncShardSessionsActor>
{
private:
    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    // The shards which get all their sessions in a single request. The
    // sessions of the other shards are created by per-session requests.
    const THashSet<TString> BatchShardIds;
    const ui32 MaxInflight;
    const TRequestInfoPtr RequestInfo;

    ui32 NextShardIdx = 0;
    ui32 Inflight = 0;

    NProto::TError Error;
    TMap<TString, TEvIndexTabletPrivate::TShardSessionsInfo> Shard2Info;

public:
    TSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        THashSet<TString> batchShardIds,
        ui32 maxInflight,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void ProcessShards(const TActorContext& ctx);

    void DescribeSessions(const TActorContext& ctx, ui32 shardIdx);
    void HandleDescribeSessionsResponse(
        const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void SyncShardSessions(
        const TActorContext& ctx,
        ui32 shardIdx,
        NProtoPrivate::TDescribeSessionsResponse response);
    void HandleSyncShardSessionsResponse(
        const TEvIndexTabletPrivate::TEvSyncShardSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleCreateSessionsResponse(
        const TEvIndexTablet::TEvCreateSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void OnShardProcessed(
        const TActorContext& ctx,
        ui32 shardIdx,
        const NProto::TError& error);

    void ReplyAndDie(const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TSyncShardSessionsActor::TSyncShardSessionsActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        THashSet<TString> batchShardIds,
        ui32 maxInflight,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , BatchShardIds(std::move(batchShardIds))
    , MaxInflight(maxInflight)
    , RequestInfo(std::move(requestInfo))
{}

void TSyncShardSessionsActor::Bootstrap(const TActorContext& ctx)
{
    ProcessShards(ctx);
    Become(&TThis::StateWork);
}

void TSyncShardSessionsActor::ProcessShards(const TActorContext& ctx)
{
    while (NextShardIdx < ShardIds.size()
            && (!MaxInflight || Inflight < MaxInflight))
    {
        DescribeSessions(ctx, NextShardIdx++);
        ++Inflight;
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
    const ui32 shardIdx = ev->Cookie;
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions described: %lu (error %s)",
        LogTag.c_str(),
        ShardIds[shardIdx].c_str(),
        msg->Record.SessionsSize(),
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError())) {
        OnShardProcessed(ctx, shardIdx, msg->GetError());
    } else {
        SyncShardSessions(ctx, shardIdx, std::move(msg->Record));
    }
}

void TSyncShardSessionsActor::SyncShardSessions(
    const TActorContext& ctx,
    ui32 shardIdx,
    NProtoPrivate::TDescribeSessionsResponse response)
{
    const auto& shardId = ShardIds[shardIdx];

    using TRequest = TEvIndexTabletPrivate::TEvSyncShardSessionsRequest;
    auto request = std::make_unique<TRequest>();
    request->ShardId = shardId;
    request->BatchEnabled = BatchShardIds.contains(shardId);
    request->Sessions = std::move(response);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending SyncShardSessionsRequest for shard %s",
        LogTag.c_str(),
        shardId.c_str());

    NCloud::Send(ctx, Tablet, std::move(request), shardIdx);
}

void TSyncShardSessionsActor::HandleSyncShardSessionsResponse(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    TABLET_VERIFY(ev->Cookie < ShardIds.size());
    const ui32 shardIdx = ev->Cookie;
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions synced: %lu (error %s)",
        LogTag.c_str(),
        msg->Info.ShardId.c_str(),
        msg->Info.SessionCount,
        FormatError(msg->GetError()).c_str());

    Shard2Info[ShardIds[shardIdx]] = std::move(msg->Info);

    if (!HasError(msg->GetError()) && msg->BatchSent) {
        // The tablet has sent the sessions to the shard in a single request,
        // the shard is processed when it responds.
        return;
    }

    OnShardProcessed(ctx, shardIdx, msg->GetError());
}

void TSyncShardSessionsActor::HandleCreateSessionsResponse(
    const TEvIndexTablet::TEvCreateSessionsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    TABLET_VERIFY(ev->Cookie < ShardIds.size());
    const ui32 shardIdx = ev->Cookie;
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions created (error %s)",
        LogTag.c_str(),
        ShardIds[shardIdx].c_str(),
        FormatError(msg->GetError()).c_str());

    OnShardProcessed(ctx, shardIdx, msg->GetError());
}

void TSyncShardSessionsActor::OnShardProcessed(
    const TActorContext& ctx,
    ui32 shardIdx,
    const NProto::TError& error)
{
    if (HasError(error)) {
        Error = error;
    }

    // there is no other info if the shard has failed to describe its sessions
    Shard2Info[ShardIds[shardIdx]].ShardId = ShardIds[shardIdx];

    --Inflight;
    ProcessShards(ctx);

    if (!Inflight) {
        // all the shards are processed
        ReplyAndDie(ctx);
    }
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

        HFunc(
            TEvIndexTablet::TEvDescribeSessionsResponse,
            HandleDescribeSessionsResponse);

        HFunc(
            TEvIndexTabletPrivate::TEvSyncShardSessionsResponse,
            HandleSyncShardSessionsResponse);

        HFunc(
            TEvIndexTablet::TEvCreateSessionsResponse,
            HandleCreateSessionsResponse);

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

void TIndexTabletActor::HandleSyncSessions(
    const TEvIndexTabletPrivate::TEvSyncSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    SyncSessionsScheduled = false;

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
        // one more sync will be started right after the running one
        SyncSessionsRequested = true;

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

    StartSyncSessions(ctx, std::move(requestInfo));
}

void TIndexTabletActor::StartSyncSessions(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo)
{
    SyncSessionsInProgress = true;
    SyncSessionsRequested = false;

    const auto& fileSystem = GetFileSystem();
    TVector<TString> shardIds(
        fileSystem.GetShardFileSystemIds().begin(),
        fileSystem.GetShardFileSystemIds().end());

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

    StartSyncSessions(ctx, std::move(requestInfo));
}

void TIndexTabletActor::OnSessionRequestStarted(const TString& clientId)
{
    ++SessionRequests[clientId].InProgress;
}

void TIndexTabletActor::OnSessionRequestCompleted(
    const TActorContext& ctx,
    const TString& clientId)
{
    auto it = SessionRequests.find(clientId);
    if (it == SessionRequests.end()) {
        Y_DEBUG_ABORT_UNLESS(0);
        return;
    }

    if (--it->second.InProgress) {
        return;
    }

    const bool skippedBySync = it->second.SkippedBySync;
    SessionRequests.erase(it);

    if (skippedBySync) {
        // the session of the client has been left out by the sync
        RequestSyncSessions(ctx);
    }
}

bool TIndexTabletActor::IsSessionBeingSynced(const TString& clientId) const
{
    return AnyOf(
        SessionsBeingSynced,
        [&] (const auto& x) {
            return x.second.contains(clientId);
        });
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
    for (const auto& shardSessionsInfo: msg->ShardSessionsInfos) {
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
            "%s Synced %lu sessions for shard %s",
            LogTag.c_str(),
            shardSessionsInfo.SessionCount,
            shardSessionsInfo.ShardId.c_str());

        sessionsSynced += shardSessionsInfo.SessionCount;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s Synced %u sessions for %lu shards",
        LogTag.c_str(),
        sessionsSynced,
        msg->ShardSessionsInfos.size());

    WorkerActors.erase(ev->Sender);
    SyncSessionsInProgress = false;

    ScheduleSyncSessions(ctx);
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
