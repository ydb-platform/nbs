#include "tablet_actor.h"

#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TSyncShardSessionsOneByOneActor final
    : public TActorBootstrapped<TSyncShardSessionsOneByOneActor>
{
private:
    const TString LogTag;
    const TActorId Tablet;
    const TVector<TString> ShardIds;
    const TRequestInfoPtr RequestInfo;

    NProto::TError Error;
    TMap<TString, TEvIndexTabletPrivate::TShardSessionsInfo> Shard2Info;

public:
    TSyncShardSessionsOneByOneActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        TRequestInfoPtr requestInfo);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void DescribeSessions(const TActorContext& ctx);
    void HandleDescribeSessionsResponse(
        const TEvIndexTablet::TEvDescribeSessionsResponse::TPtr& ev,
        const TActorContext& ctx);

    void SyncShardSessionsOneByOne(
        const TActorContext& ctx,
        const TString& shardId,
        NProtoPrivate::TDescribeSessionsResponse response);
    void HandleSyncShardSessionsOneByOneResponse(
        const TEvIndexTabletPrivate::TEvSyncShardSessionsOneByOneResponse::TPtr&
            ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TSyncShardSessionsOneByOneActor::TSyncShardSessionsOneByOneActor(
        TString logTag,
        TActorId tablet,
        TVector<TString> shardIds,
        TRequestInfoPtr requestInfo)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , ShardIds(std::move(shardIds))
    , RequestInfo(std::move(requestInfo))
{}

void TSyncShardSessionsOneByOneActor::Bootstrap(const TActorContext& ctx)
{
    DescribeSessions(ctx);
    Become(&TThis::StateWork);
}

void TSyncShardSessionsOneByOneActor::DescribeSessions(const TActorContext& ctx)
{
    ui32 cookie = 0;
    for (const auto& shardId: ShardIds) {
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
            cookie++);
    }
}

void TSyncShardSessionsOneByOneActor::HandleDescribeSessionsResponse(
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

    if (HasError(msg->GetError())) {
        Error = msg->GetError();
        Shard2Info[shardId] = {};

        if (Shard2Info.size() == ShardIds.size()) {
            ReplyAndDie(ctx);
        }
    } else {
        SyncShardSessionsOneByOne(ctx, shardId, std::move(msg->Record));
    }
}

void TSyncShardSessionsOneByOneActor::SyncShardSessionsOneByOne(
    const TActorContext& ctx,
    const TString& shardId,
    NProtoPrivate::TDescribeSessionsResponse response)
{
    using TRequest = TEvIndexTabletPrivate::TEvSyncShardSessionsOneByOneRequest;
    auto request = std::make_unique<TRequest>();
    request->ShardId = shardId;
    request->Sessions = std::move(response);

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET_WORKER,
        "%s Sending SyncShardSessionsOneByOneRequest for shard %s",
        LogTag.c_str(),
        shardId.c_str());

    ctx.Send(Tablet, request.release());
}

void TSyncShardSessionsOneByOneActor::HandleSyncShardSessionsOneByOneResponse(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsOneByOneResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] sessions synced: %lu (error %s)",
        LogTag.c_str(),
        msg->Info.ShardId.c_str(),
        msg->Info.SessionCount,
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError())) {
        Error = msg->GetError();
    }

    Shard2Info[msg->Info.ShardId] = std::move(msg->Info);
    if (Shard2Info.size() == ShardIds.size()) {
        ReplyAndDie(ctx);
    }
}

void TSyncShardSessionsOneByOneActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Error = MakeError(E_REJECTED, "tablet is shutting down");
    ReplyAndDie(ctx);
}

void TSyncShardSessionsOneByOneActor::ReplyAndDie(const TActorContext& ctx)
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

STFUNC(TSyncShardSessionsOneByOneActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvIndexTablet::TEvDescribeSessionsResponse,
            HandleDescribeSessionsResponse);

        HFunc(
            TEvIndexTabletPrivate::TEvSyncShardSessionsOneByOneResponse,
            HandleSyncShardSessionsOneByOneResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::TABLET_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse>
class TCleanupSessionsActor final
    : public TActorBootstrapped<TCleanupSessionsActor<TResponse>>
{
private:
    using TBase = TActorBootstrapped<TCleanupSessionsActor<TResponse>>;

    const TString LogTag;
    const TActorId Tablet;
    const TRequestInfoPtr RequestInfo;
    const TVector<NProto::TSession> Sessions;

    size_t ResponsesCollected = 0;
    // the first error of DestroySessionInternal
    NProto::TError FirstError;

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
        const TEvIndexTablet::TEvDestroySessionInternalResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx, const NProto::TError& error);
};

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse>
TCleanupSessionsActor<TResponse>::TCleanupSessionsActor(
        TString logTag,
        TActorId tablet,
        TRequestInfoPtr requestInfo,
        TVector<NProto::TSession> sessions)
    : LogTag(std::move(logTag))
    , Tablet(tablet)
    , RequestInfo(std::move(requestInfo))
    , Sessions(std::move(sessions))
{}

template <typename TResponse>
void TCleanupSessionsActor<TResponse>::Bootstrap(const TActorContext& ctx)
{
    DestroySessions(ctx);
    TBase::Become(&TCleanupSessionsActor<TResponse>::StateWork);
}

template <typename TResponse>
void TCleanupSessionsActor<TResponse>::DestroySessions(
    const TActorContext& ctx)
{
    for (size_t i = 0; i < Sessions.size(); ++i) {
        LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
            "%s[%s] initiating session cleanup",
            LogTag.c_str(),
            Sessions[i].GetSessionId().c_str());

        using TRequest = TEvIndexTablet::TEvDestroySessionInternalRequest;
        auto request = std::make_unique<TRequest>();

        auto* headers = request->Record.MutableHeaders();
        headers->SetSessionId(Sessions[i].GetSessionId());
        headers->SetClientId(Sessions[i].GetClientId());
        headers->SetSessionSeqNo(Sessions[i].GetMaxSeqNo());

        NCloud::Send(ctx, Tablet, std::move(request), i);
    }
}

template <typename TResponse>
void TCleanupSessionsActor<TResponse>::HandleSessionDestroyed(
    const TEvIndexTablet::TEvDestroySessionInternalResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    TABLET_VERIFY(ev->Cookie < Sessions.size());
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET_WORKER,
        "%s[%s] session cleaned: (error %s)",
        LogTag.c_str(),
        Sessions[ev->Cookie].GetSessionId().c_str(),
        FormatError(msg->GetError()).c_str());

    if (HasError(msg->GetError()) && !HasError(FirstError)) {
        FirstError = msg->GetError();
    }

    if (++ResponsesCollected == Sessions.size()) {
        ReplyAndDie(ctx, FirstError);
    }
}

template <typename TResponse>
void TCleanupSessionsActor<TResponse>::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    ReplyAndDie(ctx, MakeError(E_REJECTED, "tablet is shutting down"));
}

template <typename TResponse>
void TCleanupSessionsActor<TResponse>::ReplyAndDie(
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
        auto response = std::make_unique<TResponse>(error);
        NCloud::Reply(ctx, *RequestInfo, std::move(response));
    }

    TBase::Die(ctx);
}

template <typename TResponse>
STFUNC(TCleanupSessionsActor<TResponse>::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvIndexTablet::TEvDestroySessionInternalResponse,
            HandleSessionDestroyed);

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
        const auto lazyPeriod = Config->GetShardSessionsSyncPeriod();
        if (Config->GetLazyShardSessionsEnabled() && lazyPeriod) {
            period = Min(period, lazyPeriod);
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

    TVector<TString> shardIds;
    // session sync should be enabled only in the main tablet
    if (IsMainTablet()) {
        for (const auto& shardId: GetFileSystem().GetShardFileSystemIds()) {
            shardIds.push_back(shardId);
        }
    }

    if (shardIds.empty()) {
        using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;
        auto response = std::make_unique<TResponse>();
        NCloud::Reply(ctx, *ev, std::move(response));

        LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
            "%s SyncSessions dud",
            LogTag.c_str());

        ScheduleSyncSessions(ctx);
        return;
    }

    if (SyncShardSessionsInProgress) {
        // The syncs don't overlap. A periodic one is skipped: the timer is
        // set again when the running sync completes.
        using TResponse = TEvIndexTabletPrivate::TEvSyncSessionsResponse;
        auto response = std::make_unique<TResponse>(MakeError(
            E_TRY_AGAIN,
            "sync of the shard sessions is in progress"));
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    if (Config->GetLazyShardSessionsEnabled()) {
        StartSyncShardSessions(ctx, std::move(requestInfo));
        return;
    }

    auto actor = std::make_unique<TSyncShardSessionsOneByOneActor>(
        LogTag,
        ctx.SelfID,
        std::move(shardIds),
        std::move(requestInfo));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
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
    SyncShardSessionsInProgress = false;

    // the next periodic sync
    ScheduleSyncSessions(ctx);

    if (SyncShardSessionsPostponed) {
        SyncShardSessionsPostponed = false;
        StartSyncShardSessions(
            ctx,
            nullptr);   // requestInfo
    }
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
    Metrics->SessionTimeouts.fetch_add(
        sessions.size(),
        std::memory_order_relaxed);

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    using TResponse = TEvIndexTabletPrivate::TEvCleanupSessionsResponse;
    CleanupSessions<TResponse>(ctx, std::move(requestInfo), sessions);
}

template <typename TResponse>
void TIndexTabletActor::CleanupSessions(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    const TVector<TSession*>& sessions)
{
    if (sessions.empty()) {
        // nothing to destroy
        NCloud::Reply(ctx, *requestInfo, std::make_unique<TResponse>());
        ScheduleCleanupSessions(ctx);
        return;
    }

    TVector<NProto::TSession> list(sessions.size());
    for (size_t i = 0; i < sessions.size(); ++i) {
        list[i].CopyFrom(*sessions[i]);
    }

    auto actor = std::make_unique<TCleanupSessionsActor<TResponse>>(
        LogTag,
        ctx.SelfID,
        std::move(requestInfo),
        std::move(list));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

// for SyncShardSessions, which is in tablet_actor_createsession.cpp
template void TIndexTabletActor::CleanupSessions<
    TEvIndexTablet::TEvSyncShardSessionsResponse>(
        const TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        const TVector<TSession*>& sessions);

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
