#include "tablet_actor.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::OnFastShardInitFailure(
    const NActors::TActorContext& ctx,
    const NProto::TError& error)
{
    ReportFastShardInitFailed(TStringBuilder()
        << LogTag << " FastShard init failed: " << FormatError(error));

    LOG_ERROR_S(ctx, TFileStoreComponents::TABLET,
        LogTag << " Switching tablet to BROKEN state due to the failed"
        << " FastShard init: " << FormatError(error));

    BrokenStateError = error;
    BecomeAux(ctx, STATE_ADAPTER_BROKEN);

    // allow pipes to connect
    SignalTabletActive(ctx);

    // resend pending WaitReady requests
    while (WaitReadyRequests) {
        ctx.Send(WaitReadyRequests.front().release());
        WaitReadyRequests.pop_front();
    }
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::CreateFastShard(const TActorContext& ctx)
{
    if (!FastShardFactory) {
        OnFastShardInitFailure(
            ctx,
            MakeError(E_INVALID_STATE, "FastShardFactory not initialized"));
        return;
    }

    const TString clientId = TStringBuilder()
        << GetFileSystemId() << "-" << TabletID();

    auto shard = FastShardFactory->CreateShard(
        GetFileSystemId(),
        clientId,
        GetFileSystem().GetFastShardConfig(),
        GetFileSystem().GetShardNo(),
        Executor()->Generation());

    // A shard that cannot be created breaks the tablet like a failed init.
    if (HasError(shard)) {
        using TCompletion = TEvIndexTabletPrivate::TEvFastShardInitCompleted;
        NCloud::Send(
            ctx,
            SelfId(),
            std::make_unique<TCompletion>(shard.GetError()));
        return;
    }

    FastShard = shard.ExtractResult();

    auto* actorSystem = ctx.ActorSystem();
    const auto selfId = SelfId();
    FastShard->Init().Subscribe(
        [actorSystem, selfId](const auto& future)
        {
            actorSystem->Send(
                selfId,
                new TEvIndexTabletPrivate::TEvFastShardInitCompleted(
                    future.GetValue()));
        });
}

void TIndexTabletActor::HandleFastShardInitCompleted(
    const TEvIndexTabletPrivate::TEvFastShardInitCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& error = ev->Get()->Error;
    if (HasError(error)) {
        //
        // A restart would retry the same init against the same storage and
        // most likely fail the same way, so the tablet stays up in the
        // broken state instead: it rejects requests with an error and can
        // be inspected. The storage group already retries retriable errors
        // inside Init.
        //

        OnFastShardInitFailure(ctx, error);
        return;
    }

    LOG_INFO_S(ctx, TFileStoreComponents::TABLET,
        LogTag << " FastShard initialized");

    BecomeAux(ctx, STATE_ADAPTER);

    ScheduleUpdateCounters(ctx);
    ScheduleCleanupSessions(ctx);
    CollectFastShardStats(ctx);
    RegisterFileStore(ctx);

    LOG_INFO_S(ctx, TFileStoreComponents::TABLET,
        LogTag << " Activating tablet");

    // allow pipes to connect
    SignalTabletActive(ctx);

    CompleteStateLoad();

    // resend pending WaitReady requests
    while (WaitReadyRequests) {
        ctx.Send(WaitReadyRequests.front().release());
        WaitReadyRequests.pop_front();
    }

    if (FastShardServer) {
        FastShardServer->RegisterShard(
            GetFileSystemId(),
            FastShard,
            GetGeneration());
    }

    RunRegularTasks(ctx);
}

}   // namespace NCloud::NFileStore::NStorage
