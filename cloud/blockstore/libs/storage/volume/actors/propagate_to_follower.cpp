#include "propagate_to_follower.h"

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>

#include <cloud/storage/core/libs/actors/helpers.h>

#include <contrib/ydb/library/actors/core/log.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage {

///////////////////////////////////////////////////////////////////////////////

void SendUpdateLinkOnFollower(
    const NActors::TActorContext& ctx,
    const TCallContextPtr& callContext,
    const TLeaderFollowerLink& link,
    NProto::ELinkAction action)
{
    NProto::TUpdateLinkOnFollowerRequest record;
    record.MutableHeaders()->SetExactDiskIdMatch(true);
    record.SetLinkUUID(link.LinkUUID);
    record.SetDiskId(link.FollowerDiskId);
    record.SetFollowerCellId(link.FollowerCellId);
    record.SetLeaderDiskId(link.LeaderDiskId);
    record.SetLeaderCellId(link.LeaderCellId);
    record.SetAction(action);

    if (link.IsCrossCell()) {
        NCloud::Send(
            ctx,
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvUpdateLinkOnFollowerRequest>(
                callContext,
                link.FollowerCellId,
                std::move(record),
                TEvCellProxy::DefaultRequestTimeout));
        return;
    }

    NCloud::Send(
        ctx,
        MakeVolumeProxyServiceId(),
        std::make_unique<TEvService::TEvUpdateLinkOnFollowerRequest>(
            callContext,
            std::move(record)));
}

////////////////////////////////////////////////////////////////////////////////

TPropagateLinkToFollowerActor::TPropagateLinkToFollowerActor(
        TString logPrefix,
        TRequestInfoPtr requestInfo,
        TLeaderFollowerLink link,
        EReason reason)
    : LogPrefix(std::move(logPrefix))
    , RequestInfo(std::move(requestInfo))
    , Link(std::move(link))
    , Reason(reason)
{}

void TPropagateLinkToFollowerActor::Bootstrap(const NActors::TActorContext& ctx)
{
    Become(&TThis::StateWork);

    PersistOnFollower(ctx);
}

void TPropagateLinkToFollowerActor::PersistOnFollower(
    const NActors::TActorContext& ctx)
{
    ++TryCount;
    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Propagate link %s %s to follower (try #%lu)",
        LogPrefix.c_str(),
        ToString(Reason).c_str(),
        Link.Describe().c_str(),
        TryCount);

    auto action = NProto::LINK_ACTION_UNSPECIFIED;
    switch (Reason) {
        case EReason::Creation:
            action = NProto::LINK_ACTION_CREATE;
            break;
        case EReason::Destruction:
            action = NProto::LINK_ACTION_DESTROY;
            break;
        case EReason::DataTransferred:
            action = NProto::LINK_ACTION_COMPLETED;
            break;
    }

    auto callContext = RequestInfo->CallContext;
    if (!Link.IsCrossCell() && TryCount > 1) {
        // Local attempts may overlap. Keep their tracing state separate.
        callContext = MakeIntrusive<TCallContext>(callContext->RequestId);
    }
    SendUpdateLinkOnFollower(ctx, callContext, Link, action);

    // CellProxy reports its own timeout. Only local requests need a timer
    // while the update is still in flight.
    if (!Link.IsCrossCell()) {
        ScheduleRetry(ctx);
    }
}

void TPropagateLinkToFollowerActor::ScheduleRetry(
    const NActors::TActorContext& ctx)
{
    ctx.Schedule(
        DelayProvider.GetDelayAndIncrease(),
        new NActors::TEvents::TEvWakeup());
}

template <typename TEventPtr>
void TPropagateLinkToFollowerActor::HandlePersistedOnFollower(
    const TEventPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* message = ev->Get();
    const auto& error = message->GetError();
    const bool hasError = HasError(error);

    LOG_LOG(
        ctx,
        hasError ? NActors::NLog::PRI_ERROR : NActors::NLog::PRI_INFO,
        TBlockStoreComponents::VOLUME,
        "%s Propagated link %s %s to follower: %s",
        LogPrefix.c_str(),
        ToString(Reason).c_str(),
        Link.Describe().c_str(),
        FormatError(error).c_str());

    if (hasError && GetErrorKind(error) == EErrorKind::ErrorRetriable) {
        if (Link.IsCrossCell()) {
            ScheduleRetry(ctx);
        }
        return;
    }

    ReplyAndDie(ctx, error);
}

void TPropagateLinkToFollowerActor::HandleWakeup(
    const NActors::TEvents::TEvWakeup::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Y_UNUSED(ev);

    LOG_WARN(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Retrying link %s %s on follower after attempt #%lu",
        LogPrefix.c_str(),
        ToString(Reason).c_str(),
        Link.Describe().c_str(),
        TryCount);

    PersistOnFollower(ctx);
}

void TPropagateLinkToFollowerActor::ReplyAndDie(
    const NActors::TActorContext& ctx,
    const NProto::TError& error)
{
    switch (Reason) {
        case EReason::Creation: {
            auto response =
                std::make_unique<TEvVolumePrivate::TEvLinkOnFollowerCreated>(
                    error,
                    Link);

            NCloud::Reply(ctx, *RequestInfo, std::move(response));
            break;
        }
        case EReason::Destruction: {
            auto response =
                std::make_unique<TEvVolumePrivate::TEvLinkOnFollowerDestroyed>(
                    error,
                    Link);
            NCloud::Reply(ctx, *RequestInfo, std::move(response));
            break;
        }
        case EReason::DataTransferred: {
            auto response = std::make_unique<
                TEvVolumePrivate::TEvLinkOnFollowerDataTransferred>(
                error,
                Link);
            NCloud::Reply(ctx, *RequestInfo, std::move(response));
            break;
        }
    }

    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TPropagateLinkToFollowerActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvService::TEvUpdateLinkOnFollowerResponse,
            HandlePersistedOnFollower);

        HFunc(
            TEvCellProxy::TEvUpdateLinkOnFollowerResponse,
            HandlePersistedOnFollower);

        HFunc(NActors::TEvents::TEvWakeup, HandleWakeup);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::VOLUME,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace NCloud::NBlockStore::NStorage
