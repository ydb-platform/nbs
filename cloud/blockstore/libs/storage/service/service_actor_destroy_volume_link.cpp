#include "service_actor.h"

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/volume/actors/propagate_to_follower.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Cancel the link on the follower before unlinking the source. The follower
// may already own the disk while the source is waiting for its acknowledgment.
// If the follower rejects cancellation, keep the source link so source I/O
// stays blocked. Unlink the source only after cancellation succeeds or the
// follower no longer exists.
class TDestroyVolumeLinkActor final
    : public TActorBootstrapped<TDestroyVolumeLinkActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    TLeaderFollowerLink Link;
    NProto::TError FollowerUnlinkResult;

public:
    TDestroyVolumeLinkActor(
        TRequestInfoPtr requestInfo,
        TLeaderFollowerLink link);

    void Bootstrap(const TActorContext& ctx);

private:
    // Pin the UUID before the first remote mutation. An older destroy must
    // not unlink a new copy between the same two addresses.
    void GetLinkUUID(const TActorContext& ctx);

    void HandleGetLinkStatusResponse(
        const TEvVolume::TEvGetLinkStatusResponse::TPtr& ev,
        const TActorContext& ctx);

    void UnlinkLeaderVolumeFromFollower(const TActorContext& ctx);
    void RemoveLinkOnFollower(const TActorContext& ctx);

    void HandleUnlinkLeaderVolumeFromFollowerResponse(
        const TEvVolume::TEvUnlinkLeaderVolumeFromFollowerResponse::TPtr& ev,
        const TActorContext& ctx);

    // Only a successful destroy or an absent follower allows source unlink.
    template <typename TEventPtr>
    void HandleLinkRemovedOnFollower(
        const TEventPtr& ev,
        const NActors::TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        std::unique_ptr<TEvService::TEvDestroyVolumeLinkResponse> response);

private:
    STFUNC(StateWork);
};

////////////////////////////////////////////////////////////////////////////////

TDestroyVolumeLinkActor::TDestroyVolumeLinkActor(
        TRequestInfoPtr requestInfo,
        TLeaderFollowerLink link)
    : RequestInfo(std::move(requestInfo))
    , Link(std::move(link))
{}

void TDestroyVolumeLinkActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    if (Link.IsCrossCell()) {
        GetLinkUUID(ctx);
        return;
    }

    RemoveLinkOnFollower(ctx);
}

void TDestroyVolumeLinkActor::GetLinkUUID(const TActorContext& ctx)
{
    auto request = std::make_unique<TEvVolume::TEvGetLinkStatusRequest>(
        RequestInfo->CallContext);
    auto& record = request->Record;
    record.MutableHeaders()->SetExactDiskIdMatch(true);
    record.SetDiskId(Link.LeaderDiskId);
    record.SetLeaderDiskId(Link.LeaderDiskId);
    record.SetLeaderCellId(Link.LeaderCellId);
    record.SetFollowerDiskId(Link.FollowerDiskId);
    record.SetFollowerCellId(Link.FollowerCellId);
    record.SetLookupMode(NProto::LINK_LOOKUP_INCLUDE_PENDING_CREATION);
    NCloud::Send(ctx, MakeVolumeProxyServiceId(), std::move(request));
}

void TDestroyVolumeLinkActor::HandleGetLinkStatusResponse(
    const TEvVolume::TEvGetLinkStatusResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    auto error = msg->GetError();
    if (!HasError(error) && !msg->Record.GetLinkUUID()) {
        error = MakeError(
            E_INVALID_STATE,
            TStringBuilder() << "Cannot destroy link " << Link.Describe()
                             << " without a source-side UUID");
    }
    if (HasError(error)) {
        ReplyAndDie(
            ctx,
            std::make_unique<TEvService::TEvDestroyVolumeLinkResponse>(error));
        return;
    }

    Link.LinkUUID = msg->Record.GetLinkUUID();
    RemoveLinkOnFollower(ctx);
}

void TDestroyVolumeLinkActor::UnlinkLeaderVolumeFromFollower(
    const NActors::TActorContext& ctx)
{
    auto request =
        std::make_unique<TEvVolume::TEvUnlinkLeaderVolumeFromFollowerRequest>(
            RequestInfo->CallContext);
    if (Link.IsCrossCell()) {
        request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        request->Record.SetLinkUUID(Link.LinkUUID);
    }
    request->Record.SetDiskId(Link.LeaderDiskId);
    request->Record.SetLeaderCellId(Link.LeaderCellId);
    request->Record.SetFollowerDiskId(Link.FollowerDiskId);
    request->Record.SetFollowerCellId(Link.FollowerCellId);

    NCloud::Send(ctx, MakeVolumeProxyServiceId(), std::move(request));
}

void TDestroyVolumeLinkActor::RemoveLinkOnFollower(
    const NActors::TActorContext& ctx)
{
    SendUpdateLinkOnFollower(
        ctx,
        RequestInfo->CallContext,
        Link,
        NProto::LINK_ACTION_DESTROY);
}

void TDestroyVolumeLinkActor::HandleUnlinkLeaderVolumeFromFollowerResponse(
    const TEvVolume::TEvUnlinkLeaderVolumeFromFollowerResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* message = ev->Get();
    auto error = message->GetError();

    if (IsNotFoundSchemeShardError(error)) {
        error = FollowerUnlinkResult;
    }

    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::SERVICE,
            "Remove link on leader %s failed: %s",
            Link.LeaderDiskIdForPrint().Quote().data(),
            FormatError(error).data());
    }

    ReplyAndDie(
        ctx,
        std::make_unique<TEvService::TEvDestroyVolumeLinkResponse>(
            std::move(error)));
}

template <typename TEventPtr>
void TDestroyVolumeLinkActor::HandleLinkRemovedOnFollower(
    const TEventPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* message = ev->Get();
    const auto& error = message->GetError();
    FollowerUnlinkResult = error;

    if (HasError(error) && !IsNotFoundSchemeShardError(error)) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::SERVICE,
            "Remove link on follower %s failed: %s",
            Link.FollowerDiskIdForPrint().Quote().data(),
            FormatError(error).data());
        ReplyAndDie(
            ctx,
            std::make_unique<TEvService::TEvDestroyVolumeLinkResponse>(error));
        return;
    }

    UnlinkLeaderVolumeFromFollower(ctx);
}

void TDestroyVolumeLinkActor::ReplyAndDie(
    const TActorContext& ctx,
    std::unique_ptr<TEvService::TEvDestroyVolumeLinkResponse> response)
{
    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TDestroyVolumeLinkActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvVolume::TEvGetLinkStatusResponse, HandleGetLinkStatusResponse);

        HFunc(
            TEvCellProxy::TEvUpdateLinkOnFollowerResponse,
            HandleLinkRemovedOnFollower);

        HFunc(
            TEvVolume::TEvUnlinkLeaderVolumeFromFollowerResponse,
            HandleUnlinkLeaderVolumeFromFollowerResponse);

        HFunc(
            TEvService::TEvUpdateLinkOnFollowerResponse,
            HandleLinkRemovedOnFollower);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TServiceActor::HandleDestroyVolumeLink(
    const TEvService::TEvDestroyVolumeLinkRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto requestInfo =
        CreateRequestInfo(ev->Sender, ev->Cookie, msg->CallContext);

    const auto& request = msg->Record;

    if (request.GetFollowerDiskId().empty()) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::SERVICE,
            "Empty Leader DiskId in DestroyVolumeLink");

        auto response =
            std::make_unique<TEvService::TEvDestroyVolumeLinkResponse>(
                MakeError(E_ARGUMENT, "Leader volume name cannot be empty"));
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }
    if (request.GetFollowerDiskId().empty()) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::SERVICE,
            "Empty Follower DiskId in DestroyVolumeLink");

        auto response =
            std::make_unique<TEvService::TEvDestroyVolumeLinkResponse>(
                MakeError(E_ARGUMENT, "Follower volume name cannot be empty"));
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    const auto& followerCellId =
        request.GetFollowerCellId() ? request.GetFollowerCellId() : CellId;

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::SERVICE,
        "DestroyVolumeLink leader: %s/%s, follower: %s/%s",
        CellId.Quote().data(),
        request.GetLeaderDiskId().Quote().data(),
        followerCellId.Quote().data(),
        request.GetFollowerDiskId().Quote().data());

    NCloud::Register<TDestroyVolumeLinkActor>(
        ctx,
        std::move(requestInfo),
        TLeaderFollowerLink{
            .LeaderDiskId = request.GetLeaderDiskId(),
            .LeaderCellId = CellId,
            .FollowerDiskId = request.GetFollowerDiskId(),
            .FollowerCellId = followerCellId});
}

}   // namespace NCloud::NBlockStore::NStorage
