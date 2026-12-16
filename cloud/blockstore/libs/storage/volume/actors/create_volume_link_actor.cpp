#include "create_volume_link_actor.h"

#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/volume/actors/propagate_to_follower.h>

#include <cloud/storage/core/libs/common/format.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Keep retries bounded because unlink does not notify this actor.
// Recovery allows several host health checks even for immediate rejections.
constexpr ui32 MaxInitialDescribeAttempts = 3;
constexpr ui32 MaxRecoveryDescribeAttempts = 6;

enum EDescribeKind : ui64
{
    DESCRIBE_KIND_LEADER = 0,
    DESCRIBE_KIND_FOLLOWER = 1
};

// A BlobStorage-based overlay disk with a base disk checkpoint.
bool IsYdbOverlay(const NProto::TVolume& volume)
{
    const auto mediaKind = volume.GetStorageMediaKind();
    return (mediaKind == NProto::STORAGE_MEDIA_SSD ||
            mediaKind == NProto::STORAGE_MEDIA_HDD ||
            mediaKind == NProto::STORAGE_MEDIA_HYBRID) &&
           volume.GetBaseDiskId() && volume.GetBaseDiskCheckpointId();
}

}   // namespace

TCreateVolumeLinkActor::TCreateVolumeLinkActor(
        TString logPrefix,
        NActors::TActorId volumeActorId,
        TLeaderFollowerLink link,
        TFollowerDiskInfo::EState initialState)
    : LogPrefix(std::move(logPrefix))
    , VolumeActorId(volumeActorId)
    , Follower{
          .Link = std::move(link),
          .CreatedAt = TInstant::Now(),
          .State = initialState}
{}

void TCreateVolumeLinkActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    auto describeLocal = [&](const TString& diskId, EDescribeKind kind)
    {
        NCloud::Send(
            ctx,
            MakeSSProxyServiceId(),
            std::make_unique<TEvSSProxy::TEvDescribeVolumeRequest>(
                diskId,
                true),
            kind);
    };

    const auto& link = Follower.Link;
    describeLocal(link.LeaderDiskId, DESCRIBE_KIND_LEADER);
    if (!link.IsCrossCell()) {
        describeLocal(link.FollowerDiskId, DESCRIBE_KIND_FOLLOWER);
        return;
    }

    DescribeRemoteFollower(ctx);
}

void TCreateVolumeLinkActor::DescribeRemoteFollower(const TActorContext& ctx)
{
    ++RemoteDescribeAttempts;
    const auto& link = Follower.Link;

    // Disk IDs may coincide. Resolve the physical follower in its own cell.
    NCloud::Send(
        ctx,
        MakeCellProxyServiceId(),
        std::make_unique<TEvCellProxy::TEvDescribeVolumeRequest>(
            link.FollowerCellId,
            link.FollowerDiskId,
            TEvCellProxy::DefaultRequestTimeout),
        DESCRIBE_KIND_FOLLOWER);
}

void TCreateVolumeLinkActor::LinkVolumes(const TActorContext& ctx)
{
    if (!LeaderVolume.GetDiskId() || !FollowerVolume.GetDiskId()) {
        return;
    }

    const auto sourceSize =
        LeaderVolume.GetBlocksCount() * LeaderVolume.GetBlockSize();
    const auto targetSize =
        FollowerVolume.GetBlocksCount() * FollowerVolume.GetBlockSize();

    if (sourceSize > targetSize) {
        auto errorMessage = TStringBuilder()
                            << "The size of the leader disk "
                            << Follower.Link.LeaderDiskIdForPrint().Quote()
                            << " is larger than the size of follower disk "
                            << Follower.Link.FollowerDiskIdForPrint().Quote()
                            << " " << sourceSize << " > " << targetSize;
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s %s",
            LogPrefix.c_str(),
            errorMessage.c_str());

        FailLink(ctx, MakeError(E_ARGUMENT, errorMessage));
        return;
    }

    // Copy only owned blocks between overlays with matching geometry.
    // The caller must ensure both base checkpoints have identical contents,
    // including when the volumes are in different cells.
    const bool copyOverlay =
        IsYdbOverlay(LeaderVolume) && IsYdbOverlay(FollowerVolume) &&
        LeaderVolume.GetBlockSize() == FollowerVolume.GetBlockSize() &&
        LeaderVolume.GetBlocksCount() == FollowerVolume.GetBlocksCount();

    // A cross-cell overlay needs a compatible base selected by the caller.
    // Reject a plain target before publishing a link that would flatten it.
    if (Follower.Link.IsCrossCell() && LeaderVolume.GetBaseDiskId() &&
        !copyOverlay)
    {
        FailLink(
            ctx,
            MakeError(
                E_ARGUMENT,
                "Cross-cell overlay copy requires compatible YDB overlays"));
        return;
    }

    Follower.CopyMode = copyOverlay
                            ? TFollowerDiskInfo::ECopyMode::Overlay
                            : TFollowerDiskInfo::ECopyMode::Full;
    Follower.MediaKind = FollowerVolume.GetStorageMediaKind();
    Follower.State = TFollowerDiskInfo::EState::Created;
    PersistOnLeader(ctx);
}

void TCreateVolumeLinkActor::PersistOnLeader(const NActors::TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Persist %s on leader %s",
        LogPrefix.c_str(),
        Follower.Link.Describe().c_str(),
        Follower.Describe().c_str());

    auto request =
        std::make_unique<TEvVolumePrivate::TEvUpdateFollowerStateRequest>(
            Follower);

    NCloud::Send(ctx, VolumeActorId, std::move(request));
}

void TCreateVolumeLinkActor::PersistOnFollower(
    const NActors::TActorContext& ctx)
{
    NCloud::Register<TPropagateLinkToFollowerActor>(
        ctx,
        LogPrefix,
        CreateRequestInfo(SelfId(), 0, MakeIntrusive<TCallContext>()),
        Follower.Link,
        TPropagateLinkToFollowerActor::EReason::Creation);
}

void TCreateVolumeLinkActor::HandleDescribeVolumeResponse(
    const TEvSSProxy::TEvDescribeVolumeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto& diskId = (ev->Cookie == DESCRIBE_KIND_LEADER)
                             ? Follower.Link.LeaderDiskIdForPrint()
                             : Follower.Link.FollowerDiskIdForPrint();
    auto& volume =
        (ev->Cookie == DESCRIBE_KIND_LEADER) ? LeaderVolume : FollowerVolume;

    const auto& error = msg->GetError();
    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s %s Describe volume %s failed: %s",
            LogPrefix.c_str(),
            Follower.Link.Describe().c_str(),
            diskId.Quote().c_str(),
            FormatError(error).c_str());
        FailLink(ctx, error);
        return;
    }

    const auto& pathDescription = msg->PathDescription;
    const auto& volumeDescription =
        pathDescription.GetBlockStoreVolumeDescription();
    const auto& volumeConfig = volumeDescription.GetVolumeConfig();

    VolumeConfigToVolume(volumeConfig, "", volume);
    volume.SetTokenVersion(volumeDescription.GetTokenVersion());

    LinkVolumes(ctx);
}

void TCreateVolumeLinkActor::HandleRemoteDescribeVolumeResponse(
    const TEvCellProxy::TEvDescribeVolumeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto& error = msg->GetError();
    if (GetErrorKind(error) == EErrorKind::ErrorRetriable) {
        const bool recovering =
            Follower.State == TFollowerDiskInfo::EState::Created;
        const auto maxAttempts = recovering ? MaxRecoveryDescribeAttempts
                                            : MaxInitialDescribeAttempts;
        if (RemoteDescribeAttempts < maxAttempts) {
            const auto delay = RemoteDescribeRetryDelay.GetDelayAndIncrease();
            LOG_WARN(
                ctx,
                TBlockStoreComponents::VOLUME,
                "%s Describe follower %s failed (attempt %u/%u): %s, "
                "retrying in %s",
                LogPrefix.c_str(),
                Follower.Link.FollowerDiskIdForPrint().Quote().c_str(),
                RemoteDescribeAttempts,
                maxAttempts,
                FormatError(error).c_str(),
                FormatDuration(delay).c_str());

            ctx.Schedule(delay, new TEvents::TEvWakeup());
            return;
        }

        if (!recovering) {
            // Neither volume has persisted the link. Let the caller retry
            // CreateVolumeLink without finding a terminal Error record.
            ReplyAndDie(ctx, error);
            return;
        }
    }

    if (HasError(error)) {
        FailLink(ctx, error);
        return;
    }

    if (msg->Volume.GetDiskId() != Follower.Link.FollowerDiskId) {
        FailLink(
            ctx,
            MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "Describe of "
                    << Follower.Link.FollowerDiskIdForPrint().Quote()
                    << " returned disk " << msg->Volume.GetDiskId().Quote()));
        return;
    }

    FollowerVolume = msg->Volume;
    LinkVolumes(ctx);
}

void TCreateVolumeLinkActor::HandlePersistedOnLeader(
    const TEvVolumePrivate::TEvUpdateFollowerStateResponse::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* message = ev->Get();
    auto error = message->GetError();

    if (HasError(error)) {
        if (error.GetCode() == E_CANCELLED &&
            Follower.State == TFollowerDiskInfo::EState::Preparing)
        {
            NCloud::Register<TPropagateLinkToFollowerActor>(
                ctx,
                LogPrefix,
                CreateRequestInfo(VolumeActorId, 0, MakeIntrusive<TCallContext>()),
                Follower.Link,
                TPropagateLinkToFollowerActor::EReason::Destruction);
        }
        FailLink(ctx, error);
        return;
    }

    switch (message->Follower.State) {
        case TFollowerDiskInfo::EState::DataReady:
        case TFollowerDiskInfo::EState::LeadershipTransferred:
        case TFollowerDiskInfo::EState::Error: {
            FailLink(
                ctx,
                MakeError(
                    E_INVALID_STATE,
                    TStringBuilder()
                        << "unexpected follower state during link creation: "
                        << ToString(message->Follower.State).Quote()
                        << " error: "
                        << message->Follower.ErrorMessage.Quote()));
            break;
        }
        case TFollowerDiskInfo::EState::None:
        case TFollowerDiskInfo::EState::Created: {
            PersistOnFollower(ctx);
            break;
        }
        case TFollowerDiskInfo::EState::Preparing: {
            ReplyAndDie(ctx, error);
            break;
        }
    }
}

void TCreateVolumeLinkActor::HandlePersistedOnFollower(
    const TEvVolumePrivate::TEvLinkOnFollowerCreated::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* message = ev->Get();
    auto error = message->GetError();

    if (HasError(error)) {
        Follower.State = TFollowerDiskInfo::EState::Error;
        Follower.ErrorMessage = FormatError(error);
    } else {
        Follower.State = TFollowerDiskInfo::EState::Preparing;
    }
    PersistOnLeader(ctx);
}

void TCreateVolumeLinkActor::FailLink(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    Follower.State = TFollowerDiskInfo::EState::Error;
    Follower.ErrorMessage = FormatError(error);
    PersistOnLeader(ctx);
    ReplyAndDie(ctx, error);
}

void TCreateVolumeLinkActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    auto response = std::make_unique<TEvVolumePrivate::TEvCreateLinkFinished>(
        error,
        Follower.Link);
    NCloud::Send(ctx, VolumeActorId, std::move(response));

    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TCreateVolumeLinkActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvSSProxy::TEvDescribeVolumeResponse,
            HandleDescribeVolumeResponse);

        HFunc(
            TEvCellProxy::TEvDescribeVolumeResponse,
            HandleRemoteDescribeVolumeResponse);

        CFunc(TEvents::TEvWakeup::EventType, DescribeRemoteFollower);

        HFunc(
            TEvVolumePrivate::TEvUpdateFollowerStateResponse,
            HandlePersistedOnLeader);

        HFunc(
            TEvVolumePrivate::TEvLinkOnFollowerCreated,
            HandlePersistedOnFollower);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::VOLUME,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace NCloud::NBlockStore::NStorage

////////////////////////////////////////////////////////////////////////////////
