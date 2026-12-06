#include "follower_disk_actor.h"

#include <cloud/blockstore/libs/storage/api/partition.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/partition_nonrepl/config.h>
#include <cloud/blockstore/libs/storage/partition_nonrepl/copy_overlay_range.h>
#include <cloud/blockstore/libs/storage/partition_nonrepl/part_nonrepl.h>
#include <cloud/blockstore/libs/storage/stats_service/stats_service_events_private.h>
#include <cloud/blockstore/libs/storage/volume/actors/propagate_to_follower.h>
#include <cloud/blockstore/libs/storage/volume/actors/volume_as_partition_actor.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/media.h>

using namespace NActors;

namespace NCloud::NBlockStore::NStorage {

namespace {

constexpr auto RestartVolumeTabletDelay = TDuration::Seconds(30);

////////////////////////////////////////////////////////////////////////////////

EDirectCopyPolicy GetDirectCopyUsage(const TFollowerDiskActorParams& params)
{
    const bool sameCell = params.FollowerDiskInfo.Link.LeaderCellId ==
                           params.FollowerDiskInfo.Link.FollowerCellId;
    const bool bothDiskRegistry =
        IsDiskRegistryMediaKind(params.LeaderMediaKind) &&
        IsDiskRegistryMediaKind(params.FollowerDiskInfo.MediaKind);
    return (sameCell && bothDiskRegistry) ? EDirectCopyPolicy::CanUse
                                           : EDirectCopyPolicy::DoNotUse;
}

}   // namespace

///////////////////////////////////////////////////////////////////////////////

#define BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(name, ns)                       \
    HFunc(                                                                     \
        ns::TEv##name##Request,                                                \
        ForwardRequestToLeaderPartition<ns::T##name##Method>)                  \
// BLOCKSTORE_FORWARD_TO_LEADER_PARTITION

///////////////////////////////////////////////////////////////////////////////

TFollowerDiskActor::TFollowerDiskActor(
        const TLogTitle& parentLogTitle,
        TStorageConfigPtr config,
        TDiagnosticsConfigPtr diagnosticConfig,
        IProfileLogPtr profileLog,
        IBlockDigestGeneratorPtr digestGenerator,
        TFollowerDiskActorParams params)
    : TNonreplicatedPartitionMigrationCommonActor(
          static_cast<IMigrationOwner*>(this),
          config,
          std::move(diagnosticConfig),
          params.LeaderDiskId,
          params.LeaderCloudId,
          params.LeaderFolderId,
          params.LeaderBlockCount,
          params.LeaderBlockSize,
          std::move(profileLog),
          std::move(digestGenerator),
          params.FollowerDiskInfo.MigratedBytes.value_or(0) /
              params.LeaderBlockSize,
          params.ClientId,
          params.LeaderVolumeActorId,
          GetLinkedDiskFillBandwidth(
              *config,
              params.LeaderMediaKind,
              params.FollowerDiskInfo.MediaKind)
              .IoDepth,
          params.LeaderVolumeActorId,
          GetDirectCopyUsage(params))
    , LogTitle(parentLogTitle.GetChildWithTags(
          GetCycleCount(),
          {{"l", params.FollowerDiskInfo.Link.Describe()}}))
    , LeaderMediaKind(params.LeaderMediaKind)
    , LeaderBlockCount(params.LeaderBlockCount)
    , LeaderBlockSize(params.LeaderBlockSize)
    , LeaderVolumeActorId(params.LeaderVolumeActorId)
    , LeaderPartitionActorId(params.LeaderPartitionActorId)
    , ClientId(params.ClientId)
    , FollowerDiskInfo(params.FollowerDiskInfo)
{
    Y_DEBUG_ABORT_UNLESS(LeaderMediaKind != NProto::STORAGE_MEDIA_DEFAULT);
    Y_DEBUG_ABORT_UNLESS(
        FollowerDiskInfo.MediaKind != NProto::STORAGE_MEDIA_DEFAULT);
}

TFollowerDiskActor::~TFollowerDiskActor() = default;

void TFollowerDiskActor::OnBootstrap(const NActors::TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Follower actor created %s",
        LogTitle.GetWithTime().c_str(),
        ToString(FollowerDiskInfo.State).Quote().c_str());

    PoisonPillHelper.TakeOwnership(ctx, LeaderPartitionActorId);

    if (!ApplyLinkState(ctx)) {
        return;
    }

    FollowerPartitionActorId = NCloud::Register<TVolumeAsPartitionActor>(
        ctx,
        LogTitle,
        LeaderBlockSize,
        FollowerDiskInfo.Link.FollowerDiskId,
        GetConfig()->GetDestroyVolumeTimeout());

    InitWork(
        ctx,
        TInitParams{
            .MigrationSrcActorId = LeaderPartitionActorId,
            .SrcActorId = LeaderPartitionActorId,
            .DstActorId = FollowerPartitionActorId,
            .TakeOwnershipOverSrcActor = false, // already taken in the line 95
            .TakeOwnershipOverDstActor = true,
            .SendWritesToSrc = true,
            .TimeoutCalculator = std::make_unique<TMigrationTimeoutCalculator>(
                GetLinkedDiskFillBandwidth(
                    *GetConfig(),
                    LeaderMediaKind,
                    FollowerDiskInfo.MediaKind)
                    .Bandwidth,
                GetConfig()->GetExpectedDiskAgentSize(),
                nullptr)});

    StartWork(ctx);
}

bool TFollowerDiskActor::OnMessage(
    const TActorContext& ctx,
    TAutoPtr<NActors::IEventHandle>& ev)
{
    Y_UNUSED(ctx);
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvVolume::TEvRdmaUnavailable, HandleRdmaUnavailable);
        HFunc(
            TEvVolumePrivate::TEvUpdateFollowerStateResponse,
            HandleUpdateFollowerStateResponse);
        HFunc(
            TEvVolumePrivate::TEvLinkOnFollowerDataTransferred,
            HandlePropagateLeadershipToFollowerResponse);
        HFunc(
            TEvVolumePrivate::TEvRetryLeadershipTransfer,
            HandleRetryLeadershipTransfer);

        // Intercepting the message to block the sending of statistics by the
        // base class.
        IgnoreFunc(TEvNonreplPartitionPrivate::TEvUpdateCounters);

        HFunc(
            TEvPartitionCommonPrivate::TEvGetPartCountersRequest,
            ForwardGetPartCounters);
        HFunc(
            TEvNonreplPartitionPrivate::
                TEvGetDiskRegistryBasedPartCountersRequest,
            ForwardGetDiskRegistryBasedPartCounters);

        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(
            StatPartition,
            NPartition::TEvPartition);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(GetChangedBlocks, TEvService);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(DescribeBlocks, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(DescribeBlob, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(GetUsedBlocks, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(GetPartitionInfo, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(CompactRange, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(GetCompactionStatus, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(RebuildMetadata, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(
            GetRebuildMetadataStatus,
            TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(ScanDisk, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(GetScanDiskStatus, TEvVolume);
        BLOCKSTORE_FORWARD_TO_LEADER_PARTITION(CheckRange, TEvVolume);

        // ClientId changed event.
        case TEvVolume::TEvRWClientIdChanged::EventType: {
            return HandleRWClientIdChanged(
                *reinterpret_cast<TEvVolume::TEvRWClientIdChanged::TPtr*>(&ev),
                ctx);
        }

        default:
            // Message processing by the base class is required.
            return false;
    }

    // We get here if we have processed an incoming message. And its processing
    // by the base class is not required.
    return true;
}

void TFollowerDiskActor::OnMigrationProgress(
    const NActors::TActorContext& ctx,
    ui64 migrationIndex)
{
    auto newFollowerInfo = FollowerDiskInfo;
    newFollowerInfo.State = TFollowerDiskInfo::EState::Preparing;
    newFollowerInfo.MigratedBytes = migrationIndex * LeaderBlockSize;

    PersistFollowerState(ctx, newFollowerInfo);
}

void TFollowerDiskActor::OnMigrationFinished(const NActors::TActorContext& ctx)
{
    auto newFollowerInfo = FollowerDiskInfo;
    newFollowerInfo.State = TFollowerDiskInfo::EState::DataReady;
    newFollowerInfo.MigratedBytes = LeaderBlockCount * LeaderBlockSize;

    PersistFollowerState(ctx, newFollowerInfo);
}

void TFollowerDiskActor::OnMigrationError(const NActors::TActorContext& ctx)
{
    auto newFollowerInfo = FollowerDiskInfo;
    newFollowerInfo.State = TFollowerDiskInfo::EState::Error;
    newFollowerInfo.ErrorMessage = "Migration error";

    PersistFollowerState(ctx, newFollowerInfo);
}

void TFollowerDiskActor::StartRangeCopy(
    const TActorContext& ctx,
    TBlockRange64 range,
    const IBlockDigestGeneratorPtr& blockDigestGenerator)
{
    if (FollowerDiskInfo.CopyMode != TFollowerDiskInfo::ECopyMode::Overlay) {
        TNonreplicatedPartitionMigrationCommonActor::StartRangeCopy(
            ctx,
            range,
            blockDigestGenerator);
        return;
    }

    auto actor = CreateCopyOverlayRangeActor(
        CreateRequestInfo(SelfId(), 0, MakeIntrusive<TCallContext>()),
        TCopyOverlayRangeParams{
            .DiskId = FollowerDiskInfo.Link.LeaderDiskId,
            .BlockSize = LeaderBlockSize,
            .Range = range,
            .Source = LeaderPartitionActorId,
            .Target = FollowerPartitionActorId,
            .WriterClientId = ClientId,
            .BlockDigestGenerator = blockDigestGenerator,
            .VolumeActorId = LeaderVolumeActorId,
            .AssignVolumeRequestId =
                GetConfig()->GetAssignIdToWriteAndZeroRequestsEnabled(),
            .OverlaySourceVolumeActorId = LeaderVolumeActorId});
    NCloud::Register(ctx, std::move(actor));
}

void TFollowerDiskActor::PersistFollowerState(
    const NActors::TActorContext& ctx,
    const TFollowerDiskInfo& newDiskInfo)
{
    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Persist follower state %s",
        LogTitle.GetWithTime().c_str(),
        newDiskInfo.Describe().c_str());

    auto request =
        std::make_unique<TEvVolumePrivate::TEvUpdateFollowerStateRequest>(
            newDiskInfo);

    NCloud::Send(ctx, LeaderVolumeActorId, std::move(request));
}

bool TFollowerDiskActor::ApplyLinkState(const NActors::TActorContext& ctx)
{
    if (FollowerDiskInfo.State == TFollowerDiskInfo::EState::DataReady) {
        AdvanceState(ctx, EState::DataTransferred);
        return false;
    }

    if (FollowerDiskInfo.State ==
        TFollowerDiskInfo::EState::LeadershipTransferred)
    {
        AdvanceState(ctx, EState::LeadershipTransferredAndPersisted);
        return false;
    }

    if (FollowerDiskInfo.State == TFollowerDiskInfo::EState::Error) {
        AdvanceState(ctx, EState::Error);
        return false;
    }

    // Return true if need to start data transfer.
    return true;
}

void TFollowerDiskActor::AdvanceState(
    const NActors::TActorContext& ctx,
    EState newState)
{
    Y_DEBUG_ABORT_UNLESS(newState >= State);

    if (State == newState) {
        return;
    }

    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s State changed %s -> %s",
        LogTitle.GetWithTime().c_str(),
        ToString(State).c_str(),
        ToString(newState).c_str());

    State = newState;

    switch (State) {
        case EState::DataTransferring: {
            break;
        }
        case EState::DataTransferred: {
            PropagateLeadershipToFollower(ctx);
            break;
        }
        case EState::LeadershipTransferred: {
            PersistLeadershipTransferred(ctx);
            break;
        }
        case EState::LeadershipTransferredAndPersisted: {
            RebootLeaderVolume(ctx, RestartVolumeTabletDelay);
            break;
        }
        case EState::Error: {
            RebootLeaderVolume(ctx, TDuration{});
            break;
        }
    }
}

void TFollowerDiskActor::PropagateLeadershipToFollower(
    const NActors::TActorContext& ctx)
{
    NCloud::Register<TPropagateLinkToFollowerActor>(
        ctx,
        LogTitle.GetWithTime(),
        CreateRequestInfo(SelfId(), 0, MakeIntrusive<TCallContext>()),
        FollowerDiskInfo.Link,
        TPropagateLinkToFollowerActor::EReason::DataTransferred);
}

void TFollowerDiskActor::PersistLeadershipTransferred(
    const NActors::TActorContext& ctx)
{
    auto newFollowerInfo = FollowerDiskInfo;
    newFollowerInfo.State = TFollowerDiskInfo::EState::LeadershipTransferred;

    PersistFollowerState(ctx, newFollowerInfo);
}

void TFollowerDiskActor::RebootLeaderVolume(
    const NActors::TActorContext& ctx,
    TDuration delay)
{
    if (delay) {
        LOG_INFO(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Scheduling reboot for leader volume after %s",
            LogTitle.GetWithTime().c_str(),
            FormatDuration(delay).c_str());

        ctx.Schedule(
            delay,
            std::make_unique<IEventHandle>(
                LeaderVolumeActorId,
                ctx.SelfID,
                new TEvents::TEvPoisonPill()));
    } else {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Restart leader volume immediately",
            LogTitle.GetWithTime().c_str());
        NCloud::Send(
            ctx,
            LeaderVolumeActorId,
            std::make_unique<TEvents::TEvPoisonPill>());
    }
}

template <typename TMethod>
void TFollowerDiskActor::ForwardRequestToLeaderPartition(
    const typename TMethod::TRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    ForwardMessageToActor(ev, ctx, LeaderPartitionActorId);
}

template <typename TMethod>
void TFollowerDiskActor::ForwardRequestToFollowerPartition(
    const typename TMethod::TRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    ForwardMessageToActor(ev, ctx, FollowerPartitionActorId);
}

void TFollowerDiskActor::HandleRdmaUnavailable(
    const TEvVolume::TEvRdmaUnavailable::TPtr& ev,
    const TActorContext& ctx)
{
    ForwardMessageToActor(ev, ctx, LeaderVolumeActorId);
}

void TFollowerDiskActor::ForwardGetPartCounters(
    const TEvPartitionCommonPrivate::TEvGetPartCountersRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    ForwardMessageToActor(ev, ctx, LeaderPartitionActorId);
}

void TFollowerDiskActor::ForwardGetDiskRegistryBasedPartCounters(
    const TEvNonreplPartitionPrivate::
        TEvGetDiskRegistryBasedPartCountersRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    ForwardMessageToActor(ev, ctx, LeaderPartitionActorId);
}

bool TFollowerDiskActor::HandleRWClientIdChanged(
    const TEvVolume::TEvRWClientIdChanged::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Changed clientId %s -> %s ",
        LogTitle.GetWithTime().c_str(),
        ClientId.Quote().c_str(),
        ev->Get()->RWClientId.Quote().c_str());

    ClientId = ev->Get()->RWClientId;

    // Notify the source partition about the new clientId.
    NCloud::Send(
        ctx,
        LeaderPartitionActorId,
        std::make_unique<TEvVolume::TEvRWClientIdChanged>(ClientId));

    // It is necessary to handle the EvRWClientIdChanged message in the base
    // class TNonreplicatedPartitionMigrationCommonActor too.
    return false;
}

void TFollowerDiskActor::HandleUpdateFollowerStateResponse(
    const TEvVolumePrivate::TEvUpdateFollowerStateResponse::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (msg->GetError().GetCode() == E_CANCELLED) {
        return;
    }

    FollowerDiskInfo = msg->Follower;
    ApplyLinkState(ctx);
    if (State == EState::LeadershipTransferredAndPersisted) {
        RebootLeaderVolume(ctx, TDuration());
    }
}

void TFollowerDiskActor::HandlePropagateLeadershipToFollowerResponse(
    const TEvVolumePrivate::TEvLinkOnFollowerDataTransferred::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto* msg = ev->Get();

    const auto& error = msg->GetError();
    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Propagate ready state to follower error: %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(msg->GetError()).c_str());

        if (IsNotFoundSchemeShardError(error)) {
            // If it is not possible to transfer leadership because there is no
            // follower disk, then we should go into an error state.
            auto newFollowerInfo = FollowerDiskInfo;
            newFollowerInfo.State = TFollowerDiskInfo::EState::Error;
            newFollowerInfo.ErrorMessage = FormatError(msg->GetError());
            PersistFollowerState(ctx, newFollowerInfo);
        } else {
            // Retry even E_CANCELLED: a crash after the promotion commit but
            // before the removal commit restores the promoted follower.
            // Treating cancellation as final could return clients to an
            // outdated source.
            ctx.Schedule(
                LeadershipTransferRetryDelayProvider.GetDelayAndIncrease(),
                new TEvVolumePrivate::TEvRetryLeadershipTransfer());
        }
        return;
    }

    AdvanceState(ctx, EState::LeadershipTransferred);
}

void TFollowerDiskActor::HandleRetryLeadershipTransfer(
    const TEvVolumePrivate::TEvRetryLeadershipTransfer::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Y_UNUSED(ev);

    if (State == EState::DataTransferred) {
        PropagateLeadershipToFollower(ctx);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
