#include "part_mirror_resync_actor.h"

#include "part_mirror_resync_util.h"
#include "part_nonrepl_common.h"
#include "resync_range.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/storage/api/disk_registry.h>
#include <cloud/blockstore/libs/storage/api/disk_registry_proxy.h>
#include <cloud/blockstore/libs/storage/api/undelivered.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/core/probes.h>

#include <cloud/storage/core/libs/common/verify.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::ContinueResyncIfNeeded(
    const TActorContext& ctx)
{
    if (ResyncFinished) {
        return;
    }

    if (!State.SkipResyncedRanges()) {
        ResyncFinished = true;

        NCloud::Send(
            ctx,
            PartConfig->GetParentActorId(),
            std::make_unique<TEvVolume::TEvResyncFinished>()
        );

        return;
    }

    if (State.GetActiveResyncRangeSet().empty()) {
        const auto range = State.BuildResyncRange();
        const auto rangeId =
            BlockRange2RangeId(range, PartConfig->GetBlockSize());
        State.AddPendingResyncRange(rangeId.first);
    }

    ScheduleResyncNextRange(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::ScheduleResyncNextRange(
    const TActorContext& ctx)
{
    ctx.Schedule(
        Config->GetResyncNextRangeInterval(),
        new TEvNonreplPartitionPrivate::TEvResyncNextRange());
}

void TMirrorPartitionResyncActor::ScheduleRetryResyncNextRange(
    const TActorContext& ctx)
{
    ctx.Schedule(
        Config->GetResyncNextRangeInterval() +
            BackoffProvider.GetDelayAndIncrease(),
        new TEvNonreplPartitionPrivate::TEvResyncNextRange());
}

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::ResyncNextRange(const TActorContext& ctx)
{
    ui32 rangeId = 0;
    if (!State.StartNextResyncRange(&rangeId)) {
        return;
    }

    const auto resyncRange =
        RangeId2BlockRange(rangeId, PartConfig->GetBlockSize());

    if (WriteAndZeroRequestsInProgress.OverlapsWithWrites(resyncRange)) {
        LOG_DEBUG(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Resyncing range %s rejected due to inflight write",
            LogTitle.GetWithTime().c_str(),
            DescribeRange(resyncRange).c_str());

        // Reschedule range
        State.FinishResyncRange(rangeId);
        State.AddPendingResyncRange(rangeId);
        ScheduleResyncNextRange(ctx);
        return;
    }

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Resyncing range %s",
        LogTitle.GetWithTime().c_str(),
        DescribeRange(resyncRange).c_str());

    auto requestInfo = CreateRequestInfo(
        SelfId(),
        0,  // cookie
        MakeIntrusive<TCallContext>()
    );

    TVector<TReplicaDescriptor> replicas;
    // filtering out replicas with fresh devices
    for (ui32 i = 0; i < Replicas.size(); ++i) {
        if (State.DevicesReadyForReading(i, resyncRange))
        {
            replicas.push_back(Replicas[i]);
        }
    }

    auto resyncActor = MakeResyncRangeActor(
        std::move(requestInfo),
        LogTitle,
        PartConfig->GetBlockSize(),
        resyncRange,
        std::move(replicas),
        State.GetRWClientId(),
        BlockDigestGenerator,
        ResyncPolicy,
        EBlockRangeChecksumStatus::Unknown,
        State.GetReplicaInfos()[0].Config->GetParentActorId(),
        Config->GetAssignIdToWriteAndZeroRequestsEnabled());
    ctx.Register(resyncActor.release());
}

void TMirrorPartitionResyncActor::ResyncRangeAfterError(
    TBlockRange64 range,
    const TActorContext& ctx)
{
    const auto rangeId = BlockRange2RangeId(range, PartConfig->GetBlockSize());
    for (ui32 id = rangeId.first; id <= rangeId.second; ++id) {
        const auto blockRange =
            RangeId2BlockRange(id, PartConfig->GetBlockSize());
        if (!State.IsResynced(blockRange) && State.AddPendingResyncRange(id)) {
            ResyncNextRange(ctx);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::HandleResyncNextRange(
    const TEvNonreplPartitionPrivate::TEvResyncNextRange::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    ResyncNextRange(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::HandleRangeResynced(
    const TEvNonreplPartitionPrivate::TEvRangeResynced::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    const auto range = msg->Range;
    const auto rangeId = BlockRange2RangeId(range, PartConfig->GetBlockSize());

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Range %s resync finished: %s",
        LogTitle.GetWithTime().c_str(),
        DescribeRange(range).c_str(),
        FormatError(msg->GetError()).c_str());

    STORAGE_VERIFY(
        rangeId.first == rangeId.second,
        TWellKnownEntityTypes::DISK,
        PartConfig->GetName());

    State.FinishResyncRange(rangeId.first);

    if (msg->ChecksumStartTs) {
        ProfileLog->Write(
            {.DiskId = PartConfig->GetName(),
             .Ts = msg->ChecksumStartTs,
             .Request = IProfileLog::TSysReadWriteRequestWithChecksums{
                 .RequestType = ESysRequestType::ResyncChecksum,
                 .Duration = msg->ChecksumDuration,
                 .RangeInfo = std::move(msg->ChecksumRangeInfo)}});
    }

    if (msg->ReadStartTs) {
        ProfileLog->Write(
            {.DiskId = PartConfig->GetName(),
             .Ts = msg->ReadStartTs,
             .Request = IProfileLog::TSysReadWriteRequestWithChecksums{
                 .RequestType = ESysRequestType::ResyncRead,
                 .Duration = msg->ReadDuration,
                 .RangeInfo = std::move(msg->ReadRangeInfo)}});
    }

    if (msg->WriteStartTs) {
        ProfileLog->Write(
            {.DiskId = PartConfig->GetName(),
             .Ts = msg->WriteStartTs,
             .Request = IProfileLog::TSysReadWriteRequestWithChecksums{
                 .RequestType = ESysRequestType::ResyncWrite,
                 .Duration = msg->WriteDuration,
                 .RangeInfo = std::move(msg->WriteRangeInfo)}});
    }

    if (msg->AffectedBlockInfos) {
        Y_DEBUG_ABORT_UNLESS(msg->WriteStartTs);

        ProfileLog->Write({
            .DiskId = PartConfig->GetName(),
            .Ts = msg->WriteStartTs,
            .Request =
                IProfileLog::TSysReadWriteRequestBlockInfos{
                    .RequestType = ESysRequestType::ResyncWrite,
                    .BlockInfos = std::move(msg->AffectedBlockInfos),
                    .CommitId = 0},
        });
    }

    CpuUsage += CyclesToDurationSafe(msg->ExecCycles);

    if (HasError(msg->GetError())) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Range resync failed: %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(msg->GetError()).c_str());

        // A device failure is not a resync failure: Disk Registry replaces the
        // broken device and the partition is restarted with the new device
        // excluded from resync. There is nothing to report, so we simply keep
        // retrying the range until that happens.
        if (GetErrorKind(msg->GetError()) == EErrorKind::ErrorRetriable ||
            IsIOError(msg->GetError()))
        {
            // Reschedule range
            State.AddPendingResyncRange(rangeId.first);
            ScheduleRetryResyncNextRange(ctx);
        } else {
            ReportResyncFailed(
                PartConfig->GetName(),
                PartConfig->GetCloudId(),
                PartConfig->GetFolderId(),
                FormatError(msg->GetError()),
                {{"range", DescribeRange(range)}});
        }

        TDeque<TPostponedRead> postponedReads;
        for (auto& pr: PostponedReads) {
            const auto readRangeId = BlockRange2RangeId(
                pr.BlockRange,
                PartConfig->GetBlockSize());
            if (readRangeId == rangeId) {
                RejectPostponedRead(pr);
            } else {
                postponedReads.push_back(std::move(pr));
            }
        }
        PostponedReads.swap(postponedReads);

        return;
    }

    BackoffProvider.Reset();

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Range resynced",
        LogTitle.GetWithTime().c_str());

    if (CritOnChecksumMismatch && msg->WriteStartTs > TInstant()) {
        ReportMirroredDiskResyncChecksumMismatch(
            PartConfig->GetName(),
            PartConfig->GetCloudId(),
            PartConfig->GetFolderId(),
            {{"range", range}});
    }

    auto resyncRange = State.BuildResyncRange();
    const auto currentIndex = State.GetLastReportedResyncIndex();
    const auto step = Config->GetResyncIndexCachingInterval();

    if (currentIndex.value_or(0) + step < resyncRange.Start) {
        State.SetLastReportedResyncIndex(resyncRange.Start);

        NCloud::Send(
            ctx,
            PartConfig->GetParentActorId(),
            std::make_unique<TEvVolume::TEvUpdateResyncState>(
                resyncRange.Start));
    }

    State.MarkResynced(range);
    while (PostponedReads.size()) {
        auto& pr = PostponedReads.front();
        const auto readRangeId = BlockRange2RangeId(
            pr.BlockRange,
            PartConfig->GetBlockSize());

        bool resynced = true;
        for (ui32 id = readRangeId.first; id <= readRangeId.second; ++id) {
            const auto blockRange =
                RangeId2BlockRange(id, PartConfig->GetBlockSize());
            if (!State.IsResynced(blockRange)) {
                resynced = false;
                break;
            }
        }

        if (!resynced) {
            break;
        }

        TAutoPtr<IEventHandle> eh(pr.Ev.release());
        Receive(eh);

        PostponedReads.pop_front();
    }

    ContinueResyncIfNeeded(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::HandleResyncStateUpdated(
    const TEvVolume::TEvResyncStateUpdated::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Y_UNUSED(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TMirrorPartitionResyncActor::HandleRWClientIdChanged(
    const TEvVolume::TEvRWClientIdChanged::TPtr& ev,
    const TActorContext& ctx)
{
    auto rwClientId = ev->Get()->RWClientId;

    NCloud::Send(
        ctx,
        MirrorActorId,
        std::make_unique<TEvVolume::TEvRWClientIdChanged>(rwClientId));

    for (const auto& replica: Replicas) {
        NCloud::Send(
            ctx,
            replica.ActorId,
            std::make_unique<TEvVolume::TEvRWClientIdChanged>(rwClientId));
    }

    State.SetRWClientId(std::move(ev->Get()->RWClientId));
}

}   // namespace NCloud::NBlockStore::NStorage
