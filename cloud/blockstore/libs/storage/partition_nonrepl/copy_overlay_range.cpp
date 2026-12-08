#include "copy_overlay_range.h"

#include "copy_range.h"

#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TEvRangeMigrated = TEvNonreplPartitionPrivate::TEvRangeMigrated;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TCopyOverlayRangeActor::TCopyOverlayRangeActor(
    TRequestInfoPtr requestInfo,
    ui32 blockSize,
    TBlockRange64 range,
    TActorId source,
    TActorId target,
    TString writerClientId,
    IBlockDigestGeneratorPtr blockDigestGenerator,
    TActorId volumeActorId,
    bool assignVolumeRequestId,
    TActorId actorToLockAndDrainRange)
    : RequestInfo(std::move(requestInfo))
    , BlockSize(blockSize)
    , Range(range)
    , Source(source)
    , Target(target)
    , WriterClientId(std::move(writerClientId))
    , BlockDigestGenerator(std::move(blockDigestGenerator))
    , VolumeActorId(volumeActorId)
    , AssignVolumeRequestId(assignVolumeRequestId)
    , ActorToLockAndDrainRange(actorToLockAndDrainRange)
{}

void TCopyOverlayRangeActor::Bootstrap(const TActorContext& ctx)
{
    TRequestScope timer(*RequestInfo);
    Become(&TThis::StateWork);

    // Ask the source for the blocks its overlay owns, ignoring the base disk.
    auto request = std::make_unique<TEvService::TEvGetChangedBlocksRequest>(
        RequestInfo->CallContext);
    request->Record.SetStartIndex(Range.Start);
    request->Record.SetBlocksCount(Range.Size());
    request->Record.SetIgnoreBaseDisk(true);
    request->Record.MutableHeaders()->SetIsBackgroundRequest(true);
    NCloud::SendWithUndeliveryTracking(ctx, Source, std::move(request));
}

bool TCopyOverlayRangeActor::IsOwned(ui64 offset) const
{
    return (static_cast<ui8>(BlockMask[offset / 8]) >> (offset % 8)) & 1;
}

void TCopyOverlayRangeActor::CopyNextOwnedRange(const TActorContext& ctx)
{
    const ui64 rangeSize = Range.Size();
    while (NextOffset < rangeSize && !IsOwned(NextOffset)) {
        ++NextOffset;
    }
    if (NextOffset == rangeSize) {
        Done(ctx, {});
        return;
    }

    const ui64 start = NextOffset;
    while (NextOffset < rangeSize && IsOwned(NextOffset)) {
        ++NextOffset;
    }

    CopyActorId = NCloud::Register<TCopyRangeActor>(
        ctx,
        CreateRequestInfo(SelfId(), 0, RequestInfo->CallContext),
        BlockSize,
        TBlockRange64::WithLength(Range.Start + start, NextOffset - start),
        Source,
        Target,
        WriterClientId,
        BlockDigestGenerator,
        VolumeActorId,
        AssignVolumeRequestId,
        ActorToLockAndDrainRange);
}

void TCopyOverlayRangeActor::Done(
    const TActorContext& ctx,
    NProto::TError error)
{
    auto response = std::make_unique<TEvRangeMigrated>(
        std::move(error),
        TEvRangeMigrated::EExecutionSide::Local,
        Range,
        ReadStartTs,
        ReadDuration,
        WriteStartTs,
        WriteDuration,
        std::move(AffectedBlockInfos),
        0,       // RecommendedBandwidth
        false,   // Skipped base blocks may contain nonzero data.
        RequestInfo->GetExecCycles());
    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TCopyOverlayRangeActor::HandleBlockMask(
    const TEvService::TEvGetChangedBlocksResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto& record = ev->Get()->Record;
    if (HasError(record)) {
        Done(ctx, record.GetError());
        return;
    }
    // IsOwned() indexes the mask, so its size must cover the whole range.
    if (record.GetMask().size() != (Range.Size() + 7) / 8) {
        Done(ctx, MakeError(E_IO, "Invalid overlay ownership mask size"));
        return;
    }
    BlockMask = std::move(*record.MutableMask());
    CopyNextOwnedRange(ctx);
}

void TCopyOverlayRangeActor::HandleBlockMaskUndelivery(
    const TEvService::TEvGetChangedBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Done(ctx, MakeError(E_REJECTED, "GetChangedBlocks request undelivered"));
}

void TCopyOverlayRangeActor::HandleRangeMigrated(
    const TEvRangeMigrated::TPtr& ev,
    const TActorContext& ctx)
{
    CopyActorId = {};
    const auto* msg = ev->Get();
    if (!ReadStartTs) {
        ReadStartTs = msg->ReadStartTs;
    }
    if (!WriteStartTs) {
        WriteStartTs = msg->WriteStartTs;
    }
    ReadDuration += msg->ReadDuration;
    WriteDuration += msg->WriteDuration;
    AffectedBlockInfos.insert(
        AffectedBlockInfos.end(),
        msg->AffectedBlockInfos.begin(),
        msg->AffectedBlockInfos.end());
    RequestInfo->AddExecCycles(msg->ExecCycles);

    if (HasError(msg->GetError())) {
        Done(ctx, msg->GetError());
        return;
    }
    CopyNextOwnedRange(ctx);
}

void TCopyOverlayRangeActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    if (CopyActorId) {
        NCloud::Send(
            ctx,
            CopyActorId,
            std::make_unique<TEvents::TEvPoisonPill>());
    }
    Done(ctx, MakeError(E_REJECTED, "Dead"));
}

STFUNC(TCopyOverlayRangeActor::StateWork)
{
    TRequestScope timer(*RequestInfo);
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvService::TEvGetChangedBlocksResponse, HandleBlockMask);
        HFunc(
            TEvService::TEvGetChangedBlocksRequest,
            HandleBlockMaskUndelivery);
        HFunc(TEvRangeMigrated, HandleRangeMigrated);
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::PARTITION_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace NCloud::NBlockStore::NStorage
