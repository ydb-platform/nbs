#include "copy_overlay_range.h"

#include "copy_range.h"
#include "part_nonrepl_events_private.h"

#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TEvRangeMigrated = TEvNonreplPartitionPrivate::TEvRangeMigrated;

class TCopyOverlayRangeActor final
    : public TActorBootstrapped<TCopyOverlayRangeActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TCopyOverlayRangeParams Params;

    TString BlockMask;
    ui64 NextOffset = 0;
    TActorId CopyActorId;
    TInstant ReadStartTs;
    TDuration ReadDuration;
    TInstant WriteStartTs;
    TDuration WriteDuration;
    TVector<IProfileLog::TBlockInfo> AffectedBlockInfos;

public:
    TCopyOverlayRangeActor(
            TRequestInfoPtr requestInfo,
            TCopyOverlayRangeParams params)
        : RequestInfo(std::move(requestInfo))
        , Params(std::move(params))
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        TRequestScope timer(*RequestInfo);
        Become(&TThis::StateWork);

        auto request = std::make_unique<TEvService::TEvGetChangedBlocksRequest>(
            RequestInfo->CallContext);
        request->Record.SetDiskId(Params.DiskId);
        request->Record.SetStartIndex(Params.Range.Start);
        request->Record.SetBlocksCount(Params.Range.Size());
        request->Record.SetIgnoreBaseDisk(true);
        auto* headers = request->Record.MutableHeaders();
        headers->SetIsBackgroundRequest(true);
        headers->SetExactDiskIdMatch(true);
        NCloud::SendWithUndeliveryTracking(
            ctx,
            Params.OverlaySourceVolumeActorId,
            std::move(request));
    }

private:
    void CopyNextOwnedRange(const TActorContext& ctx)
    {
        const auto rangeSize = Params.Range.Size();
        const auto isOwned = [this](ui64 offset)
        {
            return (static_cast<ui8>(BlockMask[offset / 8]) >> (offset % 8)) & 1;
        };
        while (NextOffset < rangeSize && !isOwned(NextOffset)) {
            ++NextOffset;
        }
        if (NextOffset == rangeSize) {
            Done(ctx, {});
            return;
        }

        const ui64 start = NextOffset;
        while (NextOffset < rangeSize && isOwned(NextOffset)) {
            ++NextOffset;
        }

        CopyActorId = NCloud::Register<TCopyRangeActor>(
            ctx,
            CreateRequestInfo(SelfId(), 0, RequestInfo->CallContext),
            Params.BlockSize,
            TBlockRange64::WithLength(
                Params.Range.Start + start,
                NextOffset - start),
            Params.Source,
            Params.Target,
            Params.WriterClientId,
            Params.BlockDigestGenerator,
            Params.VolumeActorId,
            Params.AssignVolumeRequestId,
            TActorId{});   // The caller protects the whole range.
    }

    void Done(const TActorContext& ctx, NProto::TError error)
    {
        auto response = std::make_unique<TEvRangeMigrated>(
            std::move(error),
            TEvRangeMigrated::EExecutionSide::Local,
            Params.Range,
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

    void HandleBlockMask(
        const TEvService::TEvGetChangedBlocksResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        auto& record = ev->Get()->Record;
        if (HasError(record)) {
            Done(ctx, record.GetError());
            return;
        }
        if (record.GetMask().size() != (Params.Range.Size() + 7) / 8) {
            Done(ctx, MakeError(E_IO, "Invalid overlay ownership mask size"));
            return;
        }
        BlockMask = std::move(*record.MutableMask());
        CopyNextOwnedRange(ctx);
    }

    void HandleBlockMaskUndelivery(
        const TEvService::TEvGetChangedBlocksRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        Y_UNUSED(ev);
        Done(
            ctx,
            MakeError(E_REJECTED, "GetChangedBlocks request undelivered"));
    }

    void HandleRangeMigrated(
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

    void HandlePoisonPill(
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

    STFUNC(StateWork)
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
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IActorPtr CreateCopyOverlayRangeActor(
    TRequestInfoPtr requestInfo,
    TCopyOverlayRangeParams params)
{
    return std::make_unique<TCopyOverlayRangeActor>(
        std::move(requestInfo),
        std::move(params));
}

}   // namespace NCloud::NBlockStore::NStorage
