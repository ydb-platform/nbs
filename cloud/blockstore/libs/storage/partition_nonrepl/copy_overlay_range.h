#pragma once

#include "part_nonrepl_events_private.h"

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/diagnostics/public.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/core/request_info.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/actorid.h>
#include <contrib/ydb/library/actors/core/events.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Copies only the blocks owned by the source overlay disk, including explicit
// zeros, and skips the blocks it inherits from its base disk. Each contiguous
// owned run is copied with TCopyRangeActor. Sends TEvRangeMigrated for the
// whole range to the caller. The caller keeps the entire range protected
// against overlapping writes until then.
class TCopyOverlayRangeActor final
    : public NActors::TActorBootstrapped<TCopyOverlayRangeActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const ui32 BlockSize;
    const TBlockRange64 Range;
    const NActors::TActorId Source;
    const NActors::TActorId Target;
    const TString WriterClientId;
    const IBlockDigestGeneratorPtr BlockDigestGenerator;
    const NActors::TActorId VolumeActorId;
    const bool AssignVolumeRequestId;
    const NActors::TActorId ActorToLockAndDrainRange;

    TString BlockMask;
    ui64 NextOffset = 0;
    NActors::TActorId CopyActorId;
    TInstant ReadStartTs;
    TDuration ReadDuration;
    TInstant WriteStartTs;
    TDuration WriteDuration;
    TVector<IProfileLog::TBlockInfo> AffectedBlockInfos;

public:
    TCopyOverlayRangeActor(
        TRequestInfoPtr requestInfo,
        ui32 blockSize,
        TBlockRange64 range,
        NActors::TActorId source,
        NActors::TActorId target,
        TString writerClientId,
        IBlockDigestGeneratorPtr blockDigestGenerator,
        NActors::TActorId volumeActorId,
        bool assignVolumeRequestId,
        NActors::TActorId actorToLockAndDrainRange);

    void Bootstrap(const NActors::TActorContext& ctx);

private:
    bool IsOwned(ui64 offset) const;
    void CopyNextOwnedRange(const NActors::TActorContext& ctx);
    void Done(const NActors::TActorContext& ctx, NProto::TError error);

private:
    STFUNC(StateWork);

    void HandleBlockMask(
        const TEvService::TEvGetChangedBlocksResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleBlockMaskUndelivery(
        const TEvService::TEvGetChangedBlocksRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleRangeMigrated(
        const TEvNonreplPartitionPrivate::TEvRangeMigrated::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePoisonPill(
        const NActors::TEvents::TEvPoisonPill::TPtr& ev,
        const NActors::TActorContext& ctx);
};

}   // namespace NCloud::NBlockStore::NStorage
