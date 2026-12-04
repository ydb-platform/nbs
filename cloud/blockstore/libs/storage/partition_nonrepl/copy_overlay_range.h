#pragma once

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/diagnostics/public.h>
#include <cloud/blockstore/libs/kikimr/public.h>
#include <cloud/blockstore/libs/storage/core/request_info.h>

#include <contrib/ydb/library/actors/core/actorid.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TCopyOverlayRangeParams
{
    TString DiskId;
    ui32 BlockSize;
    TBlockRange64 Range;
    NActors::TActorId Source;
    NActors::TActorId Target;
    TString WriterClientId;
    IBlockDigestGeneratorPtr BlockDigestGenerator;
    NActors::TActorId VolumeActorId;
    bool AssignVolumeRequestId;
    NActors::TActorId OverlaySourceVolumeActorId;
};

// Copies the owned blocks in a linked overlay range. The caller keeps the
// entire range protected against overlapping writes until TEvRangeMigrated.
NActors::IActorPtr CreateCopyOverlayRangeActor(
    TRequestInfoPtr requestInfo,
    TCopyOverlayRangeParams params);

}   // namespace NCloud::NBlockStore::NStorage
