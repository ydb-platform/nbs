#pragma once

#include <cloud/blockstore/libs/storage/core/public.h>

#include <cloud/storage/core/libs/actors/public.h>

#include <contrib/ydb/core/protos/flat_scheme_op.pb.h>
#include <contrib/ydb/library/actors/core/actorid.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Run normal volume destruction with a schema precondition for link cleanup.
NActors::IActorPtr CreateConditionalDestroyVolumeActor(
    const NActors::TActorId& sender,
    const TStorageConfig& config,
    const TString& diskId, NKikimrSchemeOp::TApplyIf applyIf);

}   // namespace NCloud::NBlockStore::NStorage
