#include "part_actor.h"

#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/probes.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;

using namespace NMonitoringUtils;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleHttpInfo_ForceCompaction(
    const TActorContext& ctx,
    const TCgiParameters& params,
    TRequestInfoPtr requestInfo)
{
    using namespace NMonitoringUtils;

    if (State->IsForcedCompactionRunning()) {
        SendHttpResponse(
            ctx,
            *requestInfo,
            "Compaction is already running",
            EAlertLevel::SUCCESS);
        return;
    }

    ui64 blockIndex = 0;
    if (const auto& param = params.Get("BlockIndex");
        param && !TryFromString(param, blockIndex))
    {
        blockIndex = 0;
    }

    ui32 blocksCount = 0;
    if (const auto& param = params.Get("BlocksCount");
        param && !TryFromString(param, blocksCount))
    {
        blocksCount = 0;
    }

    auto rangesToCompact = GetRangesToCompact(blockIndex, blocksCount);
    if (!rangesToCompact) {
        SendHttpResponse(
            ctx,
            *requestInfo,
            "Nothing to compact",
            EAlertLevel::SUCCESS);
        return;
    }

    AddForcedCompaction(ctx, std::move(rangesToCompact), "partition-monitoring-compaction");
    EnqueueForcedCompaction(ctx);

    SendHttpResponse(
        ctx,
        *requestInfo,
        "Compaction has been started",
        EAlertLevel::SUCCESS);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
