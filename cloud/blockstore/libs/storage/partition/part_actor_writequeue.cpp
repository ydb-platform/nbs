#include "part_actor.h"

#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/partition_common/model/fresh_blob.h>

#include <algorithm>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::EnqueueProcessWriteQueueIfNeeded(const TActorContext& ctx)
{
    if (State->GetWriteBuffer().GetWeight()) {
        return;
    }

    NCloud::Send<TEvPartitionPrivate::TEvProcessWriteQueue>(
        ctx,
        SelfId());
}

void TPartitionActor::HandleProcessWriteQueue(
    const TEvPartitionPrivate::TEvProcessWriteQueue::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    size_t totalWeight = State->AccessWriteBuffer().GetWeight();
    if (!totalWeight) {
        return;
    }

    auto guard = State->AccessWriteBuffer().Flush();
    auto& requests = guard.Get();

    const auto mediaKind = PartitionConfig.GetStorageMediaKind();
    const auto zeroBlobThreshold = GetWriteBlobThreshold(*Config, mediaKind);
    auto* zerosBegin = std::stable_partition(
        requests.begin(),
        requests.end(),
        [](const auto& request) { return bool(request.Data.Handler); });
    if (zerosBegin != requests.end()) {
        auto* zeroBatchStart = zerosBegin;
        TZeroFreshBlocksBlobSizeEstimator sizeEstimator;
        for (auto* it = zerosBegin; it != requests.end(); ++it) {
            totalWeight -= it->Weight;
            sizeEstimator.AddBlockRange(it->Data.Range);
            // Reserve the timestamp that ZeroFreshBlocks assigns later.
            if (it != zeroBatchStart &&
                sizeEstimator.GetSize(TInstant::Max()) >= zeroBlobThreshold)
            {
                ZeroFreshBlocks(ctx, MakeArrayRef(zeroBatchStart, it));
                zeroBatchStart = it;
                sizeEstimator = {};
                sizeEstimator.AddBlockRange(it->Data.Range);
            }
        }
        ZeroFreshBlocks(ctx, MakeArrayRef(zeroBatchStart, requests.end()));
        requests.erase(zerosBegin, requests.end());
    }
    if (requests.empty()) {
        return;
    }

    // building mixed blob requests
    const ui32 writeMixedBlobThreshold =
        GetWriteMixedBlobThreshold(*Config, mediaKind);
    ui32 writeBlobThreshold = GetWriteBlobThreshold(*Config, mediaKind);
    if (writeMixedBlobThreshold && writeMixedBlobThreshold < writeBlobThreshold)
    {
        writeBlobThreshold = writeMixedBlobThreshold;
    }

    auto g = GroupRequests(
        requests,
        totalWeight,
        writeBlobThreshold / State->GetBlockSize(),
        State->GetMaxBlocksInBlob(),
        Config->GetMaxBlobRangeSize() / State->GetBlockSize()
    );

    if (!WriteMixedBlocks(ctx, g.Groups)) {
        for (auto& request: requests) {
            request.Data.RequestInfo->CancelRequest(ctx);
        }
        RebootPartitionOnCommitIdOverflow(ctx, "Write queue");
        return;
    }

    WriteFreshBlocks(ctx, MakeArrayRef(g.FirstUngrouped, requests.end()));
}

void TPartitionActor::ClearWriteQueue(const TActorContext& ctx)
{
    if (State) {
        auto guard = State->AccessWriteBuffer().Flush();
        auto& requests = guard.Get();
        for (auto& request: requests) {
            request.Data.RequestInfo->CancelRequest(ctx);
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
