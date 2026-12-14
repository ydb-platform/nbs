#include "fresh_blocks_writer_actor.h"

#include <cloud/blockstore/libs/storage/core/write_buffer_request.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_writefreshblocks.h>

#include <cloud/storage/core/libs/common/helpers.h>

namespace NCloud::NBlockStore::NStorage::NFreshBlocksWriter {

using namespace NActors;

using namespace NKikimr;

using namespace NPartition;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IsZeroRequest(const TRequestInBuffer<TWriteBufferRequestData>& r)
{
    return !r.Data.Handler;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TFreshBlocksWriterActor::WriteFreshBlocks(
    const TActorContext& ctx,
    TRequestInBuffer<TWriteBufferRequestData> requestInBuffer)
{
    WriteFreshBlocks(ctx, MakeArrayRef(&requestInBuffer, 1));
}

void TFreshBlocksWriterActor::WriteFreshBlocks(
    const TActorContext& ctx,
    TArrayRef<TRequestInBuffer<TWriteBufferRequestData>> requestsInBuffer)
{
    if (requestsInBuffer.empty()) {
        return;
    }

    const bool hasZeroRequests = AnyOf(requestsInBuffer, IsZeroRequest);
    STORAGE_VERIFY(
        !hasZeroRequests,
        TWellKnownEntityTypes::TABLET,
        PartitionTabletID);

    if (auto error = CheckFreshHardLimits(
            SharedState->UnflushedFreshBlobByteCount.load(),
            SharedState->UnflushedFreshBlocksCount.load() *
                PartitionConfig.GetBlockSize(),
            PartitionConfig.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
                ? Config->GetFreshByteCountHardLimitSSD()
                : Config->GetFreshByteCountHardLimitHDD(),
            Config->GetFreshLogicalBlocksByteCountHardLimit());
        HasError(error))
    {
        for (auto& r: requestsInBuffer) {
            auto response = CreateWriteBlocksResponse(r.Data.ReplyLocal, error);

            LWTRACK(
                ResponseSent_Partition,
                r.Data.RequestInfo->CallContext->LWOrbit,
                "WriteBlocks",
                r.Data.RequestInfo->CallContext->RequestId);

            NCloud::Reply(ctx, *r.Data.RequestInfo, std::move(response));

            SharedState->WriteAndZeroRequestsInProgress.fetch_sub(1);
        }

        SharedState->AccessDrainActorCompanion()->ProcessDrainRequests(ctx);

        return;
    }

    const bool freshChannelWriteRequestsEnabled =
        Config->GetFreshChannelWriteRequestsEnabled() ||
        Config->IsFreshChannelWriteRequestsFeatureEnabled(
            PartitionConfig.GetCloudId(),
            PartitionConfig.GetFolderId(),
            PartitionConfig.GetDiskId());

    STORAGE_VERIFY_C(
        freshChannelWriteRequestsEnabled &&
            ChannelsState->GetFreshChannelCount() > 0,
        TWellKnownEntityTypes::TABLET,
        PartitionTabletID,
        "Fresh channels write requests are not enabled");

    TVector<TWriteFreshBlocksActor::TRequest> requests;
    requests.reserve(requestsInBuffer.size());

    TVector<TBlockRange32> blockRanges;
    blockRanges.reserve(requestsInBuffer.size());

    TVector<IWriteBlocksHandlerPtr> writeHandlers;
    writeHandlers.reserve(requestsInBuffer.size());

    ui32 blockCount = 0;

    for (const auto& r: requestsInBuffer) {
        requests.emplace_back(
            r.Data.RequestInfo,
            r.Data.ReplyLocal ? EFreshRequestType::WriteBlocksLocal
                              : EFreshRequestType::WriteBlocks);

        if (!r.Weight) {
            continue;
        }

        blockCount += r.Weight;

        SharedState->IncrementFreshBlocksInFlight(r.Data.Range.Size());

        blockRanges.push_back(r.Data.Range);
        writeHandlers.push_back(r.Data.Handler);
    }

    const auto [commitId, timestamp] =
        SharedState->StartFreshWrite(ctx, blockCount);

    if (commitId == InvalidCommitId) {
        for (auto& r: requestsInBuffer) {
            r.Data.RequestInfo->CancelRequest(ctx);
        }
        RebootOnCommitIdOverflow(ctx, "WriteFreshBlocks");

        return;
    }

    const ui32 channel = ChannelsState->PickNextChannel(
        EChannelDataKind::Fresh,
        EChannelPermission::UserWritesAllowed);

    auto actor = NCloud::Register<TWriteFreshBlocksActor>(
        ctx,
        SelfId(),
        PartitionActorId,
        commitId,
        timestamp,
        channel,
        blockCount,
        std::move(requests),
        std::move(blockRanges),
        std::move(writeHandlers),
        BlockDigestGenerator,
        false,   // waitForAddFreshBlocksResponseBeforeResponse
        PartitionTabletID,
        VolumeLabels,
        SharedState);

    Actors.Insert(actor);
}

void TFreshBlocksWriterActor::ZeroFreshBlocks(
    const NActors::TActorContext& ctx,
    TRequestInBuffer<TWriteBufferRequestData> requestInBuffer)
{
    ZeroFreshBlocks(ctx, MakeArrayRef(&requestInBuffer, 1));
}

void TFreshBlocksWriterActor::ZeroFreshBlocks(
    const NActors::TActorContext& ctx,
    TArrayRef<TRequestInBuffer<TWriteBufferRequestData>> requestsInBuffer)
{
    if (requestsInBuffer.empty()) {
        return;
    }

    const bool allRequestsAreZero = AllOf(requestsInBuffer, IsZeroRequest);
    STORAGE_VERIFY(
        allRequestsAreZero,
        TWellKnownEntityTypes::TABLET,
        PartitionTabletID);

    if (auto error = CheckFreshHardLimits(
            SharedState->UnflushedFreshBlobByteCount.load(),
            SharedState->UnflushedFreshBlocksCount.load() *
                PartitionConfig.GetBlockSize(),
            PartitionConfig.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
                ? Config->GetFreshByteCountHardLimitSSD()
                : Config->GetFreshByteCountHardLimitHDD(),
            Config->GetFreshLogicalBlocksByteCountHardLimit());
        HasError(error))
    {
        for (const auto& r: requestsInBuffer) {
            auto response =
                std::make_unique<TEvService::TEvZeroBlocksResponse>(error);

            LWTRACK(
                ResponseSent_Partition,
                r.Data.RequestInfo->CallContext->LWOrbit,
                "ZeroBlocks",
                r.Data.RequestInfo->CallContext->RequestId);
            NCloud::Reply(ctx, *r.Data.RequestInfo, std::move(response));
        }

        SharedState->WriteAndZeroRequestsInProgress.fetch_sub(
            requestsInBuffer.size());
        SharedState->AccessDrainActorCompanion()->ProcessDrainRequests(ctx);
        return;
    }

    TVector<TWriteFreshBlocksActor::TRequest> requests;
    auto blockRanges = GetZeroBlockRanges(requestsInBuffer);
    requests.reserve(requestsInBuffer.size());

    for (const auto& r: requestsInBuffer) {
        requests.emplace_back(
            r.Data.RequestInfo,
            EFreshRequestType::ZeroBlocks);
    }

    ui32 blockCount = 0;
    for (const auto& range: blockRanges) {
        blockCount += range.Size();
    }
    SharedState->IncrementFreshBlocksInFlight(blockCount);

    const auto [commitId, timestamp] =
        SharedState->StartFreshWrite(ctx, blockCount);

    if (commitId == InvalidCommitId) {
        for (const auto& r: requestsInBuffer) {
            r.Data.RequestInfo->CancelRequest(ctx);
        }

        RebootOnCommitIdOverflow(ctx, "ZeroFreshBlocks");
        return;
    }

    const bool freshChannelZeroRequestsEnabled =
        Config->GetFreshChannelZeroRequestsEnabled();

    STORAGE_VERIFY_C(
        freshChannelZeroRequestsEnabled &&
            ChannelsState->GetFreshChannelCount() > 0,
        TWellKnownEntityTypes::TABLET,
        PartitionTabletID,
        "Fresh channels write requests are not enabled");

    for (const auto& r: requestsInBuffer) {
        LOG_TRACE(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Start zero blocks @%lu (range: %s)",
            LogTitle.GetWithTime().c_str(),
            commitId,
            DescribeRange(r.Data.Range).c_str());
    }

    const ui32 channel = ChannelsState->PickNextChannel(
        EChannelDataKind::Fresh,
        EChannelPermission::UserWritesAllowed);

    auto actor = NCloud::Register<TWriteFreshBlocksActor>(
        ctx,
        SelfId(),
        PartitionActorId,
        commitId,
        timestamp,
        channel,
        blockCount,
        std::move(requests),
        std::move(blockRanges),
        TVector<IWriteBlocksHandlerPtr>{},
        BlockDigestGenerator,
        false,   // waitForAddFreshBlocksResponseBeforeResponse
        PartitionTabletID,
        VolumeLabels,
        SharedState);

    Actors.Insert(actor);
}

}   // namespace NCloud::NBlockStore::NStorage::NFreshBlocksWriter
