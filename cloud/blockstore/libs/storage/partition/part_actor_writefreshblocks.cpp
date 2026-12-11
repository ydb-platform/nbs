#include "part_actor.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/storage/core/write_buffer_request.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_writefreshblocks.h>
#include <cloud/blockstore/libs/storage/partition_common/model/fresh_blob.h>

#include <cloud/storage/core/libs/common/helpers.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::WriteFreshBlocks(
    const TActorContext& ctx,
    TRequestInBuffer<TWriteBufferRequestData> requestInBuffer)
{
    WriteFreshBlocks(ctx, MakeArrayRef(&requestInBuffer, 1));
}

void TPartitionActor::WriteFreshBlocks(
    const TActorContext& ctx,
    TArrayRef<TRequestInBuffer<TWriteBufferRequestData>> requestsInBuffer)
{
    STORAGE_VERIFY_C(
        !IsFreshBlocksWriterEnabled(),
        TWellKnownEntityTypes::TABLET,
        TabletID(),
        "All small writes should be handled by TFreshBlockWriter");

    if (requestsInBuffer.empty()) {
        return;
    }

    if (auto error = CheckFreshHardLimits(
            State->GetUnflushedFreshBlobByteCount(),
            static_cast<ui64>(State->GetUnflushedFreshBlocksCount()) *
                State->GetBlockSize(),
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

    if (freshChannelWriteRequestsEnabled && State->GetFreshChannelCount() > 0) {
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

            State->IncrementFreshBlocksInFlight(r.Data.Range.Size());

            blockRanges.push_back(r.Data.Range);
            writeHandlers.push_back(r.Data.Handler);
        }

        const auto [commitId, timestamp] =
            SharedState->StartFreshWrite(ctx, blockCount);

        if (commitId == InvalidCommitId) {
            for (auto& r: requestsInBuffer) {
                r.Data.RequestInfo->CancelRequest(ctx);
            }
            RebootPartitionOnCommitIdOverflow(ctx, "WriteFreshBlocks");

            return;
        }

        const ui32 channel = State->PickNextChannel(
            EChannelDataKind::Fresh,
            EChannelPermission::UserWritesAllowed);

        auto actor = NCloud::Register<TWriteFreshBlocksActor>(
            ctx,
            SelfId(),   // owner
            SelfId(),   // actorToAddFreshBlocks
            commitId,
            timestamp,
            channel,
            blockCount,
            std::move(requests),
            std::move(blockRanges),
            std::move(writeHandlers),
            BlockDigestGenerator,
            true,   // waitForAddFreshBlocksResponseBeforeResponse
            TabletID(),
            VolumeLabels,
            nullptr);   // sharedState

        Actors.Insert(actor);
    } else {
        const ui64 commitId = State->GenerateCommitId();

        if (commitId == InvalidCommitId) {
            for (auto& r: requestsInBuffer) {
                r.Data.RequestInfo->CancelRequest(ctx);
            }
            RebootPartitionOnCommitIdOverflow(ctx, "WriteFreshBlocks");

            return;
        }

        State->AccessCommitQueue()->AcquireBarrier(commitId);

        // write fresh blocks to FreshBlocks table
        TVector<TTxPartition::TWriteBlocks::TSubRequestInfo> subRequests(
            Reserve(requestsInBuffer.size()));

        for (auto& r: requestsInBuffer) {
            LOG_TRACE(
                ctx,
                TBlockStoreComponents::PARTITION,
                "%s Writing fresh blocks @%lu (range: %s)",
                LogTitle.GetWithTime().c_str(),
                commitId,
                DescribeRange(r.Data.Range).c_str());

            AddTransaction(
                *r.Data.RequestInfo,
                r.Data.RequestInfo->CancelRoutine);

            subRequests.emplace_back(
                std::move(r.Data.RequestInfo),
                r.Data.Range,
                std::move(r.Data.Handler),
                !r.Weight,
                r.Data.ReplyLocal
            );

            if (r.Weight) {
                State->IncrementFreshBlocksInFlight(r.Data.Range.Size());
            }
        }

        ExecuteTx(
            ctx,
            CreateTx<TWriteBlocks>(commitId, std::move(subRequests)));
    }
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleAddFreshBlocks(
    const TEvPartitionCommonPrivate::TEvAddFreshBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    ui64 removedBlocksCount = 0;
    // Commit ids of fresh blobs whose last remaining block this write
    // overwrote.
    TVector<ui64> deadCommitIds;

    STORAGE_VERIFY(
        msg->WriteHandlers.size() == msg->BlockRanges.size() ||
            msg->WriteHandlers.empty(),
        TWellKnownEntityTypes::TABLET,
        TabletID());

    for (size_t i = 0; i < msg->BlockRanges.size(); ++i) {
        auto& blockRange = msg->BlockRanges[i];

        if (!msg->WriteHandlers) {
            State->ZeroFreshBlocks(
                blockRange,
                msg->CommitId,
                removedBlocksCount,
                deadCommitIds);
            State->DecrementFreshBlocksInFlight(blockRange.Size());

            continue;
        }

        auto& writeHandler = msg->WriteHandlers[i];
        auto guardedSgList =
            (*writeHandler).GetBlocks(ConvertRangeSafe(blockRange));

        if (auto guard = guardedSgList.Acquire()) {
            const auto& sgList = guard.Get();
            State->WriteFreshBlocks(
                blockRange,
                msg->CommitId,
                sgList,
                msg->BlobId,
                removedBlocksCount,
                deadCommitIds);
            State->DecrementFreshBlocksInFlight(blockRange.Size());
        } else {
            LOG_ERROR(
                ctx,
                TBlockStoreComponents::PARTITION,
                "%s Failed to lock a guardedSgList on AddFreshBlocks",
                LogTitle.GetWithTime().c_str());

            using TResponse =
                TEvPartitionCommonPrivate::TEvAddFreshBlocksResponse;
            auto response = std::make_unique<TResponse>(
                MakeError(E_CANCELLED, "Failed to lock a guardedSgList"));

            NCloud::Reply(ctx, *ev, std::move(response));
            Suicide(ctx);
            return;
        }
    }

    State->AddFreshBlob(
        msg->CommitId,
        msg->BlobId,
        msg->BlobSize,
        msg->Timestamp);
    for (ui64 commitId: deadCommitIds) {
        State->MarkFreshBlobDead(commitId);
    }

    if (FreshBlocksWriter) {
        SharedState->UnflushedFreshBlocksCount.fetch_sub(removedBlocksCount);
    }

    // TODO(NBS-1976): update used blocks map

    using TResponse = TEvPartitionCommonPrivate::TEvAddFreshBlocksResponse;
    auto response = std::make_unique<TResponse>();

    NCloud::Reply(ctx, *ev, std::move(response));

    if (FreshBlocksWriter) {
        // If we have only fresh requests, then the partition will receive only
        // AddFreshBlocks requests. So Flush will not be triggered (it is
        // usually triggered on Write Blocks Completed responses), we will soon
        // reach the hard limit on the unflushed blob byte count, and FBW will
        // start to reject all requests. Therefore, we should trigger Flush on
        // the AddFreshBlock request.
        EnqueueFlushIfNeeded(ctx);
    }

    // New dead blobs may have made a trim due.
    if (GetFreshDeadBlobByteCountTrimThreshold()) {
        EnqueueTrimFreshLogIfNeeded(ctx);
    }
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareWriteBlocks(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TWriteBlocks& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    // we really want to keep the writes blind
    return true;
}

void TPartitionActor::ExecuteWriteBlocks(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TWriteBlocks& args)
{
    Y_UNUSED(ctx);

    TDeque<TRequestScope> timers;

    for (const auto& sr: args.Requests) {
        timers.emplace_back(*sr.RequestInfo);
    }

    TVector<std::unique_ptr<TGuardHolder>> guardHolders(
        Reserve(args.Requests.size()));

    for (const auto& sr: args.Requests) {
        auto guardedSgList = sr.WriteHandler->GetBlocks(ConvertRangeSafe(sr.Range));
        auto holder = std::make_unique<TGuardHolder>(std::move(guardedSgList));
        if (holder->Acquired()) {
            guardHolders.push_back(std::move(holder));
        } else {
            args.Interrupted = true;
            return;
        }
    }

    TPartitionDatabase db(tx.DB);

    for (ui32 i = 0; i < args.Requests.size(); ++i) {
        const auto& sr = args.Requests[i];
        const auto& sgList = guardHolders[i]->GetSgList();

        if (sr.Empty) {
            continue;
        }

        ui64 commitId = args.CommitId;

        for (size_t index = 0; index < sgList.size(); ++index) {
            const auto& blockContent = sgList[index];
            Y_ABORT_UNLESS(blockContent.Size() == State->GetBlockSize());

            ui32 blockIndex = sr.Range.Start + index;

            const auto digest = BlockDigestGenerator->ComputeDigest(
                blockIndex,
                blockContent);

            if (digest.Defined()) {
                args.AffectedBlockInfos.push_back({blockIndex, *digest});
            }
        }

        State->WriteFreshBlocksToDb(db, sr.Range, commitId, sgList);

        // update counters
        State->DecrementFreshBlocksInFlight(sr.Range.Size());

        State->SetUsedBlocks(db, sr.Range, 0);
    }

    db.WriteMeta(State->GetMeta());
}

void TPartitionActor::CompleteWriteBlocks(
    const TActorContext& ctx,
    TTxPartition::TWriteBlocks& args)
{
    ui32 blockCount = 0;
    ui64 totalBytes = 0;
    ui64 execCycles = 0;
    ui64 waitCycles = 0;

    ui64 commitId = args.CommitId;
    LOG_TRACE(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Complete WriteBlocks transaction @%lu",
        LogTitle.GetWithTime().c_str(),
        commitId);

    if (args.Requests.size()) {
        ui64 startCycles = GetCycleCount();

        for (const auto& sr: args.Requests) {
            RemoveTransaction(*sr.RequestInfo);

            NProto::TError error;
            if (args.Interrupted) {
                error = MakeError(E_REJECTED, "WriteBlocks transaction was interrupted");
            }

            auto response = CreateWriteBlocksResponse(sr.ReplyLocal, error);

            LWTRACK(
                ResponseSent_Partition,
                sr.RequestInfo->CallContext->LWOrbit,
                "WriteBlocks",
                sr.RequestInfo->CallContext->RequestId);

            NCloud::Reply(ctx, *sr.RequestInfo, std::move(response));

            ui64 requestBytes = 0;
            if (!sr.Empty) {
                requestBytes = static_cast<ui64>(sr.Range.Size()) * State->GetBlockSize();
                totalBytes += requestBytes;
                blockCount += sr.Range.Size();
            }
        }

        // all subrequests have the same exec and wait time since we
        // handle them together. So we only need to report times
        // for first subrequest.
        ui64 cycles = GetCycleCount() - startCycles;
        ui64 time =
            CyclesToDurationSafe(args.Requests[0].RequestInfo->GetTotalCycles()).MicroSeconds();
        PartCounters->RequestCounters.WriteBlocks.AddRequest(time, totalBytes, args.Requests.size());

        execCycles += args.Requests[0].RequestInfo->GetExecCycles() + cycles;
        waitCycles += args.Requests[0].RequestInfo->GetWaitCycles();

        UpdateCPUUsageStat(ctx.Now(), execCycles);
        UpdateNetworkStat(ctx.Now(), totalBytes);
    }

    NProto::TPartitionStats stats;
    {
        auto execTime = CyclesToDurationSafe(execCycles);
        auto waitTime = CyclesToDurationSafe(waitCycles);

        auto& counters = *stats.MutableUserWriteCounters();
        counters.SetRequestsCount(args.Requests.size());
        counters.SetBatchCount(1);
        counters.SetBlocksCount(blockCount);
        counters.SetExecTime(execTime.MicroSeconds());
        counters.SetWaitTime(waitTime.MicroSeconds());
    }
    UpdateStats(stats);

    if (args.AffectedBlockInfos) {
        IProfileLog::TReadWriteRequestBlockInfos request;
        request.RequestType = EBlockStoreRequest::WriteBlocks;
        request.BlockInfos = std::move(args.AffectedBlockInfos);
        request.CommitId = commitId;

        IProfileLog::TRecord record;
        record.DiskId = State->GetConfig().GetDiskId();
        record.Ts = ctx.Now();
        record.Request = std::move(request);

        ProfileLog->Write(std::move(record));
    }

    State->AccessCommitQueue()->ReleaseBarrier(args.CommitId);
    Y_DEBUG_ABORT_UNLESS(
        SharedState->WriteAndZeroRequestsInProgress.load() >= args.Requests.size());
    SharedState->WriteAndZeroRequestsInProgress.fetch_sub(args.Requests.size());

    EnqueueFlushIfNeeded(ctx);
    SharedState->AccessDrainActorCompanion()->ProcessDrainRequests(ctx);
    ProcessCommitQueue(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::ZeroFreshBlocks(
    const NActors::TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    TBlockRange32 writeRange)
{
    TRequestInBuffer<TWriteBufferRequestData> request{
        writeRange.Size(),
        {std::move(requestInfo), writeRange, {}, false}};
    ZeroFreshBlocks(ctx, MakeArrayRef(&request, 1));
}

void TPartitionActor::ZeroFreshBlocks(
    const NActors::TActorContext& ctx,
    TArrayRef<TRequestInBuffer<TWriteBufferRequestData>> requestsInBuffer)
{
    STORAGE_VERIFY_C(
        !IsFreshBlocksWriterEnabled(),
        TWellKnownEntityTypes::TABLET,
        TabletID(),
        "All small writes should be handled by TFreshBlockWriter");

    if (requestsInBuffer.empty()) {
        return;
    }

    if (auto error = CheckFreshHardLimits(
            State->GetUnflushedFreshBlobByteCount(),
            static_cast<ui64>(State->GetUnflushedFreshBlocksCount()) *
                State->GetBlockSize(),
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

    const bool freshChannelZeroRequestsEnabled =
        Config->GetFreshChannelZeroRequestsEnabled();

    if (freshChannelZeroRequestsEnabled && State->GetFreshChannelCount() > 0) {
        DoZeroFreshBlocksInChannel(ctx, requestsInBuffer);
        return;
    }

    for (auto& req: requestsInBuffer) {
        DoZeroFreshBlocksInDb(ctx, req);
    }
}

void TPartitionActor::DoZeroFreshBlocksInChannel(
    const NActors::TActorContext& ctx,
    TArrayRef<TRequestInBuffer<TWriteBufferRequestData>> requestsInBuffer)
{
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
    State->IncrementFreshBlocksInFlight(blockCount);

    const auto [commitId, timestamp] =
        SharedState->StartFreshWrite(ctx, blockCount);
    if (commitId == InvalidCommitId) {
        for (const auto& r: requestsInBuffer) {
            r.Data.RequestInfo->CancelRequest(ctx);
        }
        RebootPartitionOnCommitIdOverflow(ctx, "ZeroFreshBlocks");
        return;
    }

    for (const auto& r: requestsInBuffer) {
        LOG_TRACE(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Start zero blocks @%lu (range: %s)",
            LogTitle.GetWithTime().c_str(),
            commitId,
            DescribeRange(r.Data.Range).c_str());
    }

    const ui32 channel = State->PickNextChannel(
        EChannelDataKind::Fresh,
        EChannelPermission::UserWritesAllowed);

    auto actor = NCloud::Register<TWriteFreshBlocksActor>(
        ctx,
        SelfId(),   // owner
        SelfId(),   // actorToAddFreshBlocks
        commitId,
        timestamp,
        channel,
        blockCount,
        std::move(requests),
        std::move(blockRanges),
        TVector<IWriteBlocksHandlerPtr>{},
        BlockDigestGenerator,
        true,   // waitForAddFreshBlocksResponseBeforeResponse
        TabletID(),
        VolumeLabels,
        nullptr);   // sharedState

    Actors.Insert(actor);
}

void TPartitionActor::DoZeroFreshBlocksInDb(
    const NActors::TActorContext& ctx,
    TRequestInBuffer<TWriteBufferRequestData>& requestsInBuffer)
{
    auto requestInfo = requestsInBuffer.Data.RequestInfo;
    auto writeRange = requestsInBuffer.Data.Range;
    const ui64 commitId = State->GenerateCommitId();
    if (commitId == InvalidCommitId) {
        requestInfo->CancelRequest(ctx);
        RebootPartitionOnCommitIdOverflow(ctx, "ZeroFreshBlocks");
        return;
    }

    State->IncrementFreshBlocksInFlight(writeRange.Size());

    LOG_TRACE(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Start zero blocks @%lu (range: %s)",
        LogTitle.GetWithTime().c_str(),
        commitId,
        DescribeRange(writeRange).c_str());

    State->AccessCommitQueue()->AcquireBarrier(commitId);

    AddTransaction<TEvService::TZeroBlocksMethod>(*requestInfo);

    auto tx = CreateTx<TZeroBlocks>(requestInfo, commitId, writeRange);

    ExecuteTx(ctx, std::move(tx));
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
