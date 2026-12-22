#include "actor_read_blob.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/storage/api/public.h>

#include <cloud/storage/core/libs/common/verify.h>
#include <cloud/storage/core/libs/diagnostics/wilson_trace_compatibility.h>

#include <util/datetime/cputimer.h>
#include <util/generic/ptr.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/system/datetime.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NKikimr;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

////////////////////////////////////////////////////////////////////////////////

TString GetBrokenDataMarkerBlock(ui32 blockSize)
{
    return TString(GetBrokenDataMarker()).resize(blockSize, '\0');
}

std::optional<ui32> GetRepairBlockChecksum(
    EStorageAccessMode storageAccessMode,
    ui32 blockSize)
{
    if (storageAccessMode != EStorageAccessMode::Repair) {
        return std::nullopt;
    }

    const auto marker = GetBrokenDataMarkerBlock(blockSize);
    return ComputeDefaultDigest({marker.data(), marker.size()});
}

////////////////////////////////////////////////////////////////////////////////

TReadBlobActor::TReadBlobActor(
    TRequestInfoPtr requestInfo,
    const TActorId& partitionActorId,
    const TActorId& volumeActorId,
    ui64 partitionTabletId,
    ui32 blockSize,
    bool shouldCalculateChecksums,
    const EStorageAccessMode storageAccessMode,
    std::unique_ptr<TRequest> request,
    TDuration longRunningThreshold,
    ui64 bsGroupOperationId,
    bool passTraceIdToBlobstorage)
    : TLongRunningOperationCompanion(
          partitionActorId,
          volumeActorId,
          longRunningThreshold,
          TLongRunningOperationCompanion::EOperation::ReadBlob,
          request->GroupId)
    , RequestInfo(std::move(requestInfo))
    , PartitionActorId(partitionActorId)
    , PartitionTabletId(partitionTabletId)
    , BlockSize(blockSize)
    , ShouldCalculateChecksums(shouldCalculateChecksums)
    , StorageAccessMode(storageAccessMode)
    , Request(std::move(request))
    , BSGroupOperationId(bsGroupOperationId)
    , PassTraceIdToBlobstorage(passTraceIdToBlobstorage)
{}

void TReadBlobActor::Bootstrap(const TActorContext& ctx)
{
    TRequestScope timer(*RequestInfo);

    Become(&TThis::StateWork);

    LWTRACK(
        RequestReceived_PartitionWorker_DSProxy,
        RequestInfo->CallContext->LWOrbit,
        "ReadBlob",
        RequestInfo->CallContext->RequestId,
        Request->GroupId);

    TLongRunningOperationCompanion::RequestStarted(ctx);

    std::optional<ui16> lastOffset;
    for (const auto offset: Request->BlobOffsets) {
        if (lastOffset && *lastOffset >= offset) {
            const TString errorMessage =
                TStringBuilder() << "Offsets should be sorted in strict "
                                    "ascending order: "
                                 << JoinSeq(", ", Request->BlobOffsets)
                                 << " for blob " << Request->BlobId;
            ReportInvalidReadBlobOffsets(
                errorMessage,
                {{"tabletId", PartitionTabletId}});
            ReplyAndDie(
                ctx,
                std::make_unique<TResponse>(
                    MakeError(E_ARGUMENT, errorMessage)));
            return;
        }
        lastOffset = offset;
    }

    if (const auto* compression = std::get_if<NProto::TBlobCompressionInfo>(
            &Request->CompressionMetadata))
    {
        auto read = ValidateAndPlanBlobRead(
            BlockSize,
            *compression,
            Request->BlobId.BlobSize(),
            Request->BlobOffsets,
            0 /* maxGapBlocks */);
        if (HasError(read.GetError())) {
            ReplyError(
                ctx,
                read.GetError().GetMessage(),
                EErrorSource::ContractViolation,
                nullptr);
            return;
        }
        ValidatedCompressedRead = read.ExtractResult();
    }

    SendGetRequest(ctx);
}

TReadPlan TReadBlobActor::GetQueries() const
{
    using TEvGetQuery = TEvBlobStorage::TEvGet::TQuery;

    if (ValidatedCompressedRead) {
        return MakeReadBlobQueries(*ValidatedCompressedRead, Request->BlobId);
    }

    size_t blocksCount = Request->BlobOffsets.size();

    TVector<TEvGetQuery> queries;
    queries.reserve(blocksCount);

    TVector<TBlockRange32> queryBlockRanges;

    for (size_t i = 0; i < blocksCount; ++i) {
        if (i && Request->BlobOffsets[i] == Request->BlobOffsets[i - 1] + 1) {
            // extend range
            queries.back().Size += BlockSize;
            queryBlockRanges.back().End = Request->BlobOffsets[i];
        } else {
            queries.emplace_back().Set(
                Request->BlobId,
                Request->BlobOffsets[i] * BlockSize,
                BlockSize);
            queryBlockRanges.push_back(
                TBlockRange32::MakeOneBlock(Request->BlobOffsets[i]));
        }
    }

    return TReadPlan{
        .Queries = std::move(queries),
        .QueryBlockRanges = std::move(queryBlockRanges)};
}

void TReadBlobActor::SendGetRequest(const TActorContext& ctx)
{
    auto plan = GetQueries();
    Queries = std::move(plan.Queries);
    QueryBlockRanges = std::move(plan.QueryBlockRanges);
    using TQuery = TEvBlobStorage::TEvGet::TQuery;
    TArrayHolder<TQuery> requestQueries(new TQuery[Queries.size()]);
    for (size_t i = 0; i < Queries.size(); ++i) {
        const auto& query = Queries[i];
        requestQueries[i] = query;
        BytesCount += query.Size;
    }
    ReadStats = {
        .RequestedBytes = Request->BlobOffsets.size() * BlockSize,
        .DecompressionCpuTimeUs = 0};

    auto request = std::make_unique<TEvBlobStorage::TEvGet>(
        requestQueries,
        Queries.size(),
        Request->Deadline,
        Request->HandleClass);

    NWilson::TTraceId traceId;
    if (PassTraceIdToBlobstorage) {
        traceId = GetTraceIdForRequestId(
            RequestInfo->CallContext->LWOrbit,
            RequestInfo->CallContext->RequestId);
    }
    request->Orbit = std::move(RequestInfo->CallContext->LWOrbit);

    RequestSent = ctx.Now();

    SendToBSProxy(
        ctx,
        Request->Proxy,
        request.release(),
        RequestInfo->Cookie,
        std::move(traceId));
}

void TReadBlobActor::NotifyCompleted(
    const NActors::TActorContext& ctx,
    const TResponse& response)
{
    auto request =
        std::make_unique<TEvPartitionCommonPrivate::TEvReadBlobCompleted>(
            response.GetError());

    request->BlobId = Request->BlobId;
    request->BytesCount = BytesCount;
    if (!HasError(response.GetError())) {
        request->ReadStats = ReadStats;
    }
    request->RequestTime = ResponseReceived - RequestSent;
    request->GroupId = Request->GroupId;
    request->BSGroupOperationId = BSGroupOperationId;
    request->ErrorSource = response.ErrorSource;
    request->IsBackgroundRequest = Request->IsBackgroundRequest;
    request->DeadlineSeen = DeadlineSeen;

    NCloud::Send(ctx, PartitionActorId, std::move(request));
}

void TReadBlobActor::ReplyAndDie(
    const TActorContext& ctx,
    std::unique_ptr<TResponse> response)
{
    if (HasError(response->GetError())) {
        if (!response->ErrorSource) {
            response->ErrorSource = EErrorSource::Regular;
        }
        if (response->ErrorSource == EErrorSource::ContractViolation) {
            ReportContractViolationReadBlobError(
                FormatError(response->GetError()),
                {{"tabletId", PartitionTabletId},
                 {"blobId", Request->BlobId.ToString()}});
        }
    }

    NotifyCompleted(ctx, *response);

    if (ResponseReceived) {
        LWTRACK(
            ResponseSent_Partition,
            RequestInfo->CallContext->LWOrbit,
            "ReadBlob",
            RequestInfo->CallContext->RequestId);
    }

    TLongRunningOperationCompanion::RequestFinished(ctx, response->GetError());

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

void TReadBlobActor::ReplyError(
    const NActors::TActorContext& ctx,
    TStringBuf errorMessage,
    EErrorSource errorSource,
    const NKikimr::TEvBlobStorage::TEvGetResult* response)
{
    auto error = MakeError(E_REJECTED, TString(errorMessage));
    LOG_ERROR(
        ctx,
        TBlockStoreComponents::PARTITION_COMMON,
        "[%lu] ReadBlob failed: %s\n%s",
        PartitionTabletId,
        FormatError(error).data(),
        response ? response->Print(false).data() : "");

    auto reply = std::make_unique<TResponse>(std::move(error));
    reply->ErrorSource = errorSource;
    ReplyAndDie(ctx, std::move(reply));
}

bool TReadBlobActor::FillBrokenDataAndFilterItOut(
    const NKikimr::TEvBlobStorage::TEvGetResult* msg,
    const TSgList& sglist,
    const NActors::TActorContext& ctx,
    TDataThatCanBeProcessed* dataThatCanBeProcessed)
{
    if (StorageAccessMode != EStorageAccessMode::Repair) {
        return false;
    }

    auto isBroken = [](const auto& response)
    {
        return response.Status != NKikimrProto::OK &&
               NCloud::IsUnrecoverable(response.Status);
    };

    bool hasBrokenBlocks = false;
    for (size_t i = 0; i < msg->ResponseSz; ++i) {
        if (isBroken(msg->Responses[i])) {
            hasBrokenBlocks = true;
            break;
        }
    }

    if (!hasBrokenBlocks) {
        return false;
    }

    dataThatCanBeProcessed->Responses.reserve(msg->ResponseSz);
    dataThatCanBeProcessed->ValidatedCompressedBlobRead = ValidatedCompressedRead;
    if (dataThatCanBeProcessed->ValidatedCompressedBlobRead) {
        auto& read = *dataThatCanBeProcessed->ValidatedCompressedBlobRead;
        read.BlobRanges.clear();
        read.StoredReads.clear();
    }

    const auto markerBlock = GetBrokenDataMarkerBlock(BlockSize);
    STORAGE_VERIFY(
        markerBlock.size() == BlockSize,
        TWellKnownEntityTypes::TABLET,
        PartitionTabletId);

    size_t blockIndex = 0;
    for (size_t requestIndex = 0; requestIndex < msg->ResponseSz;
         ++requestIndex)
    {
        const auto& response = msg->Responses[requestIndex];
        if (isBroken(response)) {
            LOG_WARN(
                ctx,
                TBlockStoreComponents::PARTITION_COMMON,
                "[%lu] Repairing TEvBlobStorage::TEvGet %s error (%s)",
                PartitionTabletId,
                NKikimrProto::EReplyStatus_Name(response.Status).data(),
                msg->Print(false).data());
        } else {
            dataThatCanBeProcessed->Responses.push_back(response);
            if (dataThatCanBeProcessed->ValidatedCompressedBlobRead) {
                auto& filteredRead =
                    *dataThatCanBeProcessed->ValidatedCompressedBlobRead;

                auto query = ValidatedCompressedRead->StoredReads[requestIndex];
                const auto* first =
                    ValidatedCompressedRead->BlobRanges.begin() +
                    query.FirstRange;

                auto& ranges = filteredRead.BlobRanges;
                query.FirstRange = ranges.size();
                ranges.insert(ranges.end(), first, first + query.RangeCount);
                filteredRead.StoredReads.push_back(query);
            }
        }

        const auto& range = QueryBlockRanges[requestIndex];
        for (; blockIndex < sglist.size() &&
               Request->BlobOffsets[blockIndex] <= range.End;
             ++blockIndex)
        {
            const auto& block = sglist[blockIndex];
            if (isBroken(response)) {
                STORAGE_VERIFY(
                    block.Data(),
                    TWellKnownEntityTypes::TABLET,
                    PartitionTabletId);
                STORAGE_VERIFY(
                    block.Size() == BlockSize,
                    TWellKnownEntityTypes::TABLET,
                    PartitionTabletId);
                memcpy(
                    const_cast<char*>(block.Data()),
                    markerBlock.data(),
                    markerBlock.size());
            } else {
                dataThatCanBeProcessed->Sglist.push_back(block);
                dataThatCanBeProcessed->BlockOffsets.push_back(
                    Request->BlobOffsets[blockIndex]);
            }
        }
    }

    // Exclude repair markers from the logical byte count.
    ReadStats.RequestedBytes =
        dataThatCanBeProcessed->BlockOffsets.size() * BlockSize;
    return true;
}

TResultOrError<TVector<ui32>> TReadBlobActor::DecompressReadResultToSglist(
    std::span<const TEvBlobStorage::TEvGetResult::TResponse> responses,
    std::span<const TBlockDataRef> sglist,
    const TValidatedBlobRead& compressedBlobRead)
{
    TRope data;
    for (const auto& response: responses) {
        // Preserve the original buffers for error logging.
        data.Insert(data.End(), TRope(response.Buffer));
    }

    TVector<ui32> blockChecksums;
    const ui64 startCycles = GetCycleCount();
    const auto error = DecompressBlob(
        compressedBlobRead,
        data,
        sglist,
        ShouldCalculateChecksums ? &blockChecksums : nullptr);
    if (HasError(error)) {
        return error;
    }
    if (!sglist.empty()) {
        ReadStats.DecompressionCpuTimeUs =
            CyclesToDurationSafe(GetCycleCount() - startCycles).MicroSeconds();
    }

    return std::move(blockChecksums);
}

TResultOrError<TVector<ui32>> TReadBlobActor::CopyReadResultToSglist(
    std::span<TEvBlobStorage::TEvGetResult::TResponse> responses,
    std::span<const TBlockDataRef> sglist,
    std::span<const ui16> blockOffsets)
{
    size_t sglistIndex = 0;
    TVector<ui32> blockChecksums;

    for (auto& response: responses) {
        STORAGE_VERIFY(
            response.Status == NKikimrProto::OK,
            TWellKnownEntityTypes::TABLET,
            PartitionTabletId);

        for (auto iter = response.Buffer.begin(); iter.Valid();) {
            if (sglistIndex >= sglist.size()) {
                return MakeError(E_REJECTED, "response is out of range");
            }

            STORAGE_VERIFY(
                sglist[sglistIndex].Size() == BlockSize,
                TWellKnownEntityTypes::TABLET,
                PartitionTabletId);

            void* to = const_cast<char*>(sglist[sglistIndex].Data());
            if (ShouldCalculateChecksums) {
                auto block = TString::Uninitialized(BlockSize);
                iter.ExtractPlainDataAndAdvance(block.begin(), BlockSize);
                blockChecksums.push_back(
                    ComputeDefaultDigest({block.data(), BlockSize}));

                memcpy(to, block.data(), BlockSize);
            } else {
                iter.ExtractPlainDataAndAdvance(to, BlockSize);
            }
            ++sglistIndex;
        }
    }

    if (sglistIndex != blockOffsets.size()) {
        return MakeError(E_REJECTED, "invalid response received");
    }

    return std::move(blockChecksums);
}

TVector<ui32> TReadBlobActor::FillBlockChecksumsForRecoveredBlocksIfNeeded(
    std::span<const ui16> blockOffsets,
    std::span<const ui16> blockOffsetsWithoutRecovered,
    TVector<ui32> blockChecksumsWithoutRecovered)
{
    if (!ShouldCalculateChecksums ||
        blockOffsets.size() == blockOffsetsWithoutRecovered.size())
    {
        return blockChecksumsWithoutRecovered;
    }

    TVector<ui32> blockChecksums;
    blockChecksums.reserve(blockOffsets.size());

    STORAGE_VERIFY(
        blockOffsets.size() >= blockOffsetsWithoutRecovered.size(),
        TWellKnownEntityTypes::TABLET,
        PartitionTabletId);

    const auto markerBlock = GetBrokenDataMarkerBlock(BlockSize);
    const ui32 markerBlockChecksum =
        ComputeDefaultDigest({markerBlock.data(), markerBlock.size()});

    // blockOffsetsWithoutRecoveredBlocks is a subset of originalBlockOffsets,
    // sorted in ascending order
    size_t originalIdx = 0;
    size_t newIdx = 0;
    while (originalIdx < blockOffsets.size() &&
           newIdx < blockOffsetsWithoutRecovered.size())
    {
        if (blockOffsets[originalIdx] == blockOffsetsWithoutRecovered[newIdx]) {
            blockChecksums.push_back(blockChecksumsWithoutRecovered[newIdx]);
            ++originalIdx;
            ++newIdx;
        } else {
            STORAGE_VERIFY(
                blockOffsetsWithoutRecovered[newIdx] >
                    blockOffsets[originalIdx],
                TWellKnownEntityTypes::TABLET,
                PartitionTabletId);
            blockChecksums.push_back(markerBlockChecksum);
            ++originalIdx;
        }
    }

    STORAGE_VERIFY(
        newIdx == blockOffsetsWithoutRecovered.size(),
        TWellKnownEntityTypes::TABLET,
        PartitionTabletId);

    for (; originalIdx < blockOffsets.size(); ++originalIdx) {
        blockChecksums.push_back(markerBlockChecksum);
    }

    return blockChecksums;
}

////////////////////////////////////////////////////////////////////////////////

void TReadBlobActor::HandleGetResult(
    const TEvBlobStorage::TEvGetResult::TPtr& ev,
    const TActorContext& ctx)
{
    ResponseReceived = ctx.Now();

    auto* msg = ev->Get();

    RequestInfo->CallContext->LWOrbit = std::move(msg->Orbit);

    if (msg->Status != NKikimrProto::OK) {
        DeadlineSeen = msg->Status == NKikimrProto::DEADLINE;
        ReplyError(ctx, msg->ErrorReason, EErrorSource::BlobStorage, msg);
        return;
    }

    TVector<ui32> blockChecksums;

    if (Queries.size() != msg->ResponseSz) {
        ReplyError(
            ctx,
            "Number of responses does not match number of requests",
            EErrorSource::ContractViolation,
            msg);
        return;
    }

    for (size_t i = 0; i < msg->ResponseSz; ++i) {
        const auto& response = msg->Responses[i];
        const auto& query = Queries[i];
        if (response.Status != NKikimrProto::OK) {
            continue;
        }
        if (response.Buffer.GetSize() != query.Size) {
            const TString description =
                TStringBuilder()
                << "Invalid blob response size at index " << i << ": expected "
                << query.Size << " bytes, got " << response.Buffer.GetSize();
            ReplyError(ctx, description, EErrorSource::ContractViolation, msg);
            return;
        }
        if (response.Shift != query.Shift) {
            const TString description =
                TStringBuilder()
                << "Invalid blob response offset at index " << i
                << ": expected " << query.Shift << ", got " << response.Shift;
            ReplyError(ctx, description, EErrorSource::ContractViolation, msg);
            return;
        }
    }

    if (auto guard = Request->Sglist.Acquire()) {
        const auto& sglist = guard.Get();

        TDataThatCanBeProcessed dataThatCanBeProcessed;

        const bool hasBrokenBlocks = FillBrokenDataAndFilterItOut(
            msg,
            sglist,
            ctx,
            &dataThatCanBeProcessed);

        std::span<TEvBlobStorage::TEvGetResult::TResponse> responsesToProcess;
        std::span<const TBlockDataRef> sglistToProcess;
        std::span<const ui16> blockOffsetsToProcess;
        TValidatedBlobRead* compressedBlobReadToProcess = nullptr;

        if (!hasBrokenBlocks) {
            responsesToProcess = {msg->Responses.Get(), msg->ResponseSz};
            sglistToProcess = sglist;
            blockOffsetsToProcess = Request->BlobOffsets;
            compressedBlobReadToProcess =
                ValidatedCompressedRead ? &*ValidatedCompressedRead : nullptr;
        } else {
            responsesToProcess = dataThatCanBeProcessed.Responses;
            sglistToProcess = dataThatCanBeProcessed.Sglist;
            blockOffsetsToProcess = dataThatCanBeProcessed.BlockOffsets;
            compressedBlobReadToProcess =
                dataThatCanBeProcessed.ValidatedCompressedBlobRead
                    ? &*dataThatCanBeProcessed.ValidatedCompressedBlobRead
                    : nullptr;
        }

        for (auto& response: responsesToProcess) {
            if (response.Status != NKikimrProto::OK) {
                DeadlineSeen = response.Status == NKikimrProto::DEADLINE;
                ReplyError(
                    ctx,
                    "TEvBlobStorage::TEvGet failed: read error",
                    EErrorSource::BlobStorage,
                    msg);
                return;
            }
            if (response.Id != Request->BlobId) {
                ReplyError(
                    ctx,
                    "response blob id mismatch with request blob id",
                    EErrorSource::ContractViolation,
                    msg);
                return;
            }
        }

        TResultOrError<TVector<ui32>> checksumsOrError = [&]()
        {
            if (compressedBlobReadToProcess) {
                return DecompressReadResultToSglist(
                    responsesToProcess,
                    sglistToProcess,
                    *compressedBlobReadToProcess);
            }
            return CopyReadResultToSglist(
                responsesToProcess,
                sglistToProcess,
                blockOffsetsToProcess);
        }();

        if (HasError(checksumsOrError.GetError())) {
            ReplyError(
                ctx,
                checksumsOrError.GetError().GetMessage(),
                EErrorSource::ContractViolation,
                msg);
            return;
        }

        blockChecksums = FillBlockChecksumsForRecoveredBlocksIfNeeded(
            Request->BlobOffsets,
            blockOffsetsToProcess,
            checksumsOrError.ExtractResult());
    } else {
        ReplyAndDie(
            ctx,
            std::make_unique<TResponse>(MakeError(
                E_CANCELLED,
                "failed to acquire sglist in ReadBlobActor")));
        return;
    }

    auto response = std::make_unique<TResponse>();
    response->BlockChecksums = std::move(blockChecksums);
    response->ExecCycles = RequestInfo->GetExecCycles();
    ReplyAndDie(ctx, std::move(response));
}

void TReadBlobActor::HandleUndelivered(
    const NActors::TEvents::TEvUndelivered::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto response = std::make_unique<TResponse>(
        MakeError(E_REJECTED, "Get event undelivered %s", ev->Get()->Reason));

    ReplyAndDie(ctx, std::move(response));
}

void TReadBlobActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    auto response = std::make_unique<TResponse>(
        MakeError(E_REJECTED, "tablet is shutting down"));

    ReplyAndDie(ctx, std::move(response));
}

STFUNC(TReadBlobActor::StateWork)
{
    TRequestScope timer(*RequestInfo);

    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvents::TEvWakeup,
            TLongRunningOperationCompanion::HandleTimeout);
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(TEvBlobStorage::TEvGetResult, HandleGetResult);
        HFunc(TEvents::TEvUndelivered, HandleUndelivered);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::PARTITION_COMMON,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace NCloud::NBlockStore::NStorage
