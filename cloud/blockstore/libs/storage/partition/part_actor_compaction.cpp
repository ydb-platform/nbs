#include "part_actor.h"

#include "part_compaction_logic.h"
#include "part_readblobinfo_logic.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/partition/model/background_ops_throttling.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_read_blob.h>

#include <cloud/storage/core/libs/common/alloc.h>
#include <cloud/storage/core/libs/common/block_buffer.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/algorithm.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

TVector<ui32> EnsureBlockChecksums(
    const TVector<std::optional<ui32>>& blockChecksums,
    ui64 tabletId)
{
    TVector<ui32> result;
    result.reserve(blockChecksums.size());
    for (const auto& checksum: blockChecksums) {
        if (!checksum) {
            ReportBlockChecksumAbsent(
                "block checksum is absent",
                {{"tabletId", ToString(tabletId)}});
            result.push_back(0);
            continue;
        }
        result.push_back(*checksum);
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

template <typename TRangeCompactionInfo>
void FillRangeCompactionInfos(
    TVector<TRangeCompactionInfo>& infos,
    const TVector<TPartialBlobId>& blobsToReadBlobMetas,
    const TVector<TPartialBlobId>& blobsToReadBlockMasks,
    const TVector<NProto::TBlobMeta>& blobMetas,
    const TVector<TBlockMask>& blockMasks)
{
    for (size_t i = 0; i < blobsToReadBlobMetas.size(); ++i) {
        const auto& blobId = blobsToReadBlobMetas[i];
        const auto& blobMeta = blobMetas[i];

        for (auto& rc: infos) {
            auto* ab = rc.AffectedBlobs.FindPtr(blobId);
            if (!ab) {
                continue;
            }
            ab->BlobMeta = blobMeta;
        }
    }

    for (size_t i = 0; i < blobsToReadBlockMasks.size(); ++i) {
        const auto& blobId = blobsToReadBlockMasks[i];
        const auto& blockMask = blockMasks[i];

        for (auto& rc: infos) {
            auto* ab = rc.AffectedBlobs.FindPtr(blobId);
            if (!ab) {
                continue;
            }
            ab->BlockMask = blockMask;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
class TCompactionActor final: public TActorBootstrapped<TCompactionActor>
{
    // Possible state transitions:
    // - Initial state -> WaitingToVerifyBlobChecksums -> Done
    // - Initial state -> WaitingToAddBlobs -> Done
    // - Initial state -> Done

    enum class EReadBlobInfosState
    {
        Initial = 0,
        WaitingToVerifyBlobChecksums = 1,
        WaitingToAddBlobs = 2,
        Done = 3,
    };

public:
    using TRequest = TBlobCompactionRequest;

    struct TBatchRequest
    {
        TPartialBlobId BlobId;
        TActorId Proxy;
        TVector<ui16> BlobOffsets;
        TVector<ui16> UnchangedBlobOffsets;
        TVector<TRequest*> Requests;
        TRangeCompactionInfo* RangeCompactionInfo = nullptr;
        ui32 GroupId = 0;
        TVector<ui32> BlockChecksums;
        TBlobCompressionMetadata CompressionMetadata;

        TBatchRequest() = default;

        TBatchRequest(const TPartialBlobId& blobId,
                      const TActorId& proxy,
                      TVector<ui16> blobOffsets,
                      TVector<ui16> unchangedBlobOffsets,
                      TVector<TRequest*> requests,
                      TRangeCompactionInfo* rangeCompactionInfo,
                      ui32 groupId)
            : BlobId(blobId)
            , Proxy(proxy)
            , BlobOffsets(std::move(blobOffsets))
            , UnchangedBlobOffsets(std::move(unchangedBlobOffsets))
            , Requests(std::move(requests))
            , RangeCompactionInfo(rangeCompactionInfo)
            , GroupId(groupId)
        {}
    };

private:
    const TRequestInfoPtr RequestInfo;

    const ui64 TabletId;
    const TVolumeLabelsConstPtr VolumeLabels;
    const TActorId Tablet;
    const ui32 BlockSize;
    const std::optional<ui32> RepairBlockChecksum;
    const ui32 MaxAffectedBlocksPerCompaction;
    const bool ForceChecksumsCalculation;
    const IBlockDigestGeneratorPtr BlockDigestGenerator;
    const TDuration BlobStorageAsyncRequestTimeout;
    const ECompactionType CompactionType;
    TChildLogTitle LogTitle;

    const ui64 CommitId;

    TVector<TRangeCompactionInfo> RangeCompactionInfos;
    TVector<TRequest> Requests;

    // If true, partition compaction splits the per-blob BlockMask / BlobMeta
    // read into a separate transaction issued by TCompactionActor instead of
    // doing it inside the main TCompaction prepare phase.
    const bool SplitCompactionTxEnabled;
    const bool VerifyBlobCompressionMetadata;

    TVector<TPartialBlobId> BlobsToReadBlockMasks;
    TVector<TPartialBlobId> BlobsToReadBlobMetas;
    TPartialBlobId2CompressionMetadataMap BlobId2CompressionMetadata;
    const TBlobCompressorPtr BlobCompressor;

    EReadBlobInfosState ReadBlobInfosState = EReadBlobInfosState::Initial;

    TVector<IProfileLog::TBlockInfo> AffectedBlockInfos;

    TVector<TBatchRequest> BatchRequests;
    size_t ReadRequestsCompleted = 0;
    size_t RealReadRequestsCompleted = 0;
    size_t WriteAndPatchBlobRequestsCompleted = 0;

    ui64 ReadExecCycles = 0;
    ui64 ReadWaitCycles = 0;
    ui64 MaxExecCyclesFromRead = 0;
    ui64 MaxExecCyclesFromWrite = 0;

    TInstant ReadBlobsStarted;
    TDuration ReadBlobsTime;

    TInstant WriteBlobsStarted;
    TDuration WriteBlobsTime;

    TInstant AddBlobsStarted;
    TDuration AddBlobsTime;

    TDuration CompactionTxTime;

    TVector<TCallContextPtr> ForkedReadCallContexts;
    TVector<TCallContextPtr> ForkedWriteAndPatchCallContexts;
    bool SafeToUseOrbit = true;

public:
    TCompactionActor(
        TRequestInfoPtr requestInfo,
        ui64 tabletId,
        TVolumeLabelsConstPtr volumeLabels,
        const TActorId& tablet,
        ui32 blockSize,
        EStorageAccessMode storageAccessMode,
        ui32 maxAffectedBlocksPerCompaction,
        bool forceChecksumsCalculation,
        IBlockDigestGeneratorPtr blockDigestGenerator,
        TDuration blobStorageAsyncRequestTimeout,
        ECompactionType compactionType,
        ui64 commitId,
        TVector<TRangeCompactionInfo> rangeCompactionInfos,
        TVector<TRequest> requests,
        TDuration compactionTxTime,
        TChildLogTitle logTitle,
        bool splitTxEnabled,
        TVector<TPartialBlobId> blobsToReadBlockMasks,
        TVector<TPartialBlobId> blobsToReadBlobMetas,
        TPartialBlobId2CompressionMetadataMap blobId2CompressionMetadata,
        bool verifyBlobCompressionMetadata,
        TBlobCompressorPtr blobCompressor);

    void Bootstrap(const TActorContext& ctx);

private:
    void InitBlockDigests();

    void ReadBlocks(const TActorContext& ctx);
    void CompressBlobsIfNeeded();
    void WriteBlobs(const TActorContext& ctx);
    void AddBlobs(const TActorContext& ctx);
    void MakeDiffs(TRangeCompactionInfo& rc);

    void ApplyChecksumFixups();
    NProto::TError VerifyBlockChecksums();
    void ReadBlobFinished(const TActorContext& ctx);

    void NotifyCompleted(const TActorContext& ctx, const NProto::TError& error);
    bool HandleError(const TActorContext& ctx, const NProto::TError& error);

    void ReplyAndDie(
        const TActorContext& ctx,
        std::unique_ptr<TEvPartitionPrivate::TEvCompactionResponse> response);

private:
    STFUNC(StateWork);

    template <typename TEvent>
    void HandleWriteOrPatchBlobResponse(
        TEvent& ev,
        const TActorContext& ctx);

    void HandleReadBlobResponse(
        const TEvPartitionCommonPrivate::TEvReadBlobResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleWriteBlobResponse(
        const TEvPartitionCommonPrivate::TEvWriteBlobResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePatchBlobResponse(
        const TEvPartitionCommonPrivate::TEvPatchBlobResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleAddBlobsResponse(
        const TEvPartitionPrivate::TEvAddBlobsResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleCompactionReadBlobInfoResponse(
        const TEvPartitionPrivate::TEvCompactionReadBlobInfoResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TCompactionActor::TCompactionActor(
    TRequestInfoPtr requestInfo,
    ui64 tabletId,
    TVolumeLabelsConstPtr volumeLabels,
    const TActorId& tablet,
    ui32 blockSize,
    EStorageAccessMode storageAccessMode,
    ui32 maxAffectedBlocksPerCompaction,
    bool forceChecksumsCalculation,
    IBlockDigestGeneratorPtr blockDigestGenerator,
    TDuration blobStorageAsyncRequestTimeout,
    ECompactionType compactionType,
    ui64 commitId,
    TVector<TRangeCompactionInfo> rangeCompactionInfos,
    TVector<TRequest> requests,
    TDuration compactionTxTime,
    TChildLogTitle logTitle,
    bool splitTxEnabled,
    TVector<TPartialBlobId> blobsToReadBlockMasks,
    TVector<TPartialBlobId> blobsToReadBlobMetas,
    TPartialBlobId2CompressionMetadataMap blobId2CompressionMetadata,
    bool verifyBlobCompressionMetadata,
    TBlobCompressorPtr blobCompressor)
    : RequestInfo(std::move(requestInfo))
    , TabletId(tabletId)
    , VolumeLabels(std::move(volumeLabels))
    , Tablet(tablet)
    , BlockSize(blockSize)
    , RepairBlockChecksum(GetRepairBlockChecksum(storageAccessMode, blockSize))
    , MaxAffectedBlocksPerCompaction(maxAffectedBlocksPerCompaction)
    , ForceChecksumsCalculation(forceChecksumsCalculation)
    , BlockDigestGenerator(std::move(blockDigestGenerator))
    , BlobStorageAsyncRequestTimeout(blobStorageAsyncRequestTimeout)
    , CompactionType(compactionType)
    , LogTitle(std::move(logTitle))
    , CommitId(commitId)
    , RangeCompactionInfos(std::move(rangeCompactionInfos))
    , Requests(std::move(requests))
    , SplitCompactionTxEnabled(splitTxEnabled)
    , VerifyBlobCompressionMetadata(verifyBlobCompressionMetadata)
    , BlobsToReadBlockMasks(std::move(blobsToReadBlockMasks))
    , BlobsToReadBlobMetas(std::move(blobsToReadBlobMetas))
    , BlobId2CompressionMetadata(std::move(blobId2CompressionMetadata))
    , BlobCompressor(std::move(blobCompressor))
    , CompactionTxTime(compactionTxTime)
{}

void TCompactionActor::Bootstrap(const TActorContext& ctx)
{
    TRequestScope timer(*RequestInfo);

    Become(&TThis::StateWork);

    LWTRACK(
        RequestReceived_PartitionWorker,
        RequestInfo->CallContext->LWOrbit,
        "Compaction",
        RequestInfo->CallContext->RequestId);

    if (SplitCompactionTxEnabled &&
        (!BlobsToReadBlockMasks.empty() || !BlobsToReadBlobMetas.empty()))
    {
        auto request = std::make_unique<
            TEvPartitionPrivate::TEvCompactionReadBlobInfoRequest>(
            BlobsToReadBlockMasks,
            BlobsToReadBlobMetas);

        NCloud::Send(ctx, Tablet, std::move(request));
    } else {
        ReadBlobInfosState = EReadBlobInfosState::Done;
        ApplyChecksumFixups();
    }

    if (Requests) {
        ReadBlocks(ctx);

        if (ReadRequestsCompleted == Requests.size()) {
            // all blocks are in Fresh index there is nothing to read
            WriteBlobs(ctx);
        }
    } else {
        InitBlockDigests();

        // for zeroed range we only add deletion marker to the index
        AddBlobs(ctx);
    }
}

void TCompactionActor::ApplyChecksumFixups()
{
    for (auto& rc: RangeCompactionInfos) {
        ::NCloud::NBlockStore::NStorage::NPartition::ApplyChecksumFixups(rc);
    }
}

NProto::TError TCompactionActor::VerifyBlockChecksums()
{
    for (const auto& batch: BatchRequests) {
        auto& rc = *batch.RangeCompactionInfo;

        const size_t n = Min(batch.Requests.size(), batch.BlockChecksums.size());
        for (ui32 i = 0; i < n; ++i) {
            const auto* r = batch.Requests[i];
            if (RepairBlockChecksum == batch.BlockChecksums[i]) {
                // Persist the checksum of the marker written by repair.
                rc.BlockChecksums[r->IndexInBlobContent] =
                    batch.BlockChecksums[i];
                continue;
            }
            if (!rc.BlockChecksums[r->IndexInBlobContent]) {
                ReportBlockChecksumAbsent(
                    "block checksum is absent",
                    {{"blobId", ToString(MakeBlobId(TabletId, r->BlobId))},
                     {"blockIndex", r->BlockIndex},
                     {"blobOffset", r->BlobOffset}});
                rc.BlockChecksums[r->IndexInBlobContent] = 0;
            }
            const ui32 expectedChecksum =
                *rc.BlockChecksums[r->IndexInBlobContent];

            auto error = VerifyBlockChecksum(
                batch.BlockChecksums[i],
                MakeBlobId(TabletId, r->BlobId),
                r->BlockIndex,
                r->BlobOffset,
                expectedChecksum,
                VolumeLabels);

            if (HasError(error)) {
                return error;
            }
        }
    }

    return {};
}

void TCompactionActor::ReadBlobFinished(const TActorContext& ctx)
{
    bool needToWaitToVerifyChecksums = false;

    for (const auto& batch: BatchRequests) {
        if (batch.RangeCompactionInfo->ChecksumFixups) {
            needToWaitToVerifyChecksums = true;
            break;
        }
    }

    if (ReadBlobInfosState != EReadBlobInfosState::Done &&
        needToWaitToVerifyChecksums)
    {
        STORAGE_VERIFY_C(
            ReadBlobInfosState == EReadBlobInfosState::Initial,
            TWellKnownEntityTypes::TABLET,
            TabletId,
            "Invalid read blob infos state: " << ui32(ReadBlobInfosState));

        // Postpone verification of block checksums until blob infos are read
        ReadBlobInfosState = EReadBlobInfosState::WaitingToVerifyBlobChecksums;
        return;
    }

    auto error = VerifyBlockChecksums();
    if (HasError(error)) {
        HandleError(ctx, error);
        return;
    }

    RequestInfo->AddExecCycles(MaxExecCyclesFromRead);

    if (ReadBlobsStarted) {
        ReadBlobsTime = ctx.Now() - ReadBlobsStarted;
    }

    ReadExecCycles = RequestInfo->GetExecCycles();
    ReadWaitCycles = RequestInfo->GetWaitCycles();

    for (auto context: ForkedReadCallContexts) {
        RequestInfo->CallContext->LWOrbit.Join(context->LWOrbit);
    }

    WriteBlobs(ctx);
}

void TCompactionActor::InitBlockDigests()
{
    for (auto& rc: RangeCompactionInfos) {
        const auto& sgList =
            std::get<TGuardedBuffer<TBlockBuffer>>(rc.BlobContent)
                .Get()
                .GetBlocks();

        if (rc.DataBlobId) {
            Y_ABORT_UNLESS(sgList.size() == rc.BlockRange.Size() - rc.DataBlobSkipMask.Count());

            ui32 skipped = 0;
            for (const ui32 blockIndex: xrange(rc.BlockRange)) {
                if (rc.DataBlobSkipMask.Get(blockIndex - rc.BlockRange.Start)) {
                    ++skipped;
                    continue;
                }

                const auto digest =
                    ForceChecksumsCalculation
                        ? BlockDigestGenerator->ComputeDigestForce(
                              sgList
                                  [blockIndex - rc.BlockRange.Start - skipped])
                        : BlockDigestGenerator->ComputeDigest(
                              blockIndex,
                              sgList
                                  [blockIndex - rc.BlockRange.Start - skipped]);

                if (digest.Defined()) {
                    AffectedBlockInfos.push_back({blockIndex, *digest});
                }
            }
        }

        if (rc.ZeroBlobId) {
            for (const ui32 blockIndex: xrange(rc.BlockRange)) {
                if (rc.ZeroBlobSkipMask.Get(blockIndex - rc.BlockRange.Start)) {
                    continue;
                }

                const auto digest =
                    ForceChecksumsCalculation
                        ? BlockDigestGenerator->ComputeDigestForce(
                              TBlockDataRef::CreateZeroBlock(BlockSize))
                        : BlockDigestGenerator->ComputeDigest(
                              blockIndex,
                              TBlockDataRef::CreateZeroBlock(BlockSize));

                if (digest.Defined()) {
                    AffectedBlockInfos.push_back({blockIndex, *digest});
                }
            }
        }
    }
}

void TCompactionActor::ReadBlocks(const TActorContext& ctx)
{
    ReadBlobsStarted = ctx.Now();

    TVector<TRequest*> requests(Reserve(Requests.size()));
    for (auto& r: Requests) {
        requests.push_back(&r);
    }

    const auto makeTie = [](const TRequest* request)
    {
        return std::tie(
            request->BlobId,
            request->RangeCompactionIndex,
            request->BlobOffset);
    };

    Sort(
        requests,
        [makeTie](const TRequest* l, const TRequest* r)
        { return makeTie(l) < makeTie(r); });

    TBatchRequest current;
    ui32 currentRangeCompactionIndex = 0;
    for (auto* r: requests) {
        if (IsDeletionMarker(r->BlobId)) {
            ++ReadRequestsCompleted;
            continue;
        }

        if (std::tie(current.BlobId, currentRangeCompactionIndex) !=
            std::tie(r->BlobId, r->RangeCompactionIndex))
        {
            if (current.BlobOffsets || current.UnchangedBlobOffsets) {
                BatchRequests.emplace_back(
                    current.BlobId,
                    current.Proxy,
                    std::move(current.BlobOffsets),
                    std::move(current.UnchangedBlobOffsets),
                    std::move(current.Requests),
                    current.RangeCompactionInfo,
                    current.GroupId);
            }
            current.GroupId = r->GroupId;
            current.BlobId = r->BlobId;
            current.Proxy = r->Proxy;
            currentRangeCompactionIndex = r->RangeCompactionIndex;
            current.RangeCompactionInfo =
                &RangeCompactionInfos[r->RangeCompactionIndex];
        }

        if (current.BlobId == current.RangeCompactionInfo->OriginalBlobId) {
            if (r->IndexInBlobContent == r->BlobOffset) {
                current.UnchangedBlobOffsets.push_back(r->BlobOffset);
            } else {
                current.BlobOffsets.push_back(r->BlobOffset);
                current.Requests.push_back(r);
            }
        } else {
            current.BlobOffsets.push_back(r->BlobOffset);
            current.Requests.push_back(r);
        }
    }

    if (current.BlobOffsets || current.UnchangedBlobOffsets) {
        BatchRequests.emplace_back(
            current.BlobId,
            current.Proxy,
            std::move(current.BlobOffsets),
            std::move(current.UnchangedBlobOffsets),
            std::move(current.Requests),
            current.RangeCompactionInfo,
            current.GroupId);
    }

    for (auto& batch: BatchRequests) {
        auto it = BlobId2CompressionMetadata.find(batch.BlobId);
        const bool metadataKnown = it != BlobId2CompressionMetadata.end();
        auto error = ValidateBlobCompressionMetadataPresence(
            VerifyBlobCompressionMetadata,
            TabletId,
            MakeBlobId(TabletId, batch.BlobId),
            metadataKnown);
        if (HandleError(ctx, error)) {
            return;
        }

        batch.CompressionMetadata =
            metadataKnown
                ? it->second
                : TBlobCompressionMetadata{TNotCompressedBlobMarker{}};
    }

    const auto readBlobDeadline =
        BlobStorageAsyncRequestTimeout
            ? ctx.Now() + BlobStorageAsyncRequestTimeout
            : TInstant::Max();

    for (ui32 batchIndex = 0; batchIndex < BatchRequests.size(); ++batchIndex) {
        auto& batch = BatchRequests[batchIndex];
        if (batch.UnchangedBlobOffsets) {
            batch.RangeCompactionInfo->UnchangedBlobOffsets =
                std::move(batch.UnchangedBlobOffsets);
            ReadRequestsCompleted +=
                batch.RangeCompactionInfo->UnchangedBlobOffsets.size();

            if (batch.BlobOffsets.empty()) {
                continue;
            }
        }

        auto& blobContent = batch.RangeCompactionInfo->BlobContent;
        const auto& srcSglist =
            std::get<TGuardedBuffer<TBlockBuffer>>(blobContent)
                .Get()
                .GetBlocks();

        TSgList subset(Reserve(batch.Requests.size()));
        for (const auto* r: batch.Requests) {
            subset.push_back(srcSglist[r->IndexInBlobContent]);
        }

        // TODO: initialize checksums at UnchangedBlobOffsets - right now we
        // leave zeroes at those offsets => checksum verification can produce
        // false negatives in case BlobPatchingEnabled == true

        auto subSgList = std::get<TGuardedBuffer<TBlockBuffer>>(blobContent)
                             .CreateGuardedSgList(std::move(subset));

        const bool shouldCalculateChecksums =
            !batch.RangeCompactionInfo->BlockChecksums.empty();
        auto request =
            std::make_unique<TEvPartitionCommonPrivate::TEvReadBlobRequest>(
                MakeBlobId(TabletId, batch.BlobId),
                batch.Proxy,
                std::move(batch.BlobOffsets),
                std::move(subSgList),
                batch.GroupId,
                NKikimrBlobStorage::AsyncRead,
                readBlobDeadline,   // deadline
                shouldCalculateChecksums,
                std::move(batch.CompressionMetadata));

        if (!RequestInfo->CallContext->LWOrbit.Fork(request->CallContext->LWOrbit)) {
            LWTRACK(
                ForkFailed,
                RequestInfo->CallContext->LWOrbit,
                "TEvPartitionCommonPrivate::TEvReadBlobRequest",
                RequestInfo->CallContext->RequestId);
        }
        request->CallContext->RequestId = RequestInfo->CallContext->RequestId;

        ForkedReadCallContexts.emplace_back(request->CallContext);

        NCloud::Send(
            ctx,
            Tablet,
            std::move(request),
            batchIndex);
    }
}

void TCompactionActor::MakeDiffs(TRangeCompactionInfo& rc)
{
    const auto& sgList = std::get<TGuardedBuffer<TBlockBuffer>>(rc.BlobContent)
                             .Get()
                             .GetBlocks();

    rc.DiffCount = sgList.size() - rc.UnchangedBlobOffsets.size();
    rc.Diffs.Reset(new TEvBlobStorage::TEvPatch::TDiff[rc.DiffCount]);
    ui32 i = 0;
    ui32 j = 0;
    while (true) {
        while (j < rc.UnchangedBlobOffsets.size()
                && rc.UnchangedBlobOffsets[j] == i)
        {
            ++i;
            ++j;
        }

        if (i == sgList.size()) {
            break;
        }

        auto& dataBlock = sgList[i];
        TString buffer(dataBlock.Data(), dataBlock.Size());
        rc.Diffs[i - j].Set(buffer, i * BlockSize);
        ++i;
    }
}

void TCompactionActor::CompressBlobsIfNeeded()
{
    if (!BlobCompressor) {
        return;
    }
    for (auto& rc: RangeCompactionInfos) {
        if (rc.OriginalBlobId || !rc.DataBlobId ||
            rc.ChannelDataKind != EChannelDataKind::Merged)
        {
            continue;
        }
        auto compressed = BlobCompressor->CompressBlobIfNeeded(
            std::get<TGuardedBuffer<TBlockBuffer>>(rc.BlobContent)
                .Get()
                .GetBlocks(),
            rc.DataBlobId.Channel(),
            NKikimr::TErasureType::CrcModeNone,
            false /* calculateChecksums */);
        if (compressed.GetError().GetCode() == S_ALREADY) {
            continue;
        }
        if (HasError(compressed.GetError())) {
            ReportBlobCompressionError(
                FormatError(compressed.GetError()),
                {{"tabletId", TabletId}, {"blobId", ToString(rc.DataBlobId)}});
            rc.CompressionFailed = true;
            continue;
        }
        auto result = compressed.ExtractResult();
        // CompressBlobIfNeeded should normally return valid metadata. The extra
        // validation and fallback to the uncompressed blob are a safety check.
        if (auto error = ValidateCompressionMetadata(
                BlockSize,
                result.Info,
                static_cast<ui32>(result.Content.size()),
                rc.DataBlobId.BlobSize() / BlockSize);
            HasError(error))
        {
            ReportInvalidBlobCompressionMetadata(
                FormatError(error),
                {{"tabletId", TabletId}, {"blobId", ToString(rc.DataBlobId)}});
            rc.CompressionFailed = true;
            continue;
        }
        rc.DataBlobId = TPartialBlobId(
            rc.DataBlobId.Generation(),
            rc.DataBlobId.Step(),
            rc.DataBlobId.Channel(),
            static_cast<ui32>(result.Content.size()),
            rc.DataBlobId.Cookie(),
            rc.DataBlobId.PartId());
        rc.BlobContent = std::move(result.Content);
        rc.CompressionMetadata = std::move(result.Info);
    }
}

void TCompactionActor::WriteBlobs(const TActorContext& ctx)
{
    WriteBlobsStarted = ctx.Now();

    InitBlockDigests();
    CompressBlobsIfNeeded();

    const auto deadline = BlobStorageAsyncRequestTimeout
                              ? ctx.Now() + BlobStorageAsyncRequestTimeout
                              : TInstant::Max();

    for (auto& rc: RangeCompactionInfos) {
        if (!rc.DataBlobId) {
            ++WriteAndPatchBlobRequestsCompleted;
            continue;
        }

        if (rc.OriginalBlobId) {
            MakeDiffs(rc);

            auto request =
                std::make_unique<TEvPartitionCommonPrivate::TEvPatchBlobRequest>(
                    rc.OriginalBlobId,
                    rc.DataBlobId,
                    std::move(rc.Diffs),
                    rc.DiffCount,
                    true,        // async
                    deadline);   // deadline

            if (!RequestInfo->CallContext->LWOrbit.Fork(request->CallContext->LWOrbit)) {
                LWTRACK(
                    ForkFailed,
                    RequestInfo->CallContext->LWOrbit,
                    "TEvPartitionCommonPrivate::TEvPatchBlobRequest",
                    RequestInfo->CallContext->RequestId);
            }

            ForkedWriteAndPatchCallContexts.emplace_back(request->CallContext);

            NCloud::Send(
                ctx,
                Tablet,
                std::move(request));
        } else {
            const bool writeCompressedBlob =
                std::holds_alternative<NProto::TBlobCompressionInfo>(
                    rc.CompressionMetadata);
            std::variant<TGuardedSgList, TString> content;
            if (writeCompressedBlob) {
                content = std::move(std::get<TString>(rc.BlobContent));
            } else {
                content = std::get<TGuardedBuffer<TBlockBuffer>>(rc.BlobContent)
                              .GetGuardedSgList();
            }
            auto request = std::make_unique<
                TEvPartitionCommonPrivate::TEvWriteBlobRequest>(
                rc.DataBlobId,
                std::move(content),
                0,      // blockSizeForChecksums
                true,   // async
                !writeCompressedBlob && !rc.CompressionFailed &&
                    rc.ChannelDataKind == EChannelDataKind::Merged,
                deadline);   // deadline

            if (!RequestInfo->CallContext->LWOrbit.Fork(request->CallContext->LWOrbit)) {
                LWTRACK(
                    ForkFailed,
                    RequestInfo->CallContext->LWOrbit,
                    "TEvPartitionCommonPrivate::TEvWriteBlobRequest",
                    RequestInfo->CallContext->RequestId);
            }
            request->CallContext->RequestId =
                RequestInfo->CallContext->RequestId;

            ForkedWriteAndPatchCallContexts.emplace_back(request->CallContext);

            NCloud::Send(
                ctx,
                Tablet,
                std::move(request));
        }
    }

    SafeToUseOrbit = false;
}

void TCompactionActor::AddBlobs(const TActorContext& ctx)
{
    if (ReadBlobInfosState != EReadBlobInfosState::Done) {
        STORAGE_VERIFY_C(
            ReadBlobInfosState == EReadBlobInfosState::Initial,
            TWellKnownEntityTypes::TABLET,
            TabletId,
            "Invalid read blob infos state: " << ui32(ReadBlobInfosState));

        // Postpone adding blobs until blob infos are read
        ReadBlobInfosState = EReadBlobInfosState::WaitingToAddBlobs;
        return;
    }

    AddBlobsStarted = ctx.Now();

    TVector<TAddMixedBlob> mixedBlobs;
    TVector<TAddMergedBlob> mergedBlobs;
    TVector<TBlobCompactionInfo> mixedBlobCompactionInfos;
    TVector<TBlobCompactionInfo> mergedBlobCompactionInfos;
    TAffectedBlobs affectedBlobs;
    TAffectedBlocks affectedBlocks;

    auto addBlob = [&](const TPartialBlobId& blobId,
                       TBlockRange32 range,
                       TBlockMask skipMask,
                       const TVector<std::optional<ui32>>& blockChecksums,
                       ui32 blobsSkipped,
                       ui32 blocksSkipped,
                       bool hasBlocksWithCommitIdGreaterThanCompactionCommitId,
                       ui32 mixedBlocksSkipped,
                       EChannelDataKind channelDataKind,
                       TBlobCompressionMetadata compressionMetadata)
    {
        while (skipMask.Get(range.End - range.Start)) {
            Y_ABORT_UNLESS(range.End > range.Start);
            // modifying skipMask is crucial since otherwise there would be
            // 2 blobs with the same key in merged index (the key is
            // commitId + blockRange.End)
            skipMask.Reset(range.End - range.Start);
            --range.End;
        }

        auto ensuredBlockChecksums =
            EnsureBlockChecksums(blockChecksums, TabletId);

        if (channelDataKind == EChannelDataKind::Merged) {
            mergedBlobs.emplace_back(
                blobId,
                range,
                skipMask,
                std::move(ensuredBlockChecksums),
                std::move(compressionMetadata));
            mergedBlobCompactionInfos.push_back(
                {blobsSkipped,
                 blocksSkipped,
                 hasBlocksWithCommitIdGreaterThanCompactionCommitId,
                 mixedBlocksSkipped});
        } else if (channelDataKind == EChannelDataKind::Mixed) {
            TVector<ui32> blockIndices(Reserve(range.Size()));
            for (ui32 blockIndex = range.Start; blockIndex <= range.End;
                 ++blockIndex)
            {
                if (!skipMask.Get(blockIndex - range.Start)) {
                    blockIndices.emplace_back(blockIndex);
                }
            }
            mixedBlobs.emplace_back(
                blobId,
                std::move(blockIndices),
                std::move(ensuredBlockChecksums),
                0);   // unknown blob alignment
            mixedBlobCompactionInfos.push_back(
                {blobsSkipped,
                 blocksSkipped,
                 hasBlocksWithCommitIdGreaterThanCompactionCommitId,
                 mixedBlocksSkipped});
        } else {
            LOG_ERROR(
                ctx,
                TBlockStoreComponents::PARTITION,
                "%s unexpected channel data kind %u",
                LogTitle.GetWithTime().c_str(),
                static_cast<int>(channelDataKind));
        }
    };

    for (auto& rc: RangeCompactionInfos) {
        if (rc.DataBlobId) {
            addBlob(
                rc.DataBlobId,
                rc.BlockRange,
                rc.DataBlobSkipMask,
                rc.BlockChecksums,
                rc.BlobsSkippedByCompaction,
                rc.BlocksSkippedByCompaction,
                rc.HasBlocksWithCommitIdGreaterThanCompactionCommitId,
                rc.MixedBlockCountSkippedByCompaction,
                rc.ChannelDataKind,
                std::move(rc.CompressionMetadata));
        }

        if (rc.ZeroBlobId) {
            ui32 blobsSkipped = 0;
            ui32 blocksSkipped = 0;
            bool hasBlocksWithCommitIdGreaterThanCompactionCommitId = false;
            ui32 mixedBlocksSkipped = 0;

            if (!rc.DataBlobId) {
                blobsSkipped = rc.BlobsSkippedByCompaction;
                blocksSkipped = rc.BlocksSkippedByCompaction;
                hasBlocksWithCommitIdGreaterThanCompactionCommitId =
                    rc.HasBlocksWithCommitIdGreaterThanCompactionCommitId;
                mixedBlocksSkipped = rc.MixedBlockCountSkippedByCompaction;
            }

            addBlob(
                rc.ZeroBlobId,
                rc.BlockRange,
                rc.ZeroBlobSkipMask,
                rc.BlockChecksums,
                blobsSkipped,
                blocksSkipped,
                hasBlocksWithCommitIdGreaterThanCompactionCommitId,
                mixedBlocksSkipped,
                rc.ChannelDataKind,
                TNotCompressedBlobMarker{});
        }

        if (rc.DataBlobId && rc.ZeroBlobId) {
            // if both blobs are present, none of them should contain all range
            // blocks
            Y_ABORT_UNLESS(rc.DataBlobSkipMask.Count());
            Y_ABORT_UNLESS(rc.ZeroBlobSkipMask.Count());
        }

        for (auto& [blobId, blob]: rc.AffectedBlobs) {
            if (blob.BlobAlreadyInCleanupQueue) {
                continue;
            }

            STORAGE_VERIFY_C(
                blob.BlockMask.Defined(),
                TWellKnownEntityTypes::TABLET,
                TabletId,
                "unknown block mask for blob " << MakeBlobId(TabletId, blobId));

            auto& blockMask = blob.BlockMask.GetRef();
            // mask overwritten blocks
            for (ui16 blobOffset: blob.Offsets) {
                blockMask.Set(blobOffset);
            }

            auto [blobIt, inserted] =
                affectedBlobs.try_emplace(blobId, std::move(blob));
            if (!inserted) {
                // In AddBlobs transaction we only looking at block masks, so we
                // need to merge them.
                auto& affectedBlob = blobIt->second;
                affectedBlob.BlockMask.GetRef() |= blockMask;
            }
        }

        Sort(rc.AffectedBlocks, [] (const auto& l, const auto& r) {
            // sort by (BlockIndex ASC, CommitId DESC)
            return (l.BlockIndex < r.BlockIndex)
                || (l.BlockIndex == r.BlockIndex && l.CommitId > r.CommitId);
        });

        if (rc.AffectedBlocks.size() > MaxAffectedBlocksPerCompaction) {
            // KIKIMR-6286: preventing heavy transactions
            LOG_WARN(
                ctx,
                TBlockStoreComponents::PARTITION,
                "%s Cropping AffectedBlocks: %lu -> %lu, range: %s",
                LogTitle.GetWithTime().c_str(),
                rc.AffectedBlocks.size(),
                MaxAffectedBlocksPerCompaction,
                DescribeRange(rc.BlockRange).c_str());

            rc.AffectedBlocks.crop(MaxAffectedBlocksPerCompaction);
        }

        affectedBlocks.insert(
            affectedBlocks.end(),
            rc.AffectedBlocks.begin(),
            rc.AffectedBlocks.end());
    }

    auto request = std::make_unique<TEvPartitionPrivate::TEvAddBlobsRequest>(
        RequestInfo->CallContext,
        CommitId,
        std::move(mixedBlobs),
        std::move(mergedBlobs),
        TVector<TAddFreshBlob>(),
        ADD_COMPACTION_RESULT,
        std::move(affectedBlobs),
        std::move(affectedBlocks),
        std::move(mixedBlobCompactionInfos),
        std::move(mergedBlobCompactionInfos));

    SafeToUseOrbit = false;

    NCloud::Send(
        ctx,
        Tablet,
        std::move(request));
}

void TCompactionActor::NotifyCompleted(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    auto request = std::make_unique<TEvPartitionPrivate::TEvCompactionCompleted>(error);

    request->ExecCycles = RequestInfo->GetExecCycles();
    request->TotalCycles = RequestInfo->GetTotalCycles();

    request->CommitId = CommitId;

    {
        auto execTime = CyclesToDurationSafe(ReadExecCycles);
        auto waitTime = CyclesToDurationSafe(ReadWaitCycles);

        SetCounters(
            *request->Stats.MutableSysReadCounters(),
            execTime,
            waitTime,
            ReadRequestsCompleted);
        SetCounters(
            *request->Stats.MutableRealSysReadCounters(),
            execTime,
            waitTime,
            RealReadRequestsCompleted);
    }

    {
        ui64 execCycles = RequestInfo->GetExecCycles();
        ui64 totalCycles = RequestInfo->GetTotalCycles();
        TDuration execTime = CyclesToDurationSafe(execCycles - ReadExecCycles);
        TDuration waitTime;
        if (totalCycles > execCycles + ReadWaitCycles) {
            waitTime = CyclesToDurationSafe(totalCycles - execCycles - ReadWaitCycles);
        }

        ui64 blocksCount = 0;
        ui64 realBlocksCount = 0;
        for (auto& rc: RangeCompactionInfos) {
            const ui32 curBlocksCount =
                rc.DataBlobId
                    ? rc.BlockRange.Size() - rc.DataBlobSkipMask.Count()
                    : 0;
            blocksCount += curBlocksCount;
            realBlocksCount += rc.OriginalBlobId ? rc.DiffCount : curBlocksCount;
        }

        SetCounters(
            *request->Stats.MutableSysWriteCounters(),
            execTime,
            waitTime,
            blocksCount);
        SetCounters(
            *request->Stats.MutableRealSysWriteCounters(),
            execTime,
            waitTime,
            realBlocksCount);
    }

    for (const auto& rc: RangeCompactionInfos) {
        request->AffectedRanges.push_back(ConvertRangeSafe(rc.BlockRange));
    }
    request->AffectedBlockInfos = std::move(AffectedBlockInfos);
    request->CompactionType = CompactionType;

    request->ReadBlobsTime = ReadBlobsTime;
    request->WriteBlobsTime = WriteBlobsTime;
    request->AddBlobsTime = AddBlobsTime;
    request->CompactionTxTime = CompactionTxTime;

    NCloud::Send(ctx, Tablet, std::move(request));
}

bool TCompactionActor::HandleError(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    if (FAILED(error.GetCode())) {
        ReplyAndDie(
            ctx,
            std::make_unique<TEvPartitionPrivate::TEvCompactionResponse>(
                error
            )
        );
        return true;
    }
    return false;
}

void TCompactionActor::ReplyAndDie(
    const TActorContext& ctx,
    std::unique_ptr<TEvPartitionPrivate::TEvCompactionResponse> response)
{
    NotifyCompleted(ctx, response->GetError());

    if (SafeToUseOrbit) {
        LWTRACK(
            ResponseSent_Partition,
            RequestInfo->CallContext->LWOrbit,
            "Compaction",
            RequestInfo->CallContext->RequestId);
    }

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TCompactionActor::HandleReadBlobResponse(
    const TEvPartitionCommonPrivate::TEvReadBlobResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    MaxExecCyclesFromRead = Max(MaxExecCyclesFromRead, msg->ExecCycles);

    if (HandleError(ctx, msg->GetError())) {
        return;
    }

    ui32 batchIndex = ev->Cookie;

    Y_ABORT_UNLESS(batchIndex < BatchRequests.size());
    auto& batch = BatchRequests[batchIndex];
    batch.BlockChecksums = std::move(msg->BlockChecksums);

    RealReadRequestsCompleted += batch.Requests.size();
    ReadRequestsCompleted += batch.Requests.size();
    Y_ABORT_UNLESS(ReadRequestsCompleted <= Requests.size());
    if (ReadRequestsCompleted < Requests.size()) {
        return;
    }

    ReadBlobFinished(ctx);
}

template <typename TEvent>
void TCompactionActor::HandleWriteOrPatchBlobResponse(
    TEvent& ev,
    const TActorContext& ctx)
{
    auto* msg = ev.Get();

    MaxExecCyclesFromWrite = Max(MaxExecCyclesFromWrite, msg->ExecCycles);

    if (HandleError(ctx, msg->GetError())) {
        return;
    }

    ++WriteAndPatchBlobRequestsCompleted;
    Y_ABORT_UNLESS(WriteAndPatchBlobRequestsCompleted <= RangeCompactionInfos.size());
    if (WriteAndPatchBlobRequestsCompleted < RangeCompactionInfos.size()) {
        return;
    }

    RequestInfo->AddExecCycles(MaxExecCyclesFromWrite);

    if (WriteBlobsStarted) {
        WriteBlobsTime = ctx.Now() - WriteBlobsStarted;
    }

    SafeToUseOrbit = true;

    for (auto context: ForkedWriteAndPatchCallContexts) {
        RequestInfo->CallContext->LWOrbit.Join(context->LWOrbit);
    }

    AddBlobs(ctx);
}

void TCompactionActor::HandleWriteBlobResponse(
    const TEvPartitionCommonPrivate::TEvWriteBlobResponse::TPtr& ev,
    const TActorContext& ctx)
{
    HandleWriteOrPatchBlobResponse(*ev, ctx);
}

void TCompactionActor::HandlePatchBlobResponse(
    const TEvPartitionCommonPrivate::TEvPatchBlobResponse::TPtr& ev,
    const TActorContext& ctx)
{
    HandleWriteOrPatchBlobResponse(*ev, ctx);
}

void TCompactionActor::HandleAddBlobsResponse(
    const TEvPartitionPrivate::TEvAddBlobsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    if (AddBlobsStarted) {
        AddBlobsTime = ctx.Now() - AddBlobsStarted;
    }

    SafeToUseOrbit = true;

    if (HandleError(ctx, msg->GetError())) {
        return;
    }

    ReplyAndDie(
        ctx,
        std::make_unique<TEvPartitionPrivate::TEvCompactionResponse>()
    );
}

void TCompactionActor::HandleCompactionReadBlobInfoResponse(
    const TEvPartitionPrivate::TEvCompactionReadBlobInfoResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    if (HandleError(ctx, msg->GetError())) {
        return;
    }

    FillRangeCompactionInfos(
        RangeCompactionInfos,
        BlobsToReadBlobMetas,
        BlobsToReadBlockMasks,
        msg->BlobMetasForBlobs,
        msg->BlockMasksForBlobs);

    ApplyChecksumFixups();

    auto oldState = ReadBlobInfosState;
    ReadBlobInfosState = EReadBlobInfosState::Done;

    switch (oldState) {
        case EReadBlobInfosState::Initial:
            return;
        case EReadBlobInfosState::WaitingToVerifyBlobChecksums:
            ReadBlobFinished(ctx);
            return;
        case EReadBlobInfosState::WaitingToAddBlobs:
            AddBlobs(ctx);
            return;
        default:
            STORAGE_VERIFY_C(
                false,
                TWellKnownEntityTypes::TABLET,
                TabletId,
                "Invalid read blob infos state: " << ui32(ReadBlobInfosState));
    }
}

void TCompactionActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    auto response = std::make_unique<TEvPartitionPrivate::TEvCompactionResponse>(
        MakeError(E_REJECTED, "tablet is shutting down"));

    ReplyAndDie(ctx, std::move(response));
}

STFUNC(TCompactionActor::StateWork)
{
    TRequestScope timer(*RequestInfo);

    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvPartitionCommonPrivate::TEvReadBlobResponse, HandleReadBlobResponse);
        HFunc(
            TEvPartitionCommonPrivate::TEvWriteBlobResponse,
            HandleWriteBlobResponse);
        HFunc(TEvPartitionCommonPrivate::TEvPatchBlobResponse, HandlePatchBlobResponse);
        HFunc(TEvPartitionPrivate::TEvAddBlobsResponse, HandleAddBlobsResponse);
        HFunc(
            TEvPartitionPrivate::TEvCompactionReadBlobInfoResponse,
            HandleCompactionReadBlobInfoResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::PARTITION_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

static constexpr double MaxPercentage = 1'000;
static constexpr TDuration NoThrottleExecTimePerSecond = TDuration::Seconds(1);

ui32 GetPercentage(ui64 numerator, ui64 denominator)
{
    const double p = numerator * 100. / Max(denominator, 1UL);
    return static_cast<ui32>(Min(p, MaxPercentage));
}

ui32 GetExcessPercentage(ui64 numerator, ui64 denominator)
{
    const double p = GetPercentage(numerator, denominator);
    return p < 100 ? 0 : p - 100;
}

ui64 GetDiskBlockCount(const TPartitionState& state)
{
    const ui64 mixedAndMergedBlocks =
        state.GetMixedBlocksCount() + state.GetMergedBlocksCount();
    const ui64 queueBlocks =
        state.GetCleanupQueue().GetQueueUncompressedBlocks();
    Y_DEBUG_ABORT_UNLESS(mixedAndMergedBlocks >= queueBlocks);

    return mixedAndMergedBlocks < queueBlocks
               ? 0
               : mixedAndMergedBlocks - queueBlocks;
}

ui32 GetDiskFillPercentage(const TPartitionState& state)
{
    const ui64 diskSizeInBlocks = state.GetBlocksCount();
    return GetPercentage(GetDiskBlockCount(state), diskSizeInBlocks);
}

TDuration InterpolateCompactionExecTime(
    ui32 throttleBelowFillPercentage,
    ui32 stopThrottlingAboveFillPercentage,
    TDuration minExecTimePerSecond,
    ui32 diskFillPercentage)
{
    Y_DEBUG_ABORT_UNLESS(
        throttleBelowFillPercentage <= stopThrottlingAboveFillPercentage);
    Y_DEBUG_ABORT_UNLESS(minExecTimePerSecond.GetValue() > 0);
    Y_DEBUG_ABORT_UNLESS(minExecTimePerSecond <= NoThrottleExecTimePerSecond);

    if (diskFillPercentage <= throttleBelowFillPercentage) {
        return minExecTimePerSecond;
    }
    if (diskFillPercentage >= stopThrottlingAboveFillPercentage) {
        return NoThrottleExecTimePerSecond;
    }

    // Position of diskFillPercentage within the throttling band, in [0, 1].
    const double t =
        static_cast<double>(diskFillPercentage - throttleBelowFillPercentage) /
        (stopThrottlingAboveFillPercentage - throttleBelowFillPercentage);
    return minExecTimePerSecond +
           (NoThrottleExecTimePerSecond - minExecTimePerSecond) * t;
}

////////////////////////////////////////////////////////////////////////////////

class TCompactionTriggerer
{
private:
    const TStorageConfigPtr Config;
    TPartitionState& State;
    const ui32 MaxBlobsPerRangeInTidyUpMode;

    TRangeStat TopRangeStat;
    TRangeStat TopByBlobCount;
    TRangeStat TopGarbageRangeStat;
    TRangeStat TopByGarbageIgnoringZeroed;
    TRangeStat TopByMixedBlockCount;

public:
    enum class ECompactionTriggerKind
    {
        ByBlobCountPerDisk,
        ByTidyUp,
        ByBlobCountPerRange,
        ByReadStats,
        ByGarbageBlocksPerDisk,
        ByGarbageBlocksPerRange,
        ByIgnoringZeroedPerDisk,
        ByIgnoringZeroedPerRange,
        ByMixedBlockCountPerDisk,
        ByMixedBlockCountPerRange,
    };

    struct TTriggerInfo
    {
        ui64 PerRangeCount; // Blobs count or garbage blocks count.
        ui64 PerRangeThreshold;
        ui64 PerDiskCount; // Blobs count or block percentage.
        ui64 PerDiskThreshold;
        TEvPartitionPrivate::ECompactionMode Mode;
        ECompactionTriggerKind TriggerKind;
        bool ThrottlingAllowed;
        bool FullCompaction;

        TTriggerInfo(
            ui64 perRangeCount,
            ui64 perRangeThreshold,
            ui64 perDiskCount,
            ui64 perDiskThreshold,
            TEvPartitionPrivate::ECompactionMode mode,
            ECompactionTriggerKind triggerKind,
            bool throttlingAllowed,
            bool fullCompaction)
            : PerRangeCount(perRangeCount)
            , PerRangeThreshold(perRangeThreshold)
            , PerDiskCount(perDiskCount)
            , PerDiskThreshold(perDiskThreshold)
            , Mode(mode)
            , TriggerKind(triggerKind)
            , ThrottlingAllowed(throttlingAllowed)
            , FullCompaction(fullCompaction)
        {}
    };

public:
    TCompactionTriggerer(
        const TStorageConfigPtr config,
        TPartitionState& state,
        TInstant now,
        ui32 maxBlobsPerRangeInTidyUpMode)
        : Config(config)
        , State(state)
        , MaxBlobsPerRangeInTidyUpMode(maxBlobsPerRangeInTidyUpMode)
    {
        const auto& cm = State.GetCompactionMap();
        TopRangeStat = cm.GetTop().Stat;
        TopByBlobCount = cm.GetTopByBlobCount().Stat;
        TopGarbageRangeStat = cm.GetTopByGarbageBlockCount().Stat;
        TopByGarbageIgnoringZeroed = cm.GetTopByGarbageIgnoringZeroed().Stat;
        TopByMixedBlockCount = cm.GetTopByMixedBlockCount().Stat;

        auto& scoreHistory = State.GetCompactionScoreHistory();
        if (scoreHistory.LastTs() + Config->GetMaxCompactionDelay() <= now) {
            scoreHistory.Register({
                now,
                {
                    TopRangeStat.CompactionScore.Score,
                    TopGarbageRangeStat.GarbageBlockCount(),
                    TopByGarbageIgnoringZeroed.GarbageIgnoringZeroed(),
                    TopByMixedBlockCount.MixedBlockCount,
                },
            });
        }
    }

    [[nodiscard]] std::optional<TTriggerInfo> TriggerCompactionIfNeeded() const
    {
        std::optional<TTriggerInfo> info;

        info = TriggerRangeCompactionIfNeeded();
        if (info) {
            return info;
        }

        info = TriggerBlobCountCompactionIfNeeded();
        if (info) {
            return info;
        }

        info = TriggerTidyUpCompactionIfNeeded();
        if (info) {
            return info;
        }

        info = TriggerMixedBlocksCountCompactionIfNeeded();
        if (info) {
            return info;
        }

        info = TriggerIgnoringZeroedCompactionIfNeeded();
        if (info) {
            return info;
        }

        return TriggerGarbageCompactionIfNeeded();
    }

private:
    [[nodiscard]] ui64 GetBlockCount() const
    {
        return GetDiskBlockCount(State);
    }

    [[nodiscard]] ui64 GetGarbagePercentage() const
    {
        return GetExcessPercentage(GetBlockCount(), State.GetUsedBlocksCount());
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerRangeCompactionIfNeeded() const
    {
        if (TopRangeStat.CompactionScore.Score <= 0) {
            return std::nullopt;
        }

        ECompactionTriggerKind triggerKind =
            ECompactionTriggerKind::ByBlobCountPerRange;

        switch (TopRangeStat.CompactionScore.Type) {
            case TCompactionScore::EType::BlobCount: {
                triggerKind = ECompactionTriggerKind::ByBlobCountPerRange;
                break;
            }
            case TCompactionScore::EType::Read: {
                triggerKind = ECompactionTriggerKind::ByReadStats;
                break;
            }
        }

        bool throttlingAllowed = TopRangeStat.CompactionScore.Score <
                                 Config->GetCompactionScoreLimitForThrottling();

        // Compaction by blob count takes priority over compaction by garbage.
        // As a result, it may happen that we constantly compact by blob count
        // while garbage accumulates on disk. To avoid that, we fall back to
        // full compaction when the garbage level is also high.
        bool fullCompaction =
            GetGarbagePercentage() >= Config->GetCompactionGarbageThreshold();

        return TTriggerInfo(
            TopRangeStat.BlobCount,
            State.GetMaxBlobsPerRange(),
            State.GetTotalBlobsCount(),
            State.GetMaxBlobsPerDisk(),
            TEvPartitionPrivate::RangeCompaction,
            triggerKind,
            throttlingAllowed,
            fullCompaction);
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerBlobCountCompactionIfNeeded() const
    {
        if (TopByBlobCount.BlobCount < 2) {
            return std::nullopt;
        }

        const ui64 blobCount = State.GetTotalBlobsCount();
        const ui32 maxBlobsPerDisk = State.GetMaxBlobsPerDisk();
        if (!maxBlobsPerDisk ||
            blobCount <= maxBlobsPerDisk + State.GetCleanupQueue().GetCount())
        {
            return std::nullopt;
        }

        const bool throttlingAllowed =
            TopByBlobCount.CompactionScore.Score <
            Config->GetCompactionScoreLimitForThrottling();

        const bool fullCompaction =
            GetGarbagePercentage() >= Config->GetCompactionGarbageThreshold();

        return TTriggerInfo(
            TopByBlobCount.BlobCount,
            State.GetMaxBlobsPerRange(),
            blobCount,
            maxBlobsPerDisk,
            TEvPartitionPrivate::BlobCountCompaction,
            ECompactionTriggerKind::ByBlobCountPerDisk,
            throttlingAllowed,
            fullCompaction);
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerTidyUpCompactionIfNeeded() const
    {
        if (!MaxBlobsPerRangeInTidyUpMode ||
            TopByBlobCount.BlobCount < 2 ||
            TopByBlobCount.BlobCount <= MaxBlobsPerRangeInTidyUpMode)
        {
            return std::nullopt;
        }

        const bool throttlingAllowed =
            TopByBlobCount.CompactionScore.Score <
            Config->GetCompactionScoreLimitForThrottling();

        const bool fullCompaction =
            GetGarbagePercentage() >= Config->GetCompactionGarbageThreshold();

        return TTriggerInfo(
            TopByBlobCount.BlobCount,
            State.GetMaxBlobsPerRange(),
            State.GetTotalBlobsCount(),
            State.GetMaxBlobsPerDisk(),
            TEvPartitionPrivate::BlobCountCompaction,
            ECompactionTriggerKind::ByTidyUp,
            throttlingAllowed,
            fullCompaction);
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerGarbageCompactionIfNeeded() const
    {
        return TriggerGarbageOrIgnoringZeroedCompactionIfNeeded(false);
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerIgnoringZeroedCompactionIfNeeded() const
    {
        return TriggerGarbageOrIgnoringZeroedCompactionIfNeeded(true);
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerGarbageOrIgnoringZeroedCompactionIfNeeded(
        bool isIgnoringZeroedCompaction) const
    {
        if (!Config->GetV1GarbageCompactionEnabled()) {
            return std::nullopt;
        }

        if (isIgnoringZeroedCompaction &&
            !Config->GetIgnoringZeroedCompactionEnabled())
        {
            return std::nullopt;
        }

        if (!State.GetCheckpoints().IsEmpty()) {
            // Should not compact. Compaction produces more garbage, but garbage
            // is not collected while a checkpoint exists, and we don't want the
            // disk to accumulate too much garbage.
            return std::nullopt;
        }

        {
            // Nothing to compact if there are no blobs in the range.
            // Nothing to compact if there is only one blob in the range and it
            // is not zeroed.
            const auto& rangeStat = isIgnoringZeroedCompaction
                                        ? TopByGarbageIgnoringZeroed
                                        : TopGarbageRangeStat;

            const bool isZeroedRange =
                rangeStat.BlockCount && !rangeStat.UsedBlockCount;

            if (rangeStat.Compacted ||
                rangeStat.BlobCount < 2 && !isZeroedRange)
            {
                return std::nullopt;
            }
        }

        ui64 diskGarbage = 0;
        ui64 rangeGarbage = 0;

        if (isIgnoringZeroedCompaction) {
            diskGarbage = GetExcessPercentage(
                GetBlockCount(),
                State.GetUsedBlocksIgnoringZeroed());
            rangeGarbage = GetExcessPercentage(
                TopByGarbageIgnoringZeroed.BlockCount,
                TopByGarbageIgnoringZeroed.UsedBlocksIgnoringZeroed());
        } else {
            diskGarbage = GetGarbagePercentage();
            rangeGarbage = GetExcessPercentage(
                TopGarbageRangeStat.BlockCount,
                TopGarbageRangeStat.UsedBlockCount);
        }

        const bool diskGarbageBelowThreshold =
            diskGarbage < Config->GetCompactionGarbageThreshold();

        ECompactionTriggerKind triggerKind =
            isIgnoringZeroedCompaction
                ? ECompactionTriggerKind::ByIgnoringZeroedPerRange
                : ECompactionTriggerKind::ByGarbageBlocksPerRange;

        if (rangeGarbage < Config->GetCompactionRangeGarbageThreshold()) {
            // Not enough garbage in this range.
            if (diskGarbageBelowThreshold) {
                // And not enough garbage on the whole disk, no need to compact.
                return std::nullopt;
            }

            if (rangeGarbage < Config->GetCompactionGarbageThreshold()) {
                // Really not enough garbage in this range.
                return std::nullopt;
            }

            triggerKind = isIgnoringZeroedCompaction
                              ? ECompactionTriggerKind::ByIgnoringZeroedPerDisk
                              : ECompactionTriggerKind::ByGarbageBlocksPerDisk;
        }

        return TTriggerInfo(
            rangeGarbage,
            Config->GetCompactionRangeGarbageThreshold(),
            diskGarbage,
            Config->GetCompactionGarbageThreshold(),
            isIgnoringZeroedCompaction
                ? TEvPartitionPrivate::IgnoringZeroedCompaction
                : TEvPartitionPrivate::GarbageCompaction,
            triggerKind,
            true /* throttlingAllowed */,
            true /* fullCompaction */);
    }

    [[nodiscard]] std::optional<TTriggerInfo>
    TriggerMixedBlocksCountCompactionIfNeeded() const
    {
        if (!State.GetCompactionMap().IsMixedBlocksCountCompactionEnabled()) {
            return std::nullopt;
        }

        const auto mediaKind = State.GetConfig().GetStorageMediaKind();
        const bool isSSD = mediaKind == NCloud::NProto::STORAGE_MEDIA_SSD;

        ui64 threshold =
            isSSD ? Config->GetMixedBytesCountCompactionThresholdSSD()
                  : Config->GetMixedBytesCountCompactionThresholdHDD();

        if (!threshold) {
            threshold = GetWriteBlobThreshold(*Config, mediaKind);
        }

        const auto& rangeStat = TopByMixedBlockCount;

        if (!rangeStat.BlobCount) {
            return std::nullopt;
        }

        const ui64 rangeMixedBytesCount =
            static_cast<ui64>(rangeStat.MixedBlockCount) * State.GetBlockSize();
        const bool rangeMixedBlockCountOverThreshold =
            rangeMixedBytesCount >= threshold;

        const ui32 mixedBlocksPercentage =
            State.GetMixedBlocksCompactionPercentage(*Config);

        const ui64 mixedBlocksPercentageThreshold =
            isSSD ? Config->GetMixedBlocksCompactionThresholdPercentageSSD()
                  : Config->GetMixedBlocksCompactionThresholdPercentageHDD();

        const bool mixedBlocksPercentageOverThreshold =
            mixedBlocksPercentageThreshold > 0 &&
            mixedBlocksPercentage >= mixedBlocksPercentageThreshold;

        if (!rangeMixedBlockCountOverThreshold &&
            !mixedBlocksPercentageOverThreshold)
        {
            return std::nullopt;
        }

        const auto triggerKind =
            rangeMixedBlockCountOverThreshold
                ? ECompactionTriggerKind::ByMixedBlockCountPerRange
                : ECompactionTriggerKind::ByMixedBlockCountPerDisk;

        // Use full compaction to include all mixed blocks in the range so they
        // can be written to the merged channel. Skipping mixed blocks can cause
        // a compaction livelock, repeatedly compacting the same blobs.
        return TTriggerInfo(
            rangeMixedBytesCount,
            threshold,
            mixedBlocksPercentage,
            mixedBlocksPercentageThreshold,
            TEvPartitionPrivate::MixedBlocksCountCompaction,
            triggerKind,
            true /* throttlingAllowed */,
            true /* fullCompaction */);
    }
};

void FillBlobsInfo(
    TPartitionDatabase& db,
    TTxPartition::TCompaction& args,
    bool& ready,
    ui64 tabletId)
{
    auto blobsToReadBlockMasks = TVector<TPartialBlobId>(
        args.BlobsToReadBlockMasks.begin(),
        args.BlobsToReadBlockMasks.end());
    auto blobsToReadBlobMetas = TVector<TPartialBlobId>(
        args.BlobsToReadBlobMetas.begin(),
        args.BlobsToReadBlobMetas.end());

    auto blobsToOutputIndices = DeduplicateBlobInfos(
        tabletId,
        blobsToReadBlockMasks,
        blobsToReadBlobMetas);

    TVector<TBlockMask> blockMasks(args.BlobsToReadBlockMasks.size());
    TVector<NProto::TBlobMeta> blobMetas(args.BlobsToReadBlobMetas.size());
    if (!ReadBlobsInfo(
            db,
            blobsToOutputIndices,
            tabletId,
            blockMasks,
            blobMetas))
    {
        ready = false;
        return;
    }

    if (ready) {
        FillRangeCompactionInfos(
            args.RangeCompactions,
            blobsToReadBlobMetas,
            blobsToReadBlockMasks,
            blobMetas,
            blockMasks);
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void IncrementCompactionCounterByTriggerKind(
    TPartitionDiskCountersPtr& partCounters,
    TCompactionTriggerer::ECompactionTriggerKind triggerKind)
{
    switch (triggerKind) {
        case TCompactionTriggerer::ECompactionTriggerKind::ByBlobCountPerDisk:
            partCounters->Cumulative.CompactionByBlobCountPerDisk.Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::ByTidyUp:
            partCounters->Cumulative.CompactionByTidyUp.Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::ByBlobCountPerRange:
            partCounters->Cumulative.CompactionByBlobCountPerRange.Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::ByReadStats:
            partCounters->Cumulative.CompactionByReadStats.Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::
            ByGarbageBlocksPerDisk:
            partCounters->Cumulative.CompactionByGarbageBlocksPerDisk.Increment(
                1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::
            ByGarbageBlocksPerRange:
            partCounters->Cumulative.CompactionByGarbageBlocksPerRange
                .Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::
            ByIgnoringZeroedPerDisk:
            partCounters->Cumulative.CompactionByIgnoringZeroedPerDisk
                .Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::
            ByIgnoringZeroedPerRange:
            partCounters->Cumulative.CompactionByIgnoringZeroedPerRange
                .Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::
            ByMixedBlockCountPerDisk:
            partCounters->Cumulative.CompactionByMixedBlockCountPerDisk
                .Increment(1);
            break;
        case TCompactionTriggerer::ECompactionTriggerKind::
            ByMixedBlockCountPerRange:
            partCounters->Cumulative.CompactionByMixedBlockCountPerRange
                .Increment(1);
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::ChangeRangeCountPerRunIfNeeded(
    ui64 rangeRealCount,
    ui64 rangeThreshold,
    ui64 diskRealCount,
    ui64 diskThreshold,
    const TActorContext& ctx)
{
    const ui32 countPerRunIncreasingThreshold =
        Config->GetCompactionCountPerRunIncreasingThreshold();
    const ui32 countPerRunDecreasingThreshold =
        Config->GetCompactionCountPerRunDecreasingThreshold();

    ui32 thresholdPercentage = 0;

    if (rangeThreshold && rangeRealCount > rangeThreshold) {
        thresholdPercentage =
            GetExcessPercentage(rangeRealCount, rangeThreshold);
    }

    if (diskThreshold && diskRealCount > diskThreshold) {
        thresholdPercentage =
            Max(thresholdPercentage,
                GetExcessPercentage(diskRealCount, diskThreshold));
    }

    const ui32 compactionRangeCountPerRun =
        State->GetCompactionRangeCountPerRun();

    if (thresholdPercentage > countPerRunIncreasingThreshold &&
        compactionRangeCountPerRun < Config->GetMaxCompactionRangeCountPerRun())
    {
        State->IncrementCompactionRangeCountPerRun();
        State->SetLastCompactionRangeCountPerRunTime(ctx.Now());
    } else if (
        thresholdPercentage < countPerRunDecreasingThreshold &&
        compactionRangeCountPerRun > 1)
    {
        State->DecrementCompactionRangeCountPerRun();
        State->SetLastCompactionRangeCountPerRunTime(ctx.Now());
    }
}

////////////////////////////////////////////////////////////////////////////////

TDuration TPartitionActor::ComputeGarbageCompactionExecTime(
    const TActorContext& ctx,
    bool throttlingAllowed)
{
    // Fall back to the static budget unless the dynamic config is valid.
    TDuration execTimePerSecond = Config->GetMaxCompactionExecTimePerSecond();

    if (IsGarbageCompactionThrottlingMisconfigured) {
        return execTimePerSecond;
    }

    const ui32 throttleBelowFillPercentage =
        Config->GetThrottleGarbageCompactionBelowFillPercentage();
    const ui32 stopThrottlingAboveFillPercentage =
        Config->GetStopGarbageCompactionThrottlingAboveFillPercentage();
    const TDuration minExecTimePerSecond =
        Config->GetMinGarbageCompactionExecTimePerSecond();

    TString configError;
    if (throttleBelowFillPercentage > stopThrottlingAboveFillPercentage) {
        configError =
            "ThrottleGarbageCompactionBelowFillPercentage > "
            "StopGarbageCompactionThrottlingAboveFillPercentage";
    } else if (stopThrottlingAboveFillPercentage > MaxPercentage) {
        configError =
            TStringBuilder()
            << "StopGarbageCompactionThrottlingAboveFillPercentage is greater "
               "than "
            << MaxPercentage;
    } else if (minExecTimePerSecond.GetValue() == 0) {
        configError = "MinGarbageCompactionExecTimePerSecond is zero";
    } else if (minExecTimePerSecond > NoThrottleExecTimePerSecond) {
        configError =
            "MinGarbageCompactionExecTimePerSecond exceeds one second";
    } else if (Config->GetIgnoringZeroedCompactionEnabled()) {
        configError =
            "Ignoring zeroed compaction and dynamic garbage compaction are "
            "enabled simultaneously";
    }

    if (configError) {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Invalid garbage compaction throttling config: %s",
            LogTitle.GetWithTime().c_str(),
            configError.c_str());
        IsGarbageCompactionThrottlingMisconfigured = true;
    } else {
        execTimePerSecond = InterpolateCompactionExecTime(
            throttleBelowFillPercentage,
            stopThrottlingAboveFillPercentage,
            minExecTimePerSecond,
            GetDiskFillPercentage(*State));
    }

    PartCounters->Simple.GarbageCompactionExecTimePerSecondLimit.Set(
        throttlingAllowed ? execTimePerSecond.MilliSeconds() : 0);

    return execTimePerSecond;
}

////////////////////////////////////////////////////////////////////////////////

ui32 TPartitionActor::GetMaxBlobsPerRangeInTidyUpMode() const
{
    if (!ShouldUseTidyUpThresholds()) {
        return 0;
    }

    const bool isSSD = State->GetConfig().GetStorageMediaKind() ==
                       NCloud::NProto::STORAGE_MEDIA_SSD;
    return Max(
        1u,
        isSSD ? Config->GetSSDMaxBlobsPerRangeInTidyUpMode()
              : Config->GetHDDMaxBlobsPerRangeInTidyUpMode());
}

void TPartitionActor::EnqueueCompactionIfNeeded(const TActorContext& ctx)
{
    // Sending compaction request in non-work state can lead to rejection, which
    // means that subsequent calls of this function will be ignored.
    if (CurrentState != STATE_WORK) {
        return;
    }

    if (CompactionMapLoadState) {
        return;
    }

    if (State->GetCompactionState(ECompactionType::Tablet).Status !=
        EOperationStatus::Idle)
    {
        // already enqueued
        return;
    }

    if (!State->IsCompactionAllowed()) {
        return;
    }

    auto now = ctx.Now();
    TCompactionTriggerer triggerer(
        Config, *State, now, GetMaxBlobsPerRangeInTidyUpMode());

    auto info = triggerer.TriggerCompactionIfNeeded();
    if (!info) {
        // No need to compact.
        ReportNothingToCompact();
        return;
    }

    IncrementCompactionCounterByTriggerKind(PartCounters, info->TriggerKind);

    State->GetCompactionState(ECompactionType::Tablet)
        .SetStatus(EOperationStatus::Enqueued, ctx.Now());

    if (Config->GetCompactionCountPerRunIncreasingThreshold() &&
        Config->GetCompactionCountPerRunDecreasingThreshold() &&
        now - State->GetLastCompactionRangeCountPerRunTime() >
            Config->GetCompactionCountPerRunChangingPeriod())
    {
        ChangeRangeCountPerRunIfNeeded(
            info->PerRangeCount,
            info->PerRangeThreshold,
            info->PerDiskCount,
            info->PerDiskThreshold,
            ctx);
    }

    auto request = std::make_unique<TEvPartitionPrivate::TEvCompactionRequest>(
        MakeIntrusive<TCallContext>(CreateRequestId()),
        info->Mode);

    if (info->FullCompaction) {
        request->CompactionOptions.set(ToBit(ECompactionOption::Full));
    }
    if (info->Mode == TEvPartitionPrivate::MixedBlocksCountCompaction) {
        // Force writes to the merged channel to avoid a compaction livelock.
        request->CompactionOptions.set(
            ToBit(ECompactionOption::ForceMixedBlocksCountCompaction));
    }

    auto maxCompactionExecTimePerSecond =
        Config->GetMaxCompactionExecTimePerSecond();

    if (Config->GetIgnoringZeroedCompactionEnabled() &&
        info->Mode == TEvPartitionPrivate::GarbageCompaction &&
        Config->GetMaxCompactionExecTimePerSecondForZeroed())
    {
        maxCompactionExecTimePerSecond =
            Config->GetMaxCompactionExecTimePerSecondForZeroed();

        // Throttling for ignoring zeroed compaction should be at least as much
        // as for garbage compaction.
        if (Config->GetMaxCompactionExecTimePerSecond()) {
            maxCompactionExecTimePerSecond = std::min(
                Config->GetMaxCompactionExecTimePerSecond(),
                Config->GetMaxCompactionExecTimePerSecondForZeroed());
        }
    }

    if (IsDynamicGarbageCompactionThrottlingEnabled() &&
        info->Mode == TEvPartitionPrivate::GarbageCompaction)
    {
        maxCompactionExecTimePerSecond =
            ComputeGarbageCompactionExecTime(ctx, info->ThrottlingAllowed);
    }

    if (info->ThrottlingAllowed) {
        State->SetCompactionDelay(CalculateBackgroundOpThrottleDelay(
            State->GetCompactionExecTimeForLastSecond(ctx.Now()),
            maxCompactionExecTimePerSecond,
            Config->GetMinCompactionDelay(),
            Config->GetMaxCompactionDelay()));
    } else {
        State->SetCompactionDelay({});
    }

    if (State->GetCompactionDelay()) {
        ctx.Schedule(State->GetCompactionDelay(), request.release());
    } else {
        NCloud::Send(ctx, SelfId(), std::move(request));
    }
}

void TPartitionActor::HandleCompaction(
    const TEvPartitionPrivate::TEvCompactionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);

    TRequestScope timer(*requestInfo);

    LWTRACK(
        BackgroundTaskStarted_Partition,
        requestInfo->CallContext->LWOrbit,
        "Compaction",
        static_cast<ui32>(PartitionConfig.GetStorageMediaKind()),
        requestInfo->CallContext->RequestId,
        PartitionConfig.GetDiskId());

    auto replyError = [=] (
        const TActorContext& ctx,
        TRequestInfo& requestInfo,
        ui32 errorCode,
        TString errorReason)
    {
        auto response = std::make_unique<TEvPartitionPrivate::TEvCompactionResponse>(
            MakeError(errorCode, std::move(errorReason)));

        LWTRACK(
            ResponseSent_Partition,
            requestInfo.CallContext->LWOrbit,
            "Compaction",
            requestInfo.CallContext->RequestId);

        NCloud::Reply(ctx, requestInfo, std::move(response));
    };

    const auto compactionType =
        msg->CompactionOptions.test(ToBit(ECompactionOption::Forced)) ?
        ECompactionType::Forced:
        ECompactionType::Tablet;

    if (State->GetCompactionState(compactionType).Status ==
        EOperationStatus::Started)
    {
        replyError(ctx, *requestInfo, E_TRY_AGAIN, "compaction already started");
        return;
    }

    if (!State->IsCompactionAllowed()) {
        State->GetCompactionState(compactionType).SetStatus(
            EOperationStatus::Idle, ctx.Now());

        replyError(ctx, *requestInfo, E_BS_OUT_OF_SPACE, "all channels readonly");
        return;
    }

    TVector<TCompactionCounter> tops;

    const bool batchCompactionEnabledForCloud =
        Config->IsBatchCompactionFeatureEnabled(
            PartitionConfig.GetCloudId(),
            PartitionConfig.GetFolderId(),
            PartitionConfig.GetDiskId());
    const bool batchCompactionEnabled =
        Config->GetBatchCompactionEnabled() || batchCompactionEnabledForCloud;

    const auto& cm = State->GetCompactionMap();

    if (!msg->RangeBlockIndices.empty()) {
        for (const ui32 blockIndex: msg->RangeBlockIndices) {
            const ui32 startIndex = cm.GetRangeStart(blockIndex);
            auto range = cm.Get(startIndex);
            if (range.BlobCount > 0) {
                tops.emplace_back(startIndex, std::move(range));
            }
        }
        State->OnNewCompactionRange(msg->RangeBlockIndices.size());
    } else if (msg->Mode == TEvPartitionPrivate::BlobCountCompaction) {
        if (batchCompactionEnabled &&
            State->GetCompactionRangeCountPerRun() > 1)
        {
            tops = cm.GetTopByBlobCount(State->GetCompactionRangeCountPerRun());
        } else {
            tops.push_back(cm.GetTopByBlobCount());
        }
    } else if (msg->Mode == TEvPartitionPrivate::GarbageCompaction) {
        if (batchCompactionEnabled &&
            Config->GetGarbageCompactionRangeCountPerRun() > 1)
        {
            tops = cm.GetTopByGarbageBlockCount(
                Config->GetGarbageCompactionRangeCountPerRun());
        } else {
            const auto& top = cm.GetTopByGarbageBlockCount();
            tops.push_back({top.BlockIndex, top.Stat});
        }
    } else if (msg->Mode == TEvPartitionPrivate::IgnoringZeroedCompaction) {
        if (batchCompactionEnabled &&
            Config->GetGarbageCompactionRangeCountPerRun() > 1)
        {
            tops = cm.GetTopByGarbageIgnoringZeroed(
                Config->GetGarbageCompactionRangeCountPerRun());
        } else {
            const auto& top = cm.GetTopByGarbageIgnoringZeroed();
            tops.push_back({top.BlockIndex, top.Stat});
        }
    } else if (msg->Mode == TEvPartitionPrivate::MixedBlocksCountCompaction) {
        if (batchCompactionEnabled &&
            Config->GetMixedBlocksCountCompactionRangeCountPerRun() > 1)
        {
            tops = cm.GetTopByMixedBlockCount(
                Config->GetMixedBlocksCountCompactionRangeCountPerRun());
        } else {
            const auto& top = cm.GetTopByMixedBlockCount();
            tops.push_back({top.BlockIndex, top.Stat});
        }
    } else {
        tops = cm.GetTopsFromGroups(
            batchCompactionEnabled ? State->GetCompactionRangeCountPerRun()
                                   : 1);
    }

    if (tops.empty() || !tops.front().Stat.BlobCount) {
        State->GetCompactionState(compactionType)
            .SetStatus(EOperationStatus::Idle, ctx.Now());

        replyError(ctx, *requestInfo, S_ALREADY, "nothing to compact");
        return;
    }

    ui64 commitId = State->GenerateCommitId();
    if (commitId == InvalidCommitId) {
        requestInfo->CancelRequest(ctx);
        RebootPartitionOnCommitIdOverflow(ctx, "Compaction");
        return;
    }

    TVector<std::pair<ui32, TBlockRange32>> ranges(Reserve(tops.size()));
    for (const auto& x: tops) {
        const ui32 rangeIdx = cm.GetRangeIndex(x.BlockIndex);

        const auto blockRange = TBlockRange32::MakeClosedIntervalWithLimit(
            x.BlockIndex,
            static_cast<ui64>(x.BlockIndex) + cm.GetRangeSize() - 1,
            State->GetBlocksCount() - 1);

        LOG_DEBUG(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Start %s compaction @%lu (range: %s, blobs: %u, blocks: %u"
            ", reads: %u, blobsread: %u, blocksread: %u, score: %f)",
            LogTitle.GetWithTime().c_str(),
            compactionType == ECompactionType::Forced ? "forced" : "tablet",
            commitId,
            DescribeRange(blockRange).c_str(),
            x.Stat.BlobCount,
            x.Stat.BlockCount,
            x.Stat.ReadRequestCount,
            x.Stat.ReadRequestBlobCount,
            x.Stat.ReadRequestBlockCount,
            x.Stat.CompactionScore.Score);

        ranges.emplace_back(rangeIdx, blockRange);
    }

    State->GetCompactionState(compactionType)
        .SetStatus(EOperationStatus::Started, ctx.Now());

    State->AccessCommitQueue()->AcquireBarrier(commitId);
    State->GetCleanupQueue().AcquireBarrier(commitId);
    State->GetGarbageQueue().AcquireBarrier(commitId);

    AddTransaction<TEvPartitionPrivate::TCompactionMethod>(*requestInfo);

    const bool splitCompactionTxEnabled =
        Config->GetSplitCompactionTxEnabled() ||
        Config->IsSplitCompactionTxFeatureEnabled(
            PartitionConfig.GetCloudId(),
            PartitionConfig.GetFolderId(),
            PartitionConfig.GetDiskId());

    if (auto* filter = State->AccessMixedBlocksFilter()) {
        TVector<ui32> rangeIndices;
        for (auto& range: ranges) {
            rangeIndices.push_back(range.first);
        }
        filter->CompactionStarted(std::move(rangeIndices), commitId);
    }

    auto tx = CreateTx<TCompaction>(
        requestInfo,
        commitId,
        msg->CompactionOptions,
        splitCompactionTxEnabled,
        std::move(ranges),
        ctx.Now());

    // Wait for all previous commits to complete before starting the new
    // compaction.
    SharedState->WaitCommit(ctx, std::move(tx), commitId);
}

void TPartitionActor::ProcessCommitQueue(const TActorContext& ctx)
{
    SharedState->ProcessCommitQueue(ctx);
}

void TPartitionActor::HandleCompactionCompleted(
    const TEvPartitionPrivate::TEvCompactionCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    ui64 commitId = msg->CommitId;
    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Complete compaction @%lu",
        LogTitle.GetWithTime().c_str(),
        commitId);

    if (HasError(msg->GetError())) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Compaction @%lu failed: %s",
            LogTitle.GetWithTime().c_str(),
            commitId,
            FormatError(msg->GetError()).c_str());
    }

    if (auto* filter = State->AccessMixedBlocksFilter()) {
        if (HasError(msg->GetError())) {
            filter->CompactionFailed();
        } else {
            filter->CompactionFinished();
        }
    }

    if (auto* compactionStatsTracker = State->AccessCompactionStatsTracker()) {
        if (HasError(msg->GetError())) {
            compactionStatsTracker->AbortCompaction();
        }
    }

    UpdateStats(msg->Stats);

    State->AccessCommitQueue()->ReleaseBarrier(commitId);
    State->GetCleanupQueue().ReleaseBarrier(commitId);
    State->GetGarbageQueue().ReleaseBarrier(commitId);

    const auto compactionStartedTs =
        State->GetCompactionState(msg->CompactionType).Timestamp;
    State->GetCompactionState(msg->CompactionType)
        .SetStatus(EOperationStatus::Idle, ctx.Now());

    Actors.Erase(ev->Sender);

    const auto d = CyclesToDurationSafe(msg->TotalCycles);
    ui32 blocks = msg->Stats.GetSysReadCounters().GetBlocksCount()
        + msg->Stats.GetSysWriteCounters().GetBlocksCount();
    PartCounters->RequestCounters.Compaction.AddRequest(
        d.MicroSeconds(),
        blocks * State->GetBlockSize());

    PartCounters->Cumulative.CompactionReadBlobsTime.Increment(
        msg->ReadBlobsTime.MicroSeconds());
    PartCounters->Cumulative.CompactionWriteBlobsTime.Increment(
        msg->WriteBlobsTime.MicroSeconds());
    PartCounters->Cumulative.CompactionAddBlobsTime.Increment(
        msg->AddBlobsTime.MicroSeconds());
    PartCounters->Cumulative.CompactionTxTime.Increment(
        msg->CompactionTxTime.MicroSeconds());

    PartCounters->Cumulative.CompactionExecutionTime.Increment(
        CyclesToDurationSafe(msg->ExecCycles).MicroSeconds());

    if (compactionStartedTs.MicroSeconds()) {
        const auto totalTime = ctx.Now() - compactionStartedTs;
        PartCounters->Cumulative.CompactionTotalTime.Increment(
            totalTime.MicroSeconds());
    }
    State->SetLastCompactionExecTime(d, ctx.Now());

    const auto ts = ctx.Now() - d;

    {
        IProfileLog::TSysReadWriteRequest request;
        request.RequestType = ESysRequestType::Compaction;
        request.Duration = d;
        request.Ranges = std::move(msg->AffectedRanges);

        IProfileLog::TRecord record;
        record.DiskId = State->GetConfig().GetDiskId();
        record.Ts = ts;
        record.Request = std::move(request);

        ProfileLog->Write(std::move(record));
    }

    if (msg->AffectedBlockInfos) {
        IProfileLog::TSysReadWriteRequestBlockInfos request;
        request.RequestType = ESysRequestType::Compaction;
        request.BlockInfos = std::move(msg->AffectedBlockInfos);
        request.CommitId = commitId;

        IProfileLog::TRecord record;
        record.DiskId = State->GetConfig().GetDiskId();
        record.Ts = ts;
        record.Request = std::move(request);

        ProfileLog->Write(std::move(record));
    }

    EnqueueCompactionIfNeeded(ctx);
    EnqueueCleanupIfNeeded(ctx);
    ProcessTidyUp(ctx);
    ProcessCommitQueue(ctx);
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareCompaction(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TCompaction& args)
{
    TRequestScope timer(*args.RequestInfo);
    TPartitionDatabase db(tx.DB);

    if (auto* compactionStatsTracker = State->AccessCompactionStatsTracker()) {
        TVector<ui32> rangeIndices;
        for (auto& range: args.RangeCompactions) {
            rangeIndices.push_back(range.RangeIdx);
        }

        compactionStatsTracker->StartCompaction(
            args.CommitId,
            std::move(rangeIndices));
        compactionStatsTracker->ResetCompaction();
    }

    const bool incrementalCompactionEnabled =
        Config->GetIncrementalCompactionEnabled() ||
        Config->IsIncrementalCompactionFeatureEnabled(
            PartitionConfig.GetCloudId(),
            PartitionConfig.GetFolderId(),
            PartitionConfig.GetDiskId());
    const bool fullCompaction =
        args.CompactionOptions.test(ToBit(ECompactionOption::Full)) ||
        (ShouldUseTidyUpThresholds() &&
         Config->GetUseFullCompactionInTidyUpMode());
    const ui32 maxSkippedBlobs =
        (!incrementalCompactionEnabled || fullCompaction) ? 0
        : PartitionConfig.GetStorageMediaKind() ==
                NCloud::NProto::STORAGE_MEDIA_SSD
            ? Config->GetMaxSkippedBlobsDuringCompaction()
            : Config->GetMaxSkippedBlobsDuringCompactionHDD();

    bool ready = true;

    for (auto& rangeCompaction: args.RangeCompactions) {
        PrepareRangeCompaction(
            *Config,
            maxSkippedBlobs,
            args.CommitId,
            TabletID(),
            IsReadBlockMaskOnCompactionOptimizationEnabled(),
            IsUseRecreatedBlobMetasOnCleanupEnabled(),
            ready,
            db,
            *State,
            rangeCompaction,
            args.BlobsToReadBlockMasks,
            args.BlobsToReadBlobMetas,
            args.BlobId2CompressionMetadata);

        LOG_DEBUG(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Dropping last %u blobs, %u blocks, remaining blobs: %u",
            LogTitle.GetWithTime().c_str(),
            rangeCompaction.BlobsSkipped,
            rangeCompaction.BlocksSkipped,
            rangeCompaction.AffectedBlobs.size());
    }

    if (args.SplitCompactionTxEnabled) {
        // BlockMask / BlobMeta are read in a separate TX issued by
        // TCompactionActor.
        return ready;
    }

    State->IncrementBlockMaskReadDuringCompaction(
        args.BlobsToReadBlockMasks.size());

    FillBlobsInfo(db, args, ready, TabletID());

    return ready;
}

void TPartitionActor::ExecuteCompaction(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TCompaction& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);
}

void TPartitionActor::CompleteCompaction(
    const TActorContext& ctx,
    TTxPartition::TCompaction& args)
{
    TRequestScope timer(*args.RequestInfo);

    for (auto& rangeCompaction: args.RangeCompactions) {
        State->IncrementBlobsProcessedDuringCompaction(
            rangeCompaction.AffectedBlobs.size());
    }

    const auto compactionTxTime = ctx.Now() - args.TxStarted;

    RemoveTransaction(*args.RequestInfo);

    for (auto& rangeCompaction: args.RangeCompactions) {
        State->RaiseRangeTemperature(rangeCompaction.RangeIdx);
    }

    const bool blobPatchingEnabledForCloud =
        Config->IsBlobPatchingFeatureEnabled(
            PartitionConfig.GetCloudId(),
            PartitionConfig.GetFolderId(),
            PartitionConfig.GetDiskId());
    const bool blobPatchingEnabled =
        Config->GetBlobPatchingEnabled() || blobPatchingEnabledForCloud;

    TVector<TRangeCompactionInfo> rangeCompactionInfos;
    TVector<TCompactionActor::TRequest> requests;

    const bool forceToMerged = args.CompactionOptions.test(
        ToBit(ECompactionOption::ForceMixedBlocksCountCompaction));
    const ui32 mergedBlobThreshold =
        forceToMerged || PartitionConfig.GetStorageMediaKind() ==
                             NCloud::NProto::STORAGE_MEDIA_SSD
            ? 0
            : Config->GetCompactionMergedBlobThresholdHDD();
    for (auto& rangeCompaction: args.RangeCompactions) {
        const bool compressedSource = AnyOf(
            rangeCompaction.AffectedBlobs,
            [&](const auto& blob)
            {
                const auto* info =
                    args.BlobId2CompressionMetadata.FindPtr(blob.first);
                return info &&
                       std::holds_alternative<NProto::TBlobCompressionInfo>(
                           *info);
            });
        CompleteRangeCompaction(
            blobPatchingEnabled && !compressedSource,
            mergedBlobThreshold,
            args.CommitId,
            TabletID(),
            IsVerifyRecreatedBlobMetasOnCleanupEnabled() ||
                IsUseRecreatedBlobMetasOnCleanupEnabled(),   // shouldRecreateBlobMetas
            *Info(),
            *State,
            rangeCompaction,
            requests,
            rangeCompactionInfos,
            Config->GetMaxDiffPercentageForBlobPatching());

        if (rangeCompactionInfos.back().OriginalBlobId) {
            LOG_DEBUG(
                ctx,
                TBlockStoreComponents::PARTITION,
                "%s Selected patching candidate: %s, data blob: %s",
                LogTitle.GetWithTime().c_str(),
                ToString(rangeCompactionInfos.back().OriginalBlobId).c_str(),
                ToString(rangeCompactionInfos.back().DataBlobId).c_str());
        }
    }

    const auto compactionType =
        args.CompactionOptions.test(ToBit(ECompactionOption::Forced))
            ? ECompactionType::Forced
            : ECompactionType::Tablet;

    auto actor = NCloud::Register<TCompactionActor>(
        ctx,
        args.RequestInfo,
        TabletID(),
        VolumeLabels,
        SelfId(),
        State->GetBlockSize(),
        StorageAccessMode,
        Config->GetMaxAffectedBlocksPerCompaction(),
        Config->GetComputeDigestForEveryBlockOnCompaction(),
        BlockDigestGenerator,
        GetBlobStorageAsyncRequestTimeout(),
        compactionType,
        args.CommitId,
        std::move(rangeCompactionInfos),
        std::move(requests),
        compactionTxTime,
        LogTitle.GetChild(GetCycleCount()),
        args.SplitCompactionTxEnabled,
        TVector<TPartialBlobId>(
            args.BlobsToReadBlockMasks.begin(),
            args.BlobsToReadBlockMasks.end()),
        TVector<TPartialBlobId>(
            args.BlobsToReadBlobMetas.begin(),
            args.BlobsToReadBlobMetas.end()),
        std::move(args.BlobId2CompressionMetadata),
        Config->GetVerifyBlobCompressionMetadata(),
        IsMergedBlobsCompressionEnabled() ? BlobCompressor : nullptr);
    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Partition registered TCompactionActor with id [%lu]",
        LogTitle.GetWithTime().c_str(),
        actor.ToString().c_str());

    Actors.Insert(actor);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
