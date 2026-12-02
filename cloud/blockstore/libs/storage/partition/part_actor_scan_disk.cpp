#include "part_actor.h"

#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/storage/partition/model/blob_liveness.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_read_blob.h>

#include <cloud/storage/core/libs/common/alloc.h>
#include <cloud/storage/core/libs/common/block_buffer.h>
#include <cloud/storage/core/libs/common/guarded_sglist.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/xrange.h>
#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 MaxUniqueId = std::numeric_limits<ui64>::max();

constexpr ui32 DefaultBatchSize = 100;
constexpr ui32 DefaultMaxInFlight = 4;
constexpr auto DefaultDeadline = TDuration::Seconds(25);
constexpr ui32 DefaultMaxDataInfoSize = 1024;

constexpr ui32 MaxReportedMismatchesPerBlob = 16;
constexpr ui32 UnknownBlockIndex = Max<ui32>();

// Lets the wakeup at the deadline come first, so that a read cut short by the
// deadline is "not read" and not "read failed".
constexpr auto ReadDeadlineSlack = TDuration::Seconds(5);

using TLiveBlob = TTxPartition::TScanDiskBatch::TLiveBlob;
using TBlockToVerify = TTxPartition::TScanDiskBatch::TBlockToVerify;
using EBlobVerdict = NProto::EScanDiskBlobVerdict;

////////////////////////////////////////////////////////////////////////////////

TString StringifyScanDiskBatchTx(const TTxPartition::TScanDiskBatch& args)
{
    return TStringBuilder()
           << " StartBlobId: [" << args.StartBlobId.CommitId() << ':'
           << args.StartBlobId.UniqueId() << ']'
           << " BlobCountToVisit: " << args.BlobCountToVisit
           << " FinalBlobId: [" << args.FinalBlobId.CommitId() << ':'
           << args.FinalBlobId.UniqueId() << ']'
           << " VisitCount: " << args.VisitCount << " LastVisitedBlobId: ["
           << args.LastVisitedBlobId.CommitId() << ':'
           << args.LastVisitedBlobId.UniqueId() << ']'
           << " LiveBlobsSize: " << args.LiveBlobs.size()
           << " DeadBlobCount: " << args.DeadBlobCount;
}

bool HasBlockChecksums(const NProto::TBlobMeta& blobMeta)
{
    return AnyOf(
        blobMeta.GetBlockChecksums(),
        [](ui32 checksum) { return checksum != 0; });
}

////////////////////////////////////////////////////////////////////////////////

class TScanDiskVisitor final
    : public IBlobsIndexVisitor
{
private:
    TTxPartition::TScanDiskBatch& Args;

public:
    explicit TScanDiskVisitor(TTxPartition::TScanDiskBatch& args)
        : Args(args)
    {}

public:
    bool Visit(
        ui64 commitId,
        ui64 blobId,
        const NProto::TBlobMeta& blobMeta,
        const TStringBuf blockMask) override
    {
        Y_UNUSED(blockMask);

        ++Args.VisitCount;
        Args.LastVisitedBlobId = MakePartialBlobId(commitId, blobId);

        if (!IsDeletionMarker(Args.LastVisitedBlobId)) {
            Args.VisitedBlobs.push_back({Args.LastVisitedBlobId, blobMeta});
            AppendBlobBlocks(blobMeta, Args.VisitedBlobBlocks);
        }

        return Args.VisitCount < Args.BlobCountToVisit;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TBlockVersionsVisitor final
    : public IFreshBlocksIndexVisitor
    , public IBlocksIndexVisitor
    , public IMixedBlocksIndexVisitor
{
private:
    TVector<TBlockVersion>& Versions;

public:
    explicit TBlockVersionsVisitor(TVector<TBlockVersion>& versions)
        : Versions(versions)
    {}

    bool Visit(const TFreshBlock& block) override
    {
        Versions.push_back(
            {block.Meta.BlockIndex, block.Meta.CommitId, block.BlobId});
        return true;
    }

    bool Visit(
        ui32 blockIndex,
        ui64 commitId,
        const TPartialBlobId& blobId,
        ui16 blobOffset) override
    {
        Y_UNUSED(blobOffset);
        Versions.push_back({blockIndex, commitId, blobId});
        return true;
    }

    bool VisitBlock(
        ui32 blockIndex,
        ui64 commitId,
        const TPartialBlobId& blobId,
        ui16 blobOffset,
        ui8 compactionRangeCount) override
    {
        Y_UNUSED(blobOffset);
        Y_UNUSED(compactionRangeCount);
        Versions.push_back({blockIndex, commitId, blobId});
        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMergedBlobSkipMaskVisitor final
    : public IBlobsVisitor
    , public IBlocksIndexVisitor
{
private:
    const TPartialBlobId BlobId;

public:
    std::optional<TBlockMask> SkipMask;

    explicit TMergedBlobSkipMaskVisitor(const TPartialBlobId& blobId)
        : BlobId(blobId)
    {}

    bool NeedsCompressionMetadata() const override
    {
        return false;
    }

    bool Visit(
        TBlockRange32 blockRange,
        const TPartialBlobId& blobId,
        const TBlockMask& skipMask,
        const std::optional<NProto::TBlobCompressionInfo>& compressionMetadata)
        override
    {
        Y_UNUSED(blockRange);
        Y_UNUSED(compressionMetadata);

        if (blobId != BlobId) {
            return true;
        }

        SkipMask = skipMask;
        return false;
    }

    bool Visit(
        ui32 blockIndex,
        ui64 commitId,
        const TPartialBlobId& blobId,
        ui16 blobOffset) override
    {
        Y_UNUSED(blockIndex);
        Y_UNUSED(commitId);
        Y_UNUSED(blobId);
        Y_UNUSED(blobOffset);
        return true;
    }
};

// The meta of a merged blob doesn't say which blocks of its range it skips,
// only the merged blocks index does.
bool FindBlockIndices(
    TPartitionDatabase& db,
    ui32 maxBlocksInBlob,
    const TPartialBlobId& blobId,
    const NProto::TBlobMeta& blobMeta,
    TVector<ui32>& blockIndices)
{
    if (blobMeta.HasMixedBlocks()) {
        const auto& blocks = blobMeta.GetMixedBlocks().GetBlocks();
        blockIndices.assign(blocks.begin(), blocks.end());
        return true;
    }

    if (!blobMeta.HasMergedBlocks()) {
        return true;
    }

    const auto& mergedBlocks = blobMeta.GetMergedBlocks();
    const auto range = TBlockRange32::MakeClosedInterval(
        mergedBlocks.GetStart(),
        mergedBlocks.GetEnd());

    TBlockMask skipMask;
    if (mergedBlocks.GetSkipped()) {
        TMergedBlobSkipMaskVisitor visitor(blobId);
        const bool ready = db.FindMergedBlocks(
            visitor,
            visitor,
            range,
            true,   // precharge
            maxBlocksInBlob);
        if (!ready) {
            return false;
        }
        if (!visitor.SkipMask) {
            return true;
        }
        skipMask = *visitor.SkipMask;
    }

    for (ui32 blockIndex: xrange(range)) {
        if (!skipMask.Get(blockIndex - range.Start)) {
            blockIndices.push_back(blockIndex);
        }
    }

    return true;
}

ui32 GetBlobBlockCount(const NProto::TBlobMeta& blobMeta)
{
    if (blobMeta.HasMixedBlocks()) {
        return blobMeta.GetMixedBlocks().BlocksSize();
    }

    if (blobMeta.HasMergedBlocks()) {
        const auto& mergedBlocks = blobMeta.GetMergedBlocks();
        return mergedBlocks.GetEnd() - mergedBlocks.GetStart() + 1 -
               mergedBlocks.GetSkipped();
    }

    return 0;
}

TVector<TBlockToVerify> SelectBlocksToVerify(
    const NProto::TBlobMeta& blobMeta,
    const TVector<ui32>& blockIndices)
{
    TVector<TBlockToVerify> blocks;

    const auto& checksums = blobMeta.GetBlockChecksums();
    for (int blobOffset = 0; blobOffset < checksums.size(); ++blobOffset) {
        // Zero means "no checksum", as in VerifyBlockChecksum.
        if (!checksums[blobOffset]) {
            continue;
        }

        blocks.push_back({
            .BlobOffset = static_cast<ui16>(blobOffset),
            .BlockIndex = static_cast<size_t>(blobOffset) < blockIndices.size()
                              ? blockIndices[blobOffset]
                              : UnknownBlockIndex,
            .ExpectedChecksum = checksums[blobOffset],
        });
    }

    return blocks;
}

// Loads what the read of the blob needs, should the check find it readable.
bool PrepareBlobRead(
    TPartitionDatabase& db,
    ui32 maxBlocksInBlob,
    const TTxPartition::TScanDiskBatch::TVisitedBlob& visitedBlob,
    bool hasChecksums,
    TLiveBlob& liveBlob)
{
    const auto& blobMeta = visitedBlob.BlobMeta;

    // A meta with more checksums than blocks makes the read fail.
    const ui32 blockCount =
        Max<ui32>(GetBlobBlockCount(blobMeta), blobMeta.BlockChecksumsSize());
    if (!blockCount) {
        return true;
    }

    TVector<ui32> blockIndices;
    if (hasChecksums) {
        const bool ready = FindBlockIndices(
            db,
            maxBlocksInBlob,
            visitedBlob.BlobId,
            blobMeta,
            blockIndices);
        if (!ready) {
            return false;
        }
    }

    liveBlob.ShouldRead = true;
    liveBlob.BlockCount = blockCount;
    liveBlob.BlocksToVerify = SelectBlocksToVerify(blobMeta, blockIndices);

    const auto& mergedBlocks = blobMeta.GetMergedBlocks();
    if (mergedBlocks.HasCompressionMetadata()) {
        liveBlob.CompressionMetadata = mergedBlocks.GetCompressionMetadata();
    }

    return true;
}

// Only saves checks, so it judges liveness at the current commit: a dead blob
// stays dead, and an unhealthy verdict is confirmed against the blob index
// anyway.
bool SelectLiveBlobs(
    TPartitionState& state,
    const TTabletStorageInfo& tabletInfo,
    TPartitionDatabase& db,
    TTxPartition::TScanDiskBatch& args)
{
    const ui64 readerCommitId = state.GetLastCommitId();

    Sort(args.VisitedBlobBlocks);

    TVector<TBlockRange32> ranges;
    TBlockRange32Builder rangeBuilder(ranges);
    for (ui32 blockIndex: args.VisitedBlobBlocks) {
        rangeBuilder.OnBlock(blockIndex);
    }

    TVector<TBlockVersion> versions;
    TBlockVersionsVisitor visitor(versions);
    TIndexOnlyBlobsVisitor blobsVisitor;

    bool ready = true;
    for (const auto& range: ranges) {
        state.FindFreshBlocks(visitor, range, readerCommitId);
        ready &= db.FindMixedBlocks(
            visitor,
            range,
            true   // precharge
        );
        ready &= db.FindMergedBlocks(
            visitor,
            blobsVisitor,
            range,
            true,   // precharge
            state.GetMaxBlocksInBlob());
    }

    if (!ready) {
        return false;
    }

    TVector<ui64> checkpointCommitIds;
    state.GetCheckpoints().GetCommitIds(checkpointCommitIds);
    state.GetCheckpointsInFlight()->GetCommitIds(checkpointCommitIds);

    const auto liveBlobs = FindLiveBlobs(
        std::move(versions),
        readerCommitId,
        std::move(checkpointCommitIds));

    for (const auto& blob: args.VisitedBlobs) {
        if (!liveBlobs.contains(blob.BlobId)) {
            ++args.DeadBlobCount;
            continue;
        }

        auto& liveBlob = args.LiveBlobs.emplace_back();
        liveBlob.BlobId = MakeBlobId(tabletInfo.TabletID, blob.BlobId);
        liveBlob.BSGroupId = tabletInfo.GroupFor(
            blob.BlobId.Channel(),
            blob.BlobId.Generation());

        const bool hasChecksums = HasBlockChecksums(blob.BlobMeta);
        if (hasChecksums || args.BatchRequest.ReadAllBlobs) {
            ready &= PrepareBlobRead(
                db,
                state.GetMaxBlocksInBlob(),
                blob,
                hasChecksums,
                liveBlob);
        }
    }

    return ready;
}

NProto::TScanDiskBatchResponse MakeScanDiskBatchResponse(
    ui64 tabletId,
    const TTxPartition::TScanDiskBatch& args)
{
    const auto& batchRequest = args.BatchRequest;

    NProto::TScanDiskBatchResponse response;

    const auto lastListedBlobId =
        args.ReachedFinalBlobId ? args.FinalBlobId : args.LastVisitedBlobId;
    const auto nextBlobId =
        Max(args.StartBlobId, NextBlobId(lastListedBlobId, MaxUniqueId));

    auto& nextCursor = *response.MutableNextCursor();
    nextCursor.SetTabletId(tabletId);
    nextCursor.SetScanCommitId(batchRequest.ScanCommitId);
    nextCursor.SetCommitId(nextBlobId.CommitId());
    nextCursor.SetUniqueId(nextBlobId.UniqueId());
    response.SetIsCompleted(
        args.ReachedFinalBlobId &&
        !batchRequest.ListingBoundedByPendingCommits);

    response.MutableBlobCounts()->SetDeadBlobs(args.DeadBlobCount);
    response.SetScanCommitId(batchRequest.ScanCommitId);

    return response;
}

////////////////////////////////////////////////////////////////////////////////

EBlobVerdict ClassifyCheckIntegrityResult(
    const TEvBlobStorage::TEvCheckIntegrityResult& result)
{
    using TResult = TEvBlobStorage::TEvCheckIntegrityResult;

    // Error replies may keep the default PS_OK and DS_OK.
    if (result.Status != NKikimrProto::OK) {
        return NProto::BLOB_VERDICT_UNCHECKED;
    }

    if (result.PlacementStatus == TResult::PS_BLOB_IS_LOST ||
        result.DataStatus == TResult::DS_ERROR)
    {
        return NProto::BLOB_VERDICT_BROKEN;
    }

    if (result.DataStatus == TResult::DS_UNKNOWN) {
        return NProto::BLOB_VERDICT_UNCHECKED;
    }

    switch (result.PlacementStatus) {
        case TResult::PS_OK:
            return NProto::BLOB_VERDICT_HEALTHY;
        case TResult::PS_REPLICATION_IN_PROGRESS:
            return NProto::BLOB_VERDICT_REPLICATING;
        case TResult::PS_BLOB_IS_RECOVERABLE:
            return NProto::BLOB_VERDICT_DEGRADED;
        default:
            return NProto::BLOB_VERDICT_UNCHECKED;
    }
}

bool IsReadable(EBlobVerdict verdict)
{
    return verdict == NProto::BLOB_VERDICT_HEALTHY ||
           verdict == NProto::BLOB_VERDICT_REPLICATING ||
           verdict == NProto::BLOB_VERDICT_DEGRADED;
}

bool IsHealthy(EBlobVerdict verdict)
{
    return verdict == NProto::BLOB_VERDICT_HEALTHY ||
           verdict == NProto::BLOB_VERDICT_REPLICATING;
}

////////////////////////////////////////////////////////////////////////////////

struct TChecksumMismatch
{
    TBlockToVerify Block;
    ui32 ActualChecksum = 0;
};

struct TBlobResult
{
    bool CheckSent = false;
    bool CheckReplied = false;
    // The verdict of the integrity check, kept when the read changes Verdict.
    EBlobVerdict IntegrityVerdict = NProto::BLOB_VERDICT_UNCHECKED;
    EBlobVerdict Verdict = NProto::BLOB_VERDICT_UNCHECKED;

    // TEvCheckIntegrityResult fields, statuses as names.
    TString Status;
    TString PlacementStatus;
    TString DataStatus;
    TString ErrorReason;
    TString DataInfo;

    bool ReadStarted = false;
    bool ReadFinished = false;
    // Read in full, with or without mismatches.
    bool Read = false;
    bool ChecksumsVerified = false;
    ui32 MismatchedBlockCount = 0;
    TVector<TChecksumMismatch> Mismatches;

    // Why the blob has no integrity verdict or wasn't read.
    NProto::TError Error;

    // The disk itself deleted the blob, so its result is dropped.
    bool Deleted = false;

    bool IsNotRead() const
    {
        return ReadStarted && !ReadFinished;
    }
};

TString FormatBlobResult(const TLiveBlob& blob, const TBlobResult& result)
{
    TStringBuilder line;
    line << blob.BlobId.ToString() << " commit "
         << MakePartialBlobId(blob.BlobId).CommitId() << " group "
         << blob.BSGroupId << ": "
         << NProto::EScanDiskBlobVerdict_Name(result.Verdict) << " Status# "
         << result.Status << " PlacementStatus# " << result.PlacementStatus
         << " DataStatus# " << result.DataStatus << " ErrorReason# "
         << result.ErrorReason << " DataInfo# " << result.DataInfo;

    if (result.Verdict == NProto::BLOB_VERDICT_CHECKSUM_MISMATCH) {
        line << " MismatchedBlocks# " << result.MismatchedBlockCount;
        TStringBuf separator = " ";
        for (const auto& mismatch: result.Mismatches) {
            line << separator;
            separator = ", ";

            if (mismatch.Block.BlockIndex == UnknownBlockIndex) {
                line << '?';
            } else {
                line << mismatch.Block.BlockIndex;
            }
            line << '/' << mismatch.Block.BlobOffset << ": "
                 << mismatch.Block.ExpectedChecksum
                 << " != " << mismatch.ActualChecksum;
        }
    }

    if (result.IsNotRead()) {
        line << " NotRead";
    }

    // An unchecked blob with a check reply has the reason in the reply.
    if (HasError(result.Error)) {
        line << " Error# " << FormatError(result.Error);
    }

    return line;
}

void FillBlobResultProto(
    const TLiveBlob& blob,
    const TBlobResult& result,
    NProto::TScanDiskBlobResult& proto)
{
    LogoBlobIDFromLogoBlobID(blob.BlobId, proto.MutableBlobId());
    proto.SetCommitId(MakePartialBlobId(blob.BlobId).CommitId());
    proto.SetBSGroupId(blob.BSGroupId);
    proto.SetVerdict(result.Verdict);
    proto.SetIntegrityVerdict(result.IntegrityVerdict);

    proto.SetStatus(result.Status);
    proto.SetPlacementStatus(result.PlacementStatus);
    proto.SetDataStatus(result.DataStatus);
    proto.SetErrorReason(result.ErrorReason);
    proto.SetDataInfo(result.DataInfo);

    proto.SetMismatchedBlockCount(result.MismatchedBlockCount);
    for (const auto& mismatch: result.Mismatches) {
        auto& protoMismatch = *proto.AddMismatches();
        if (mismatch.Block.BlockIndex != UnknownBlockIndex) {
            protoMismatch.SetBlockIndex(mismatch.Block.BlockIndex);
        }
        protoMismatch.SetBlobOffset(mismatch.Block.BlobOffset);
        protoMismatch.SetExpectedChecksum(mismatch.Block.ExpectedChecksum);
        protoMismatch.SetActualChecksum(mismatch.ActualChecksum);
    }

    proto.SetNotRead(result.IsNotRead());
    if (HasError(result.Error)) {
        *proto.MutableError() = result.Error;
    }
}

// Reads and compaction stop at the first mismatched block of a blob, so they
// report one event per blob read. The scan reports the same way.
void ReportChecksumMismatch(
    const TVolumeLabelsConstPtr& volumeLabels,
    const TLiveBlob& blob,
    const TBlobResult& result)
{
    const auto& block = result.Mismatches.front().Block;
    const TPrintableValue blockIndex =
        block.BlockIndex == UnknownBlockIndex
            ? TPrintableValue(TStringBuf("unknown"))
            : TPrintableValue(block.BlockIndex);

    ReportBlockDigestMismatchInBlob(
        volumeLabels,
        TStringBuilder() << "ScanDiskBatch found "
                         << result.MismatchedBlockCount
                         << " mismatched blocks in blob",
        TCritEventParams{
            {"BlockIndex", blockIndex},
            {"blobOffset", block.BlobOffset},
            {"blob", blob.BlobId.ToString()}});
}

////////////////////////////////////////////////////////////////////////////////

// Checks the blobs of one batch, reads the readable ones with block checksums,
// or all readable ones with ReadAllBlobs, and asks the tablet to confirm the
// unhealthy verdicts. Reads the blobs itself instead of sending
// TEvReadBlobRequest to the tablet: the reads skip the channel IO queue with
// guest IO, and their errors don't count towards the tablet's
// MaxReadBlobErrorsBeforeSuicide.
class TScanDiskBatchActor final: public TActorBootstrapped<TScanDiskBatchActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TActorId Tablet;
    const ui64 TabletId;
    const ui32 BlockSize;
    const ui32 MaxInFlight;
    const TInstant Deadline;
    const ui32 MaxDataInfoSize;
    const TString LogTitle;
    const TVolumeLabelsConstPtr VolumeLabels;
    const TVector<TLiveBlob> Blobs;

    NProto::TScanDiskBatchResponse Response;

    TVector<TBlobResult> Results;
    // A blob takes a slot from its check until its read finishes.
    ui32 NextBlob = 0;
    ui32 BlobsInFlight = 0;
    ui32 FinishedBlobs = 0;
    THashMap<ui32, TGuardedBuffer<TBlockBuffer>> ReadBuffers;

    // After the deadline or the last result nothing changes the results but
    // the confirmation.
    bool Confirming = false;
    TVector<ui32> BlobsToConfirm;

public:
    TScanDiskBatchActor(
        TRequestInfoPtr requestInfo,
        const TActorId& tablet,
        ui64 tabletId,
        ui32 blockSize,
        ui32 maxInFlight,
        TInstant deadline,
        ui32 maxDataInfoSize,
        TString logTitle,
        TVolumeLabelsConstPtr volumeLabels,
        TVector<TLiveBlob> blobs,
        NProto::TScanDiskBatchResponse response);

    void Bootstrap(const TActorContext& ctx);

private:
    void StartBlobs(const TActorContext& ctx);
    void SendCheck(const TActorContext& ctx, ui32 blobIndex);
    void OnCheckReplied(const TActorContext& ctx, ui32 blobIndex);
    void ReadBlob(const TActorContext& ctx, ui32 blobIndex);
    void VerifyChecksums(
        const TLiveBlob& blob,
        const TVector<ui32>& actualChecksums,
        TBlobResult& result) const;
    void OnBlobFinished(const TActorContext& ctx);

    void StartConfirmation(const TActorContext& ctx);

    void AddResultsToResponse(const TActorContext& ctx);
    void ReplyAndDie(const TActorContext& ctx, NProto::TError error = {});

private:
    STFUNC(StateWork);

    void HandleCheckIntegrityResult(
        const TEvBlobStorage::TEvCheckIntegrityResult::TPtr& ev,
        const TActorContext& ctx);

    void HandleUndelivered(
        const TEvents::TEvUndelivered::TPtr& ev,
        const TActorContext& ctx);

    void HandleReadBlobResponse(
        const TEvPartitionCommonPrivate::TEvReadBlobResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleScanDiskConfirmBlobsResponse(
        const TEvPartitionPrivate::TEvScanDiskConfirmBlobsResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleWakeup(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TScanDiskBatchActor::TScanDiskBatchActor(
    TRequestInfoPtr requestInfo,
    const TActorId& tablet,
    ui64 tabletId,
    ui32 blockSize,
    ui32 maxInFlight,
    TInstant deadline,
    ui32 maxDataInfoSize,
    TString logTitle,
    TVolumeLabelsConstPtr volumeLabels,
    TVector<TLiveBlob> blobs,
    NProto::TScanDiskBatchResponse response)
    : RequestInfo(std::move(requestInfo))
    , Tablet(tablet)
    , TabletId(tabletId)
    , BlockSize(blockSize)
    , MaxInFlight(maxInFlight)
    , Deadline(deadline)
    , MaxDataInfoSize(maxDataInfoSize)
    , LogTitle(std::move(logTitle))
    , VolumeLabels(std::move(volumeLabels))
    , Blobs(std::move(blobs))
    , Response(std::move(response))
    , Results(Blobs.size())
{}

void TScanDiskBatchActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    ctx.Schedule(Deadline - ctx.Now(), new TEvents::TEvWakeup());
    StartBlobs(ctx);
}

void TScanDiskBatchActor::StartBlobs(const TActorContext& ctx)
{
    while (BlobsInFlight < MaxInFlight && NextBlob < Blobs.size()) {
        SendCheck(ctx, NextBlob++);
    }
}

void TScanDiskBatchActor::SendCheck(const TActorContext& ctx, ui32 blobIndex)
{
    const auto& blob = Blobs[blobIndex];

    Results[blobIndex].CheckSent = true;
    ++BlobsInFlight;

    SendToBSProxy(
        ctx,
        blob.BSGroupId,
        new TEvBlobStorage::TEvCheckIntegrity(
            blob.BlobId,
            Deadline,
            NKikimrBlobStorage::LowRead,
            true),   // singleLine
        blobIndex);
}

void TScanDiskBatchActor::OnCheckReplied(
    const TActorContext& ctx,
    ui32 blobIndex)
{
    auto& result = Results[blobIndex];
    result.CheckReplied = true;

    if (Blobs[blobIndex].ShouldRead && IsReadable(result.Verdict)) {
        ReadBlob(ctx, blobIndex);
        return;
    }

    OnBlobFinished(ctx);
}

void TScanDiskBatchActor::ReadBlob(const TActorContext& ctx, ui32 blobIndex)
{
    const auto& blob = Blobs[blobIndex];

    TBlockBuffer buffer(TProfilingAllocator::Instance());
    TVector<ui16> blobOffsets;
    blobOffsets.reserve(blob.BlockCount);
    for (ui32 blobOffset = 0; blobOffset < blob.BlockCount; ++blobOffset) {
        buffer.AddBlock(BlockSize, 0);
        blobOffsets.push_back(blobOffset);
    }

    const auto& readBuffer =
        ReadBuffers
            .emplace(blobIndex, TGuardedBuffer<TBlockBuffer>(std::move(buffer)))
            .first->second;

    auto request =
        std::make_unique<TEvPartitionCommonPrivate::TEvReadBlobRequest>(
            blob.BlobId,
            MakeBlobStorageProxyID(blob.BSGroupId),
            std::move(blobOffsets),
            readBuffer.GetGuardedSgList(),
            blob.BSGroupId,
            true,   // async
            Deadline + ReadDeadlineSlack,
            true,   // shouldCalculateChecksums
            blob.CompressionMetadata);

    // The read reports completion to this actor, not to the tablet.
    NCloud::Register(
        ctx,
        std::make_unique<TReadBlobActor>(
            CreateRequestInfo(
                SelfId(),
                blobIndex,
                MakeIntrusive<TCallContext>()),
            SelfId(),   // partitionActorId
            SelfId(),   // volumeActorId
            TabletId,
            BlockSize,
            true,   // shouldCalculateChecksums
            EStorageAccessMode::Default,
            std::move(request),
            TDuration::Max(),   // longRunningThreshold
            0,                  // bsGroupOperationId
            false));            // passTraceIdToBlobstorage

    Results[blobIndex].ReadStarted = true;
}

void TScanDiskBatchActor::VerifyChecksums(
    const TLiveBlob& blob,
    const TVector<ui32>& actualChecksums,
    TBlobResult& result) const
{
    if (actualChecksums.size() != blob.BlockCount) {
        result.Verdict = NProto::BLOB_VERDICT_READ_FAILED;
        result.Error = MakeError(
            E_INVALID_STATE,
            TStringBuilder()
                << "read returned " << actualChecksums.size()
                << " checksums for " << blob.BlockCount << " blocks");
        return;
    }

    result.Read = true;

    for (const auto& block: blob.BlocksToVerify) {
        const ui32 actualChecksum = actualChecksums[block.BlobOffset];
        if (actualChecksum == block.ExpectedChecksum) {
            continue;
        }

        if (++result.MismatchedBlockCount <= MaxReportedMismatchesPerBlob) {
            result.Mismatches.push_back({block, actualChecksum});
        }
    }

    if (result.MismatchedBlockCount) {
        // All parts agree, so blobstorage can't repair the blob.
        result.Verdict = NProto::BLOB_VERDICT_CHECKSUM_MISMATCH;
        return;
    }

    result.ChecksumsVerified = !blob.BlocksToVerify.empty();
}

void TScanDiskBatchActor::OnBlobFinished(const TActorContext& ctx)
{
    --BlobsInFlight;
    if (++FinishedBlobs == Blobs.size()) {
        StartConfirmation(ctx);
        return;
    }

    StartBlobs(ctx);
}

void TScanDiskBatchActor::StartConfirmation(const TActorContext& ctx)
{
    Confirming = true;

    TVector<TPartialBlobId> blobIds;
    for (ui32 blobIndex = 0; blobIndex < Blobs.size(); ++blobIndex) {
        if (!IsHealthy(Results[blobIndex].Verdict)) {
            BlobsToConfirm.push_back(blobIndex);
            blobIds.push_back(MakePartialBlobId(Blobs[blobIndex].BlobId));
        }
    }

    if (blobIds.empty()) {
        ReplyAndDie(ctx);
        return;
    }

    NCloud::Send(
        ctx,
        Tablet,
        std::make_unique<TEvPartitionPrivate::TEvScanDiskConfirmBlobsRequest>(
            RequestInfo->CallContext,
            std::move(blobIds)));
}

void TScanDiskBatchActor::AddResultsToResponse(const TActorContext& ctx)
{
    auto& counts = *Response.MutableBlobCounts();

    for (ui32 blobIndex = 0; blobIndex < Blobs.size(); ++blobIndex) {
        const auto& blob = Blobs[blobIndex];
        const auto& result = Results[blobIndex];

        if (result.Deleted) {
            counts.SetDeletedDuringScan(counts.GetDeletedDuringScan() + 1);
            continue;
        }

        switch (result.IntegrityVerdict) {
            case NProto::BLOB_VERDICT_UNCHECKED:
                counts.SetUncheckedBlobs(counts.GetUncheckedBlobs() + 1);
                break;
            case NProto::BLOB_VERDICT_REPLICATING:
                counts.SetReplicatingBlobs(counts.GetReplicatingBlobs() + 1);
                break;
            case NProto::BLOB_VERDICT_DEGRADED:
                counts.SetDegradedBlobs(counts.GetDegradedBlobs() + 1);
                break;
            case NProto::BLOB_VERDICT_BROKEN:
                counts.SetBrokenBlobs(counts.GetBrokenBlobs() + 1);
                break;
            default:
                break;
        }
        if (result.IntegrityVerdict != NProto::BLOB_VERDICT_UNCHECKED) {
            counts.SetCheckedBlobs(counts.GetCheckedBlobs() + 1);
        }
        if (result.Read) {
            counts.SetReadBlobs(counts.GetReadBlobs() + 1);
        }
        if (result.ChecksumsVerified) {
            counts.SetChecksumVerifiedBlobs(
                counts.GetChecksumVerifiedBlobs() + 1);
        }
        if (result.Verdict == NProto::BLOB_VERDICT_CHECKSUM_MISMATCH) {
            counts.SetChecksumMismatchBlobs(
                counts.GetChecksumMismatchBlobs() + 1);
            // Only a blob with a result line raises the alert, so a blob the
            // disk deleted during the scan, or a failed batch, doesn't.
            ReportChecksumMismatch(VolumeLabels, blob, result);
        }
        if (result.Verdict == NProto::BLOB_VERDICT_READ_FAILED) {
            counts.SetReadFailedBlobs(counts.GetReadFailedBlobs() + 1);
        }
        if (result.IsNotRead()) {
            counts.SetNotReadBlobs(counts.GetNotReadBlobs() + 1);
        }

        if (IsHealthy(result.Verdict) && !result.IsNotRead()) {
            continue;
        }

        // One dead disk makes every blob it held degraded, and a short glitch
        // of a group leaves its blobs unchecked, so only the other results are
        // warnings.
        const bool isWarning =
            result.Verdict == NProto::BLOB_VERDICT_BROKEN ||
            result.Verdict == NProto::BLOB_VERDICT_READ_FAILED ||
            result.Verdict == NProto::BLOB_VERDICT_CHECKSUM_MISMATCH;
        LOG_LOG(
            ctx,
            isWarning ? NLog::PRI_WARN : NLog::PRI_INFO,
            TBlockStoreComponents::PARTITION_WORKER,
            "%s ScanDiskBatch: %s",
            LogTitle.c_str(),
            FormatBlobResult(blob, result).c_str());

        FillBlobResultProto(blob, result, *Response.AddBlobResults());
    }
}

void TScanDiskBatchActor::ReplyAndDie(
    const TActorContext& ctx,
    NProto::TError error)
{
    std::unique_ptr<TEvVolume::TEvScanDiskBatchResponse> response;
    if (HasError(error)) {
        response = std::make_unique<TEvVolume::TEvScanDiskBatchResponse>(
            std::move(error));
    } else {
        AddResultsToResponse(ctx);
        response = std::make_unique<TEvVolume::TEvScanDiskBatchResponse>(
            std::move(Response));
    }

    LWTRACK(
        ResponseSent_Partition,
        RequestInfo->CallContext->LWOrbit,
        "ScanDiskBatch",
        RequestInfo->CallContext->RequestId);

    NCloud::Reply(ctx, *RequestInfo, std::move(response));

    NCloud::Send(
        ctx,
        Tablet,
        std::make_unique<TEvPartitionPrivate::TEvScanDiskBatchCompleted>());

    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TScanDiskBatchActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvBlobStorage::TEvCheckIntegrityResult,
            HandleCheckIntegrityResult);
        HFunc(TEvents::TEvUndelivered, HandleUndelivered);
        HFunc(
            TEvPartitionCommonPrivate::TEvReadBlobResponse,
            HandleReadBlobResponse);
        HFunc(
            TEvPartitionPrivate::TEvScanDiskConfirmBlobsResponse,
            HandleScanDiskConfirmBlobsResponse);
        HFunc(TEvents::TEvWakeup, HandleWakeup);
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        IgnoreFunc(TEvPartitionCommonPrivate::TEvReadBlobCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvLongRunningOperation);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::PARTITION_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

void TScanDiskBatchActor::HandleCheckIntegrityResult(
    const TEvBlobStorage::TEvCheckIntegrityResult::TPtr& ev,
    const TActorContext& ctx)
{
    using TResult = TEvBlobStorage::TEvCheckIntegrityResult;

    const ui32 blobIndex = ev->Cookie;
    if (Confirming || blobIndex >= Blobs.size() ||
        Results[blobIndex].CheckReplied)
    {
        return;
    }

    const auto* msg = ev->Get();
    auto& result = Results[blobIndex];

    result.IntegrityVerdict = ClassifyCheckIntegrityResult(*msg);
    result.Verdict = result.IntegrityVerdict;
    result.Status = NKikimrProto::EReplyStatus_Name(msg->Status);
    result.PlacementStatus =
        TResult::PlacementStatusToString(msg->PlacementStatus);
    result.DataStatus = TResult::DataStatusToString(msg->DataStatus);
    result.ErrorReason = msg->ErrorReason;
    result.DataInfo = msg->DataInfo.substr(0, MaxDataInfoSize);

    OnCheckReplied(ctx, blobIndex);
}

void TScanDiskBatchActor::HandleUndelivered(
    const TEvents::TEvUndelivered::TPtr& ev,
    const TActorContext& ctx)
{
    const ui32 blobIndex = ev->Cookie;
    if (ev->Get()->SourceType != TEvBlobStorage::EvCheckIntegrity ||
        Confirming || blobIndex >= Blobs.size() ||
        Results[blobIndex].CheckReplied)
    {
        return;
    }

    Results[blobIndex].Error = MakeError(
        E_REJECTED,
        "CheckIntegrity was not delivered to the group proxy");

    OnCheckReplied(ctx, blobIndex);
}

void TScanDiskBatchActor::HandleReadBlobResponse(
    const TEvPartitionCommonPrivate::TEvReadBlobResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const ui32 blobIndex = ev->Cookie;

    ReadBuffers.erase(blobIndex);

    if (Confirming) {
        return;
    }

    const auto& blob = Blobs[blobIndex];
    auto& result = Results[blobIndex];
    result.ReadFinished = true;

    if (HasError(msg->GetError())) {
        // TReadBlobActor fails every read with E_REJECTED, which the client
        // would retry, so the error belongs to the blob and not the request.
        result.Verdict = NProto::BLOB_VERDICT_READ_FAILED;
        result.Error = msg->GetError();
    } else {
        VerifyChecksums(blob, msg->BlockChecksums, result);
    }

    OnBlobFinished(ctx);
}

void TScanDiskBatchActor::HandleScanDiskConfirmBlobsResponse(
    const TEvPartitionPrivate::TEvScanDiskConfirmBlobsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    const THashSet<TPartialBlobId, TPartialBlobIdHash> confirmedBlobIds(
        msg->ConfirmedBlobIds.begin(),
        msg->ConfirmedBlobIds.end());

    for (ui32 blobIndex: BlobsToConfirm) {
        const auto blobId = MakePartialBlobId(Blobs[blobIndex].BlobId);
        // Cleanup deletes a row from the blob index before garbage collection
        // can let the disks drop the blob, so a blob still in the index was
        // supposed to be stored.
        Results[blobIndex].Deleted = !confirmedBlobIds.contains(blobId);
    }

    ReplyAndDie(ctx);
}

void TScanDiskBatchActor::HandleWakeup(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    if (Confirming) {
        return;
    }

    // The blobs to read whose read hasn't finished stay NotRead.
    for (auto& result: Results) {
        if (result.CheckReplied) {
            continue;
        }

        result.Error = MakeError(
            E_TIMEOUT,
            result.CheckSent ? "no CheckIntegrity reply before the deadline"
                             : "CheckIntegrity not sent before the deadline");
    }

    StartConfirmation(ctx);
}

void TScanDiskBatchActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    ReplyAndDie(ctx, MakeError(E_REJECTED, "tablet is shutting down"));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleScanDiskBatch(
    const TEvVolume::TEvScanDiskBatchRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo<TEvVolume::TScanDiskBatchMethod>(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);

    TRequestScope timer(*requestInfo);

    LWTRACK(
        RequestReceived_Partition,
        requestInfo->CallContext->LWOrbit,
        "ScanDiskBatch",
        requestInfo->CallContext->RequestId);

    auto replyError = [&](NProto::TError error)
    {
        auto response = std::make_unique<TEvVolume::TEvScanDiskBatchResponse>(
            std::move(error));

        LWTRACK(
            ResponseSent_Partition,
            requestInfo->CallContext->LWOrbit,
            "ScanDiskBatch",
            requestInfo->CallContext->RequestId);

        NCloud::Reply(ctx, *requestInfo, std::move(response));
    };

    const auto& record = msg->Record;

    if (record.GetMaxCommitId() &&
        record.GetMinCommitId() > record.GetMaxCommitId())
    {
        replyError(MakeError(E_ARGUMENT, "MinCommitId is above MaxCommitId"));
        return;
    }

    auto startBlobId = MakePartialBlobId(record.GetMinCommitId(), 0);
    ui64 maxCommitId =
        record.GetMaxCommitId() ? record.GetMaxCommitId() : Max<ui64>();

    if (record.HasCursor()) {
        // The cursor carries the bounds the first batch of the scan set.
        if (record.GetMinCommitId() || record.GetMaxCommitId()) {
            replyError(MakeError(
                E_ARGUMENT,
                "MinCommitId and MaxCommitId can't be used with Cursor"));
            return;
        }

        const auto& cursor = record.GetCursor();

        // Commit ids mean nothing on another tablet, such as a partition of a
        // disk deleted and created again with the same id.
        if (cursor.GetTabletId() != TabletID()) {
            replyError(MakeError(
                E_PRECONDITION_FAILED,
                TStringBuilder()
                    << "the cursor belongs to partition tablet "
                    << cursor.GetTabletId() << ", not to " << TabletID()
                    << ": start the scan of the partition over"));
            return;
        }

        startBlobId =
            MakePartialBlobId(cursor.GetCommitId(), cursor.GetUniqueId());
        maxCommitId = cursor.GetScanCommitId();
    }

    const ui64 scanCommitId = Min(maxCommitId, State->GetLastCommitId());

    // Writes, flushes and compactions in flight add their blobs to the index
    // later. The cursor must not pass them, or the scan would miss the blobs.
    const ui64 minPendingCommitId = State->GetCommitQueue()->GetMinCommitId();
    const bool boundedByPendingCommits = minPendingCommitId <= scanCommitId;
    const ui64 listingCommitId =
        boundedByPendingCommits ? minPendingCommitId - 1 : scanCommitId;

    if (boundedByPendingCommits && startBlobId.CommitId() > listingCommitId) {
        replyError(MakeError(E_REJECTED, "There are pending commits"));
        return;
    }

    TTxPartition::TScanDiskBatch::TBatchRequest batchRequest{
        .ScanCommitId = scanCommitId,
        .ListingBoundedByPendingCommits = boundedByPendingCommits,
        .ReadAllBlobs = record.GetReadAllBlobs(),
        .MaxInFlight = record.GetMaxInFlight() ? record.GetMaxInFlight()
                                               : DefaultMaxInFlight,
        .Deadline = ctx.Now() +
                    (record.GetBatchDeadlineMs()
                         ? TDuration::MilliSeconds(record.GetBatchDeadlineMs())
                         : DefaultDeadline),
        .MaxDataInfoSize = record.GetMaxDataInfoSize()
                               ? record.GetMaxDataInfoSize()
                               : DefaultMaxDataInfoSize,
    };

    AddTransaction<TEvVolume::TScanDiskBatchMethod>(*requestInfo);

    ExecuteTx(
        ctx,
        CreateTx<TScanDiskBatch>(
            requestInfo,
            startBlobId,
            record.GetBatchSize() ? record.GetBatchSize() : DefaultBatchSize,
            MakePartialBlobId(listingCommitId, MaxUniqueId),
            std::move(batchRequest)));
}

void TPartitionActor::HandleScanDiskBatchCompleted(
    const TEvPartitionPrivate::TEvScanDiskBatchCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ctx);

    Actors.Erase(ev->Sender);
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareScanDiskBatch(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TScanDiskBatch& args)
{
    TRequestScope timer(*args.RequestInfo);

    TPartitionDatabase db(tx.DB);

    using EProgress = TPartitionDatabase::EBlobIndexScanProgress;

    auto progress = EProgress::Completed;
    bool ready = true;

    if (args.StartBlobId <= args.FinalBlobId) {
        TScanDiskVisitor visitor(args);

        progress = db.FindBlocksInBlobsIndex(
            visitor,
            args.StartBlobId,
            args.FinalBlobId,
            args.BlobCountToVisit);
        ready = progress != EProgress::NotReady;
    }

    args.ReachedFinalBlobId = progress == EProgress::Completed &&
                              args.VisitCount < args.BlobCountToVisit;

    if (ready) {
        ready = SelectLiveBlobs(*State, *Info(), db, args);
    }

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s PrepareScanDiskBatch completed (%u) %s",
        LogTitle.GetWithTime().c_str(),
        static_cast<ui32>(progress),
        StringifyScanDiskBatchTx(args).c_str());

    return ready;
}

void TPartitionActor::ExecuteScanDiskBatch(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TScanDiskBatch& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);
}

void TPartitionActor::CompleteScanDiskBatch(
    const TActorContext& ctx,
    TTxPartition::TScanDiskBatch& args)
{
    TRequestScope timer(*args.RequestInfo);

    RemoveTransaction(*args.RequestInfo);

    UpdateCPUUsageStat(ctx.Now(), args.RequestInfo->GetExecCycles());

    auto response = MakeScanDiskBatchResponse(TabletID(), args);

    if (args.LiveBlobs.empty()) {
        LWTRACK(
            ResponseSent_Partition,
            args.RequestInfo->CallContext->LWOrbit,
            "ScanDiskBatch",
            args.RequestInfo->CallContext->RequestId);

        NCloud::Reply(
            ctx,
            *args.RequestInfo,
            std::make_unique<TEvVolume::TEvScanDiskBatchResponse>(
                std::move(response)));
        return;
    }

    const auto& batchRequest = args.BatchRequest;

    const auto actorId = NCloud::Register(
        ctx,
        std::make_unique<TScanDiskBatchActor>(
            args.RequestInfo,
            SelfId(),
            TabletID(),
            State->GetBlockSize(),
            batchRequest.MaxInFlight,
            batchRequest.Deadline,
            batchRequest.MaxDataInfoSize,
            LogTitle.GetWithTime(),
            VolumeLabels,
            std::move(args.LiveBlobs),
            std::move(response)));

    Actors.Insert(actorId);
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleScanDiskConfirmBlobs(
    const TEvPartitionPrivate::TEvScanDiskConfirmBlobsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo =
        CreateRequestInfo<TEvPartitionPrivate::TScanDiskConfirmBlobsMethod>(
            ev->Sender,
            ev->Cookie,
            msg->CallContext);

    TRequestScope timer(*requestInfo);

    AddTransaction<TEvPartitionPrivate::TScanDiskConfirmBlobsMethod>(
        *requestInfo);

    ExecuteTx(
        ctx,
        CreateTx<TScanDiskConfirmBlobs>(requestInfo, std::move(msg->BlobIds)));
}

bool TPartitionActor::PrepareScanDiskConfirmBlobs(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TScanDiskConfirmBlobs& args)
{
    Y_UNUSED(ctx);

    TRequestScope timer(*args.RequestInfo);

    TPartitionDatabase db(tx.DB);

    bool ready = true;
    for (const auto& blobId: args.BlobIds) {
        TMaybe<NProto::TBlobMeta> blobMeta;
        if (!db.ReadBlobMeta(blobId, blobMeta)) {
            ready = false;
        } else if (blobMeta) {
            args.ConfirmedBlobIds.push_back(blobId);
        }
    }
    return ready;
}

void TPartitionActor::ExecuteScanDiskConfirmBlobs(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TScanDiskConfirmBlobs& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);
}

void TPartitionActor::CompleteScanDiskConfirmBlobs(
    const TActorContext& ctx,
    TTxPartition::TScanDiskConfirmBlobs& args)
{
    TRequestScope timer(*args.RequestInfo);

    RemoveTransaction(*args.RequestInfo);

    UpdateCPUUsageStat(ctx.Now(), args.RequestInfo->GetExecCycles());

    NCloud::Reply(
        ctx,
        *args.RequestInfo,
        std::make_unique<TEvPartitionPrivate::TEvScanDiskConfirmBlobsResponse>(
            std::move(args.ConfirmedBlobIds)));
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
