#include "tablet_state_impl.h"

#include "helpers.h"

#include <cloud/filestore/libs/storage/model/utils.h>
#include <cloud/filestore/libs/storage/tablet/model/block.h>
#include <cloud/filestore/libs/storage/tablet/model/profile_log_events.h>
#include <cloud/filestore/libs/storage/tablet/model/split_range.h>

#include <util/generic/guid.h>
#include <util/generic/overloaded.h>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IntersectsWithFresh(
    const TFreshBytes& freshBytes,
    const TFreshBlocks& freshBlocks,
    const ui32 blockSize,
    ui64 nodeId,
    ui32 blockIndex)
{
    const bool isFreshBlock =
        freshBlocks.FindBlock(nodeId, blockIndex);
    const bool intersectsWithFreshBytes =
        freshBytes.Intersects(
            nodeId,
            TByteRange::BlockRange(blockIndex, blockSize)
        );
    return isFreshBlock || intersectsWithFreshBytes;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////
// Writes

bool TIndexTabletState::GenerateBlobId(
    ui64 commitId,
    ui32 blobSize,
    ui32 blobIndex,
    TPartialBlobId* blobId) const
{
    auto [gen, step] = ParseCommitId(commitId);

    const auto channel = Impl->Channels.SelectChannel(
        EChannelDataKind::Mixed,
        ChannelMinFreeSpace,
        ChannelFreeSpaceThreshold);
    if (!channel) {
        return false;
    }

    *blobId = TPartialBlobId(
        gen,
        step,
        *channel,
        blobSize,
        blobIndex,
        0);

    return true;
}

NProto::TError TIndexTabletState::Truncate(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui64 currentSize,
    ui64 targetSize)
{
    if (currentSize <= targetSize) {
        return {};
    }

    TByteRange range(targetSize, currentSize - targetSize, GetBlockSize());
    return TruncateRange(db, nodeId, commitId, range);
}

NProto::TError TIndexTabletState::TruncateRange(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    TByteRange range)
{
    const TByteRange tailAlignedRange(
        range.Offset,
        AlignUp<ui64>(range.End(), range.BlockSize) - range.Offset,
        range.BlockSize);

    auto e = DeleteRange(db, nodeId, commitId, tailAlignedRange);
    if (HasError(e)) {
        return e;
    }

    const TByteRange headBound(
         range.Offset,
         range.FirstAlignedBlock() * range.BlockSize - range.Offset,
         range.BlockSize);
    if (headBound.Length) {
        WriteFreshBytes(
            db,
            nodeId,
            commitId,
            headBound.Offset,
            // FIXME: do not allocate each time
            TString(headBound.Length, 0));
    }

    InvalidateReadAheadCache(nodeId);

    return {};
}

NProto::TError TIndexTabletState::ZeroRange(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    TByteRange range)
{
    auto e = DeleteRange(db, nodeId, commitId, range);
    if (HasError(e)) {
        return e;
    }

    const TByteRange headBound(
         range.Offset,
         range.UnalignedHeadLength(),
         range.BlockSize);
    if (headBound.Length) {
        WriteFreshBytes(
            db,
            nodeId,
            commitId,
            headBound.Offset,
            // FIXME: do not allocate each time
            TString(headBound.Length, 0));
    }

    const TByteRange tailBound(
         range.UnalignedTailOffset(),
         range.UnalignedTailLength(),
         range.BlockSize);
    if (tailBound.Length) {
        WriteFreshBytes(
            db,
            nodeId,
            commitId,
            tailBound.Offset,
            // FIXME: do not allocate each time
            TString(tailBound.Length, 0));
    }

    return {};
}

NProto::TError TIndexTabletState::DeleteRange(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    const TByteRange& range)
{
    const ui64 deletedBlockCount = range.AlignedBlockCount();
    if (deletedBlockCount) {
        const bool useLargeDeletionMarkers = LargeDeletionMarkersEnabled
            && deletedBlockCount >= LargeDeletionMarkersThreshold;
        if (useLargeDeletionMarkers) {
            const auto t = LargeDeletionMarkersThresholdForBackpressure;
            if (GetLargeDeletionMarkersCount() >= t) {
                return MakeError(E_REJECTED, TStringBuilder()
                    << "too many large deletion markers: "
                    << GetLargeDeletionMarkersCount() << " >= " << t);
            }

            SplitRange(
                range.FirstAlignedBlock(),
                deletedBlockCount,
                LargeDeletionMarkerBlocks,
                [&] (ui32 blockOffset, ui32 blocksCount) {
                    Impl->LargeBlocks.AddDeletionMarker({
                        nodeId,
                        commitId,
                        static_cast<ui32>(
                            range.FirstAlignedBlock() + blockOffset),
                        blocksCount});
                    db.WriteLargeDeletionMarkers(
                        nodeId,
                        commitId,
                        range.FirstAlignedBlock() + blockOffset,
                        blocksCount);
                });

            IncrementLargeDeletionMarkersCount(db, deletedBlockCount);
        } else {
            SplitRange(
                range.FirstAlignedBlock(),
                deletedBlockCount,
                GetBlockGroupSize(),
                [&] (ui32 blockOffset, ui32 blocksCount) {
                    MarkMixedBlocksDeleted(
                        db,
                        nodeId,
                        commitId,
                        range.FirstAlignedBlock() + blockOffset,
                        blocksCount);
                });
        }

        MarkFreshBlocksDeleted(
            db,
            nodeId,
            commitId,
            range.FirstAlignedBlock(),
            deletedBlockCount);
    }

    WriteFreshBytesDeletionMarker(
        db,
        nodeId,
        commitId,
        range.Offset,
        range.Length);

    return {};
}

bool TIndexTabletState::IsWriteAllowed(
    const TIndexTabletState::TBackpressureThresholds& thresholds,
    const TIndexTabletState::TBackpressureValues& values,
    TString* message)
{
    if (values.Flush >= thresholds.Flush) {
        *message = TStringBuilder() << "freshBlocksDataSize: " << values.Flush;
        return false;
    }

    if (values.FlushBytes >= thresholds.FlushBytes) {
        *message = TStringBuilder() << "freshBytesCount: " << values.FlushBytes;
        return false;
    }

    if (values.FlushBytesItemCount >= thresholds.FlushBytesItemCount) {
        *message = TStringBuilder()
                   << "freshBytesItemCount: " << values.FlushBytesItemCount;
        return false;
    }

    if (values.CompactionScore >= thresholds.CompactionScore) {
        *message = TStringBuilder()
                   << "compactionScore: " << values.CompactionScore;
        return false;
    }

    if (values.CleanupScore >= thresholds.CleanupScore) {
        *message = TStringBuilder() << "cleanupScore: " << values.CleanupScore;
        return false;
    }

    if (values.CollectGarbage >= thresholds.CollectGarbage) {
        *message =
            TStringBuilder() << "collectGarbage: " << values.CollectGarbage;
        return false;
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////
// FreshBytes

void TIndexTabletState::LoadFreshBytes(
    const TVector<TIndexTabletDatabase::TFreshBytesEntry>& bytes)
{
    auto checkpoints = Impl->Checkpoints.GetCheckpoints();
    auto cit = checkpoints.begin();
    for (const auto& b: bytes) {
        if (cit != checkpoints.end() && (*cit)->GetCommitId() < b.MinCommitId) {
            Impl->FreshBytes.OnCheckpoint((*cit)->GetCommitId());
        }

        if (b.Data) {
            Impl->FreshBytes.AddBytes(
                b.NodeId,
                b.Offset,
                b.Data,
                b.MinCommitId);
        } else {
            Impl->FreshBytes.AddDeletionMarker(
                b.NodeId,
                b.Offset,
                b.Len,
                b.MinCommitId);
        }
    }
}

void TIndexTabletState::FindFreshBytes(
    IFreshBytesVisitor& visitor,
    ui64 nodeId,
    ui64 commitId,
    TByteRange byteRange) const
{
    Impl->FreshBytes.FindBytes(
        visitor,
        nodeId,
        byteRange,
        commitId);
}

////////////////////////////////////////////////////////////////////////////////
// UnconfirmedData

void TIndexTabletState::ConfirmedDataAdded(
    IIndexTabletDatabase& db,
    ui64 commitId)
{
    if (commitId == InvalidCommitId) {
        return;
    }

    db.DeleteUnconfirmedData(commitId);

    TABLET_VERIFY(TryReleaseCollectBarrier(commitId));
}

void TIndexTabletState::LoadUnconfirmedData(
    TVector<TIndexTabletDatabase::TUnconfirmedDataEntry> entries)
{
    for (auto& entry: entries) {
        AcquireCollectBarrier(entry.CommitId);

        // Skip session id. After restart we add all records to the index
        Impl->UnconfirmedData[entry.CommitId] = {
            .Data = std::move(entry.Data)};
    }
}

bool TIndexTabletState::HasDataOverlapWithUnconfirmed(
    const ui64 nodeId,
    const TByteRange& requestRange) const
{
    auto hasDataOverlap = [&](const auto& trackedDataMap)
    {
        for (const auto& [_, trackedEntry]: trackedDataMap) {
            const auto& trackedDataRecord = trackedEntry.Data;
            if (trackedDataRecord.GetNodeId() != nodeId) {
                continue;
            }

            const TByteRange trackedRange(
                trackedDataRecord.GetOffset(),
                trackedDataRecord.GetLength(),
                GetBlockSize());

            if (requestRange.Overlaps(trackedRange)) {
                return true;
            }
        }

        return false;
    };

    // Intentionally without DataInProgress as we need it currently only for
    // recovery phase.
    return hasDataOverlap(Impl->UnconfirmedData) || hasDataOverlap(ConfirmedData);
}

void TIndexTabletState::ActivateCacheReadBypass(
    ui64 nodeId,
    ui64 commitId,
    const TByteRange& range)
{
    Impl->CacheReadBypass.Activate(nodeId, commitId, range);
}

void TIndexTabletState::DeactivateCacheReadBypass(ui64 nodeId, ui64 commitId)
{
    Impl->CacheReadBypass.Deactivate(nodeId, commitId);
}

ui64 TIndexTabletState::GetReadNodeCacheBypassCount() const
{
    return Impl->CacheReadBypass.GetBypassedNodeReadCount();
}

ui64 TIndexTabletState::GetReadAheadCacheBypassCount() const
{
    return Impl->CacheReadBypass.GetBypassedRangeReadCount();
}

void TIndexTabletState::SetUnconfirmedRecoveryReady(bool value)
{
    UnconfirmedRecoveryReady = value;
    Impl->CacheReadBypass.SetUnconfirmedRecoveryReady(value);
}

bool TIndexTabletState::UnconfirmedDataInProgressContains(
    ui64 commitId) const
{
    return Impl->UnconfirmedDataInProgress.contains(commitId);
}

TTrackedUnconfirmedData&
TIndexTabletState::AccessUnconfirmedDataInProgressByCommitId(ui64 commitId)
{
    return Impl->UnconfirmedDataInProgress[commitId];
}

TTrackedUnconfirmedData&
TIndexTabletState::AccessAndVerifyUnconfirmedDataInProgress(ui64 commitId)
{
    auto* dataInProgress = Impl->UnconfirmedDataInProgress.FindPtr(commitId);
    TABLET_VERIFY(dataInProgress != nullptr);
    return *dataInProgress;
}

void TIndexTabletState::EraseUnconfirmedDataInProgress(ui64 commitId)
{
    Impl->UnconfirmedDataInProgress.erase(commitId);
}

bool TIndexTabletState::UnconfirmedDataInProgressEmplace(
    ui64 commitId,
    TTrackedUnconfirmedData data)
{
    return Impl->UnconfirmedDataInProgress.emplace(commitId, std::move(data))
        .second;
}

void TIndexTabletState::EnqueueCommitIdsToDelete(
    const TDeletionDeterminer&
        shouldDelete,
    TVector<ui64>* commitIdsToDelete)
{
    auto process = [&](const auto& data)
    {
        for (const auto& [commitId, trackedData]: data) {
            if (!shouldDelete(commitId, trackedData)) {
                continue;
            }

            if (!DeletionQueueEmplace(commitId)) {
                continue;
            }

            commitIdsToDelete->push_back(commitId);
        }
    };

    process(Impl->UnconfirmedData);
    process(Impl->UnconfirmedDataInProgress);
}

size_t TIndexTabletState::GetUnconfirmedDataInProgressSize() const
{
    return Impl->UnconfirmedDataInProgress.size();
}

bool TIndexTabletState::DeletionQueueContains(ui64 commitId) const
{
    return Impl->DeletionQueue.contains(commitId);
}

bool TIndexTabletState::DeletionQueueEmplace(ui64 commitId)
{
    return Impl->DeletionQueue.emplace(commitId).second;
}

void TIndexTabletState::DeletionQueueErase(ui64 commitId)
{
    Impl->DeletionQueue.erase(commitId);
}

bool TIndexTabletState::UnconfirmedDataEmplace(
    ui64 commitId,
    TTrackedUnconfirmedData data)
{
    return Impl->UnconfirmedData.emplace(commitId, std::move(data)).second;
}

bool TIndexTabletState::UnconfirmedDataContains(ui64 commitId) const
{
    return Impl->UnconfirmedData.contains(commitId);
}

const TTrackedUnconfirmedData* TIndexTabletState::AccessUnconfirmedData(
    ui64 commitId) const
{
    return Impl->UnconfirmedData.FindPtr(commitId);
}

TTrackedUnconfirmedData& TIndexTabletState::AccessAndVerifyUnconfirmedData(
    ui64 commitId)
{
    auto* data = Impl->UnconfirmedData.FindPtr(commitId);
    TABLET_VERIFY(data != nullptr);
    return *data;
}

void TIndexTabletState::UnconfirmedDataErase(ui64 commitId)
{
    Impl->UnconfirmedData.erase(commitId);
}

size_t TIndexTabletState::GetUnconfirmedDataSize() const
{
    return Impl->UnconfirmedData.size();
}

void TIndexTabletState::ForEachUnconfirmedData(
    const std::function<void(const ui64, const TTrackedUnconfirmedData&)>&
        visitor) const
{
    for (const auto& [key, entry]: Impl->UnconfirmedData) {
        visitor(key, entry);
    }
}

void TIndexTabletState::UnconfirmedDataClear()
{
    Impl->UnconfirmedData.clear();
}

////////////////////////////////////////////////////////////////////////////////
// FreshBytes

NProto::TError TIndexTabletState::CheckFreshBytes(
    ui64 nodeId,
    ui64 commitId,
    ui64 offset,
    TStringBuf data) const
{
    return Impl->FreshBytes.CheckBytes(
        nodeId,
        offset,
        data,
        commitId);
}

void TIndexTabletState::WriteFreshBytes(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui64 offset,
    TStringBuf data)
{
    Impl->FreshBytes.AddBytes(
        nodeId,
        offset,
        data,
        commitId);

    db.WriteFreshBytes(
        nodeId,
        commitId,
        offset,
        data);

    IncrementFreshBytesCount(db, data.size());
    UpdateFreshBytesItemCount();

    InvalidateReadAheadCache(nodeId);
}

void TIndexTabletState::WriteFreshBytesDeletionMarker(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui64 offset,
    ui64 len)
{
    Impl->FreshBytes.AddDeletionMarker(
        nodeId,
        offset,
        len,
        commitId);

    db.WriteFreshBytesDeletionMarker(
        nodeId,
        commitId,
        offset,
        len);

    IncrementDeletedFreshBytesCount(db, len);

    InvalidateReadAheadCache(nodeId);
}

TFlushBytesCleanupInfo TIndexTabletState::StartFlushBytes(
    TVector<TBytes>* bytes,
    TVector<TBytes>* deletionMarkers)
{
    return Impl->FreshBytes.StartCleanup(
        GetCurrentCommitId(),
        bytes,
        deletionMarkers);
}

TFlushBytesStats TIndexTabletState::FinishFlushBytes(
    IIndexTabletDatabase& db,
    ui64 itemLimit,
    ui64 chunkId,
    NProto::TProfileLogRequestInfo& profileLogRequest)
{
    ui64 sz = 0;
    ui64 deletedSz = 0;
    ui64 cnt = 0;
    ui64 deletedCnt = 0;
    Impl->FreshBytes.VisitTop(
        itemLimit,
        [&] (const TBytes& bytes, bool isDeletionMarker) {
            db.DeleteFreshBytes(bytes.NodeId, bytes.MinCommitId, bytes.Offset);
            if (isDeletionMarker) {
                deletedSz += bytes.Length;
                ++deletedCnt;
            } else {
                sz += bytes.Length;
                ++cnt;
            }

            auto* range = profileLogRequest.AddRanges();
            range->SetNodeId(bytes.NodeId);
            range->SetOffset(bytes.Offset);
            range->SetBytes(bytes.Length);
    });

    auto completed = Impl->FreshBytes.FinishCleanup(
        chunkId,
        cnt,
        deletedCnt);

    auto freshBytes = Impl->FreshBytes.GetTotalBytes();
    auto deletedFreshBytes = Impl->FreshBytes.GetTotalDeletedBytes();
    SetFreshBytesCount(db, freshBytes);
    SetDeletedFreshBytesCount(db, deletedFreshBytes);
    UpdateFreshBytesItemCount();

    return {sz + deletedSz, completed};
}

ui32 TIndexTabletState::GetFreshBytesItemCount() const
{
    return FileSystemStats.GetFreshBytesItemCount();
}

void TIndexTabletState::UpdateFreshBytesItemCount()
{
    auto freshBytesItemCount = Impl->FreshBytes.GetTotalDataItemCount();
    FileSystemStats.SetFreshBytesItemCount(freshBytesItemCount);
}

////////////////////////////////////////////////////////////////////////////////
// FreshBlocks

void TIndexTabletState::LoadFreshBlocks(
    const TVector<TIndexTabletDatabase::TFreshBlock>& blocks)
{
    for (const auto& block: blocks) {
        bool added = Impl->FreshBlocks.AddBlock(
            block.NodeId,
            block.BlockIndex,
            block.BlockData,
            GetBlockSize(),
            block.MinCommitId,
            block.MaxCommitId);
        TABLET_VERIFY(added);
    }
}

void TIndexTabletState::FindFreshBlocks(IFreshBlockVisitor& visitor) const
{
    Impl->FreshBlocks.FindBlocks(visitor);
}

void TIndexTabletState::FindFreshBlocks(
    IFreshBlockVisitor& visitor,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    ui32 blocksCount) const
{
    Impl->FreshBlocks.FindBlocks(visitor, nodeId, blockIndex, blocksCount, commitId);
}

TMaybe<TFreshBlock> TIndexTabletState::FindFreshBlock(
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex) const
{
    return Impl->FreshBlocks.FindBlock(nodeId, blockIndex, commitId);
}

void TIndexTabletState::WriteFreshBlock(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    TStringBuf blockData)
{
    bool added = Impl->FreshBlocks.AddBlock(
        nodeId,
        blockIndex,
        blockData,
        GetBlockSize(),
        commitId,
        InvalidCommitId);
    TABLET_VERIFY(added);

    db.WriteFreshBlock(nodeId, commitId, blockIndex, blockData);

    IncrementFreshBlocksCount(db);

    InvalidateReadAheadCache(nodeId);
}

void TIndexTabletState::WriteFreshBlock(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    TBlockDataHolder freshBlock)
{
    const auto blockData = freshBlock.GetBlockData();
    bool added = Impl->FreshBlocks.AddBlock(
        nodeId,
        blockIndex,
        std::move(freshBlock),
        commitId,
        InvalidCommitId);
    TABLET_VERIFY(added);

    db.WriteFreshBlock(nodeId, commitId, blockIndex, blockData);

    IncrementFreshBlocksCount(db);

    InvalidateReadAheadCache(nodeId);
}

void TIndexTabletState::MarkFreshBlocksDeleted(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    ui32 blocksCount)
{
    auto blocks = Impl->FreshBlocks.MarkBlocksDeleted(
        nodeId,
        blockIndex,
        blocksCount,
        commitId);

    for (const auto& [blockIndex, minCommitId]: blocks) {
        db.MarkFreshBlockDeleted(
            nodeId,
            minCommitId,
            commitId,
            blockIndex);
    }

    InvalidateReadAheadCache(nodeId);
}

void TIndexTabletState::DeleteFreshBlocks(
    IIndexTabletDatabase& db,
    const TVector<TBlock>& blocks)
{
    for (const auto& block: blocks) {
        Impl->FreshBlocks.RemoveBlock(
            block.NodeId,
            block.BlockIndex,
            block.MinCommitId);

        db.DeleteFreshBlock(
            block.NodeId,
            block.MinCommitId,
            block.BlockIndex);
    }

    DecrementFreshBlocksCount(db, blocks.size());
}

////////////////////////////////////////////////////////////////////////////////
// MixedBlocks

bool TIndexTabletState::LoadMixedBlocks(INodeIndexTabletDatabase& db, ui32 rangeId)
{
    if (Impl->MixedBlocks.IsLoaded(rangeId)) {
        Impl->MixedBlocks.RefRange(rangeId);
        return true;
    }

    TVector<INodeIndexTabletDatabase::TMixedBlob> blobs;
    TVector<TDeletionMarker> deletionMarkers;

    if (!db.ReadMixedBlocks(rangeId, blobs, AllocatorRegistry.GetAllocator(EAllocatorTag::BlockList)) ||
        !db.ReadDeletionMarkers(rangeId, deletionMarkers))
    {
        // not ready
        return false;
    }

    Impl->MixedBlocks.RefRange(rangeId);
    for (auto& blob: blobs) {
        bool added = Impl->MixedBlocks.AddBlocks(
            rangeId,
            blob.BlobId,
            std::move(blob.BlockList),
            std::move(blob.CompressionInfo),
            TMixedBlobStats {
                blob.GarbageBlocks,
                blob.CheckpointBlocks
            });
        TABLET_VERIFY(added);
    }

    for (const auto& deletion: deletionMarkers) {
        Impl->MixedBlocks.AddDeletionMarker(rangeId, deletion);
    }

    return true;
}

void TIndexTabletState::ReleaseMixedBlocks(ui32 rangeId)
{
    Impl->MixedBlocks.UnRefRange(rangeId);
}

void TIndexTabletState::ReleaseMixedBlocks(
    const TSet<ui32>& ranges)
{
    for (ui32 rangeId: ranges) {
        ReleaseMixedBlocks(rangeId);
    }
}

void TIndexTabletState::FindMixedBlocks(
    IMixedBlockVisitor& visitor,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    ui32 blocksCount) const
{
    ui32 rangeId = GetMixedRangeIndex(nodeId, blockIndex, blocksCount);

    Impl->MixedBlocks.FindBlocks(
        visitor,
        rangeId,
        nodeId,
        commitId,
        blockIndex,
        blocksCount);
}

void TIndexTabletState::WriteMixedBlocks(
    IIndexTabletDatabase& db,
    const TPartialBlobId& blobId,
    const TBlock& block,
    ui32 blocksCount)
{
    ui32 rangeId = GetMixedRangeIndex(block.NodeId, block.BlockIndex, blocksCount);

    auto blockList = TBlockList::EncodeBlocks(
        block,
        blocksCount,
        GetAllocator(EAllocatorTag::BlockList));
    db.WriteMixedBlocks(
        rangeId,
        blobId,
        blockList,
        0,
        0,
        nullptr /* compressionInfo */);

    IncrementMixedBlobsCount(db);
    IncrementMixedBlocksCount(db, blocksCount);

    if (Impl->MixedBlocks.IsLoaded(rangeId)) {
        bool added = Impl->MixedBlocks.AddBlocks(
            rangeId,
            blobId,
            std::move(blockList),
            nullptr /* compressionInfo */);
        TABLET_VERIFY(added);
    }

    AddNewBlob(db, blobId);

    InvalidateReadAheadCache(block.NodeId);
}

TWriteMixedBlocksResult TIndexTabletState::WriteMixedBlocksCommitOrderAware(
    TIndexTabletDatabase& db,
    const TPartialBlobId& blobId,
    const TBlock& block,
    ui32 blocksCount)
{
    if (block.MinCommitId == GetCurrentCommitId()) {
        WriteMixedBlocks(db, blobId, block, blocksCount);
        return {.GarbageBlocksCount = 0, .NewBlob = true};
    }

    ui32 rangeId = GetMixedRangeIndex(block.NodeId, block.BlockIndex, blocksCount);

    TVector<TBlock> blocks;
    blocks.reserve(blocksCount);
    for (ui32 i = 0; i < blocksCount; ++i) {
        blocks.emplace_back(
            block.NodeId,
            block.BlockIndex + i,
            block.MinCommitId,
            block.MaxCommitId);
    }

    auto result = WriteMixedBlocks(db, rangeId, blobId, blocks);
    if (result.NewBlob) {
        AddNewBlob(db, blobId);
    }
    return result;
}

TWriteMixedBlocksResult TIndexTabletState::WriteMixedBlocks(
    IIndexTabletDatabase& db,
    const TPartialBlobId& blobId,
    /*const*/ TVector<TBlock>& blocks,
    const NCloud::NProto::TBlobCompressionInfo* compressionInfo)
{
    ui32 rangeId = GetMixedRangeIndex(blocks);

    auto result =
        WriteMixedBlocks(db, rangeId, blobId, blocks, compressionInfo);
    if (result.NewBlob) {
        AddNewBlob(db, blobId);
    }
    return result;
}

TWriteMixedBlocksResult TIndexTabletState::WriteMixedBlocks(
    IIndexTabletDatabase& db,
    ui32 rangeId,
    const TPartialBlobId& blobId,
    /*const*/ TVector<TBlock>& blocks,
    const NCloud::NProto::TBlobCompressionInfo* compressionInfo)
{
    const bool isMixedRangeLoaded = Impl->MixedBlocks.IsLoaded(rangeId);
    if (isMixedRangeLoaded) {
        Impl->MixedBlocks.ApplyDeletionMarkers(GetRangeIdHasher(), blocks);
    }
    Impl->LargeBlocks.ApplyDeletionMarkers(blocks);

    auto rebaseResult = RebaseMixedBlocks(blocks);

    if (!rebaseResult.LiveBlocksCount) {
        AddGarbageBlob(db, blobId);

        return {.GarbageBlocksCount = 0, .NewBlob = false};
    }

    if (rebaseResult.GarbageBlocksCount) {
        IncrementGarbageBlocksCount(db, rebaseResult.GarbageBlocksCount);
    }
    if (rebaseResult.CheckpointBlocksCount) {
        IncrementCheckpointBlocksCount(db, rebaseResult.CheckpointBlocksCount);
    }

    for (ui64 checkpointId: rebaseResult.UsedCheckpoints) {
        AddCheckpointBlob(db, checkpointId, rangeId, blobId);
    }

    auto blockList = TBlockList::EncodeBlocks(
        blocks,
        GetAllocator(EAllocatorTag::BlockList));

    db.WriteMixedBlocks(
        rangeId,
        blobId,
        blockList,
        rebaseResult.GarbageBlocksCount,
        rebaseResult.CheckpointBlocksCount,
        compressionInfo);

    IncrementMixedBlobsCount(db);
    IncrementMixedBlocksCount(db, blocks.size());

    if (isMixedRangeLoaded) {
        bool added = Impl->MixedBlocks.AddBlocks(
            rangeId,
            blobId,
            std::move(blockList),
            CloneCompressionInfo(compressionInfo),
            TMixedBlobStats {
                rebaseResult.GarbageBlocksCount,
                rebaseResult.CheckpointBlocksCount
            });
        TABLET_VERIFY(added);
    }

    InvalidateReadAheadCache(blocks[0].NodeId);

    return {
        .GarbageBlocksCount = rebaseResult.GarbageBlocksCount,
        .NewBlob = true
    };
}

void TIndexTabletState::DeleteMixedBlocks(
    IIndexTabletDatabase& db,
    const TPartialBlobId& blobId,
    const TVector<TBlock>& blocks)
{
    ui32 rangeId = GetMixedRangeIndex(blocks);

    DeleteMixedBlocks(db, rangeId, blobId, blocks);

    AddGarbageBlob(db, blobId);
}

TDeleteMixedBlocksResult TIndexTabletState::DeleteMixedBlocks(
    IIndexTabletDatabase& db,
    ui32 rangeId,
    const TPartialBlobId& blobId,
    const TVector<TBlock>& blocks)
{
    TMixedBlobStats stats;

    bool removed = Impl->MixedBlocks.RemoveBlocks(rangeId, blobId, &stats);
    TABLET_VERIFY(removed);

    if (stats.GarbageBlocksCount) {
        DecrementGarbageBlocksCount(db, stats.GarbageBlocksCount);
    }
    if (stats.CheckpointBlocksCount) {
        DecrementCheckpointBlocksCount(db, stats.CheckpointBlocksCount);
    }

    db.DeleteMixedBlocks(rangeId, blobId);

    DecrementMixedBlobsCount(db);
    DecrementMixedBlocksCount(db, blocks.size());

    return {.GarbageBlocksCount = stats.GarbageBlocksCount};
}

TRebaseResult TIndexTabletState::RebaseMixedBlocks(TVector<TBlock>& blocks) const
{
    return RebaseBlocks(
        blocks,
        GetCurrentCommitId(),
        [this](ui64 nodeId, ui64 commitId)
        { return Impl->Checkpoints.FindCheckpoint(nodeId, commitId); },
        [this](ui64 nodeId, ui32 blockIndex)
        {
            return IntersectsWithFresh(
                Impl->FreshBytes,
                Impl->FreshBlocks,
                GetBlockSize(),
                nodeId,
                blockIndex
            );
        });
}

TVector<TMixedBlobMeta> TIndexTabletState::GetBlobsForCompaction(ui32 rangeId) const
{
    auto blobs = Impl->MixedBlocks.GetBlobsForCompaction(rangeId);
    for (auto& blob: blobs) {
        Impl->LargeBlocks.ApplyDeletionMarkers(blob.Blocks);
        RebaseMixedBlocks(blob.Blocks);
    }
    return blobs;
}

TMixedBlobMeta TIndexTabletState::FindBlob(ui32 rangeId, TPartialBlobId blobId) const
{
    return Impl->MixedBlocks.FindBlob(rangeId, blobId);
}

void TIndexTabletState::MarkMixedBlocksDeleted(
    IIndexTabletDatabase& db,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    ui32 blocksCount)
{
    ui32 rangeId = GetMixedRangeIndex(nodeId, blockIndex, blocksCount);

    db.WriteDeletionMarkers(
        rangeId,
        nodeId,
        commitId,
        blockIndex,
        blocksCount);

    // XXX consider incrementing deletion marker count by 1, not by blocksCount
    IncrementDeletionMarkersCount(db, blocksCount);

    if (Impl->MixedBlocks.IsLoaded(rangeId)) {
        if (commitId == GetCurrentCommitId()) {
            Impl->MixedBlocks.AddDeletionMarker(
                rangeId,
                {nodeId, commitId, blockIndex, blocksCount}
            );
        } else {
            TABLET_VERIFY(commitId < GetCurrentCommitId());
            Impl->MixedBlocks.AddDeletionMarkerOutOfOrder(
                rangeId,
                {nodeId, commitId, blockIndex, blocksCount}
            );
        }
    }

    const auto stats = GetCompactionStats(rangeId);
    db.WriteCompactionMap(
        rangeId,
        stats.BlobsCount,
        stats.DeletionsCount + blocksCount,
        stats.GarbageBlocksCount);
    UpdateCompactionMap(
        rangeId,
        stats.BlobsCount,
        stats.DeletionsCount + blocksCount,
        stats.GarbageBlocksCount,
        false /* compacted */);

    InvalidateReadAheadCache(nodeId);
}

bool TIndexTabletState::UpdateBlockLists(
    IIndexTabletDatabase& db,
    TMixedBlobMeta& blob)
{
    const auto rangeId = GetMixedRangeIndex(blob.Blocks);
    DeleteMixedBlocks(db, rangeId, blob.BlobId, blob.Blocks);
    return WriteMixedBlocks(
        db,
        rangeId,
        blob.BlobId,
        blob.Blocks,
        blob.CompressionInfo.get()).NewBlob;
}

ui32 TIndexTabletState::CleanupBlockDeletions(
    IIndexTabletDatabase& db,
    ui32 rangeId,
    NProto::TProfileLogRequestInfo& profileLogRequest)
{
    auto affectedBlobs =
        Impl->MixedBlocks.ApplyDeletionMarkersAndGetMetas(rangeId);

    ui64 removedBlobs = 0;
    ui32 deletedGarbageBlocksCount = 0;
    ui32 newGarbageBlocksCount = 0;
    TVector<TMixedBlobMeta> updatedBlobs;
    for (auto& blob: affectedBlobs) {
        const bool affected =
            Impl->LargeBlocks.ApplyDeletionMarkers(blob.BlobMeta.Blocks);
        if (!blob.Affected && !affected) {
            // small optimization - not rewriting blob metas for the blobs that
            // were not affected by deletion markers
            continue;
        }

        auto deleteBlocksResult = DeleteMixedBlocks(
            db,
            rangeId,
            blob.BlobMeta.BlobId,
            blob.BlobMeta.Blocks);

        auto writeBlocksResult = WriteMixedBlocks(
            db,
            rangeId,
            blob.BlobMeta.BlobId,
            blob.BlobMeta.Blocks,
            blob.BlobMeta.CompressionInfo.get());

        deletedGarbageBlocksCount += deleteBlocksResult.GarbageBlocksCount;
        newGarbageBlocksCount += writeBlocksResult.GarbageBlocksCount;

        if (!writeBlocksResult.NewBlob) {
            ++removedBlobs;
        }

        updatedBlobs.emplace_back(std::move(blob.BlobMeta));
    }

    if (PriorityRangesForCleanup) {
        const auto& pr = PriorityRangesForCleanup.front();
        if (pr.RangeId == rangeId) {
            // TODO(#1923): think about checkpoints once more
            Impl->LargeBlocks.MarkProcessed(
                pr.NodeId,
                GetCurrentCommitId(),
                pr.BlockIndex,
                pr.BlockCount);

            PriorityRangesForCleanup.pop_front();
        }
    }

    AddBlobsInfo(GetBlockSize(), updatedBlobs, profileLogRequest);

    auto deletionMarkers = Impl->MixedBlocks.ExtractDeletionMarkers(rangeId);

    ui32 deletionMarkerCount = 0;
    for (const auto& deletionMarker: deletionMarkers) {
        db.DeleteDeletionMarker(
            rangeId,
            deletionMarker.NodeId,
            deletionMarker.CommitId,
            deletionMarker.BlockIndex);

        deletionMarkerCount += deletionMarker.BlockCount;
    }

    DecrementDeletionMarkersCount(db, deletionMarkerCount);
    UpdateMinDeletionMarkersCountSinceTabletStart();

    auto largeDeletionMarkers =
        Impl->LargeBlocks.ExtractProcessedDeletionMarkers();
    ui32 largeDeletionMarkerCount = 0;
    for (const auto& deletionMarker: largeDeletionMarkers) {
        db.DeleteLargeDeletionMarker(
            deletionMarker.NodeId,
            deletionMarker.CommitId,
            deletionMarker.BlockIndex);

        largeDeletionMarkerCount += deletionMarker.BlockCount;
    }

    DecrementLargeDeletionMarkersCount(db, largeDeletionMarkerCount);

    auto stats = GetCompactionStats(rangeId);
    // FIXME: return SafeDecrement after NBS-4475
    if (stats.BlobsCount > removedBlobs) {
        stats.BlobsCount = stats.BlobsCount - removedBlobs;
        if (stats.GarbageBlocksCount > deletedGarbageBlocksCount) {
            stats.GarbageBlocksCount -= deletedGarbageBlocksCount;
            stats.GarbageBlocksCount += newGarbageBlocksCount;
        } else {
            stats.GarbageBlocksCount = newGarbageBlocksCount;
        }
    } else {
        stats.BlobsCount = 0;
        stats.GarbageBlocksCount = 0;
    }
    stats.DeletionsCount = 0;

    db.WriteCompactionMap(
        rangeId,
        stats.BlobsCount,
        stats.DeletionsCount,
        stats.GarbageBlocksCount);
    UpdateCompactionMap(
        rangeId,
        stats.BlobsCount,
        stats.DeletionsCount,
        stats.GarbageBlocksCount,
        false /* compacted */);

    AddCompactionRange(
        GetCurrentCommitId(),
        rangeId,
        stats.BlobsCount,
        stats.DeletionsCount,
        stats.GarbageBlocksCount,
        profileLogRequest);

    return deletionMarkerCount;
}

void TIndexTabletState::RewriteMixedBlocks(
    IIndexTabletDatabase& db,
    ui32 rangeId,
    /*const*/ TMixedBlobMeta& blob,
    const TMixedBlobStats& stats)
{
    if (stats.GarbageBlocksCount) {
        DecrementGarbageBlocksCount(db, stats.GarbageBlocksCount);
    }
    if (stats.CheckpointBlocksCount) {
        DecrementCheckpointBlocksCount(db, stats.CheckpointBlocksCount);
    }

    db.DeleteMixedBlocks(rangeId, blob.BlobId);

    Impl->MixedBlocks.ApplyDeletionMarkers(GetRangeIdHasher(), blob.Blocks);
    Impl->LargeBlocks.ApplyDeletionMarkers(blob.Blocks);

    auto rebaseResult = RebaseMixedBlocks(blob.Blocks);

    if (!rebaseResult.LiveBlocksCount) {
        DeleteMixedBlocks(db, blob.BlobId, blob.Blocks);

        return;
    }

    if (rebaseResult.GarbageBlocksCount) {
        IncrementGarbageBlocksCount(db, rebaseResult.GarbageBlocksCount);
    }
    if (rebaseResult.CheckpointBlocksCount) {
        IncrementCheckpointBlocksCount(db, rebaseResult.CheckpointBlocksCount);
    }

    for (ui64 checkpointId: rebaseResult.UsedCheckpoints) {
        AddCheckpointBlob(db, checkpointId, rangeId, blob.BlobId);
    }

    auto blockList = TBlockList::EncodeBlocks(blob.Blocks, GetAllocator(EAllocatorTag::BlockList));

    db.WriteMixedBlocks(
        rangeId,
        blob.BlobId,
        blockList,
        rebaseResult.GarbageBlocksCount,
        rebaseResult.CheckpointBlocksCount,
        blob.CompressionInfo.get());

    if (Impl->MixedBlocks.IsLoaded(rangeId)) {
        bool removed = Impl->MixedBlocks.RemoveBlocks(rangeId, blob.BlobId);
        TABLET_VERIFY(removed);

        bool added = Impl->MixedBlocks.AddBlocks(
            rangeId,
            blob.BlobId,
            std::move(blockList),
            CloneCompressionInfo(blob.CompressionInfo.get()),
            TMixedBlobStats {
                rebaseResult.GarbageBlocksCount,
                rebaseResult.CheckpointBlocksCount
            });
        TABLET_VERIFY(added);
    }
}

ui32 TIndexTabletState::GetMixedRangeIndex(ui64 nodeId, ui32 blockIndex) const
{
    TABLET_VERIFY(Impl->RangeIdHasher);

    return NStorage::GetMixedRangeIndex(
        *Impl->RangeIdHasher,
        nodeId,
        blockIndex);
}

ui32 TIndexTabletState::GetMixedRangeIndex(
    ui64 nodeId,
    ui32 blockIndex,
    ui32 blocksCount) const
{
    TABLET_VERIFY(Impl->RangeIdHasher);

    return NStorage::GetMixedRangeIndex(
        *Impl->RangeIdHasher,
        nodeId,
        blockIndex,
        blocksCount);
}

ui32 TIndexTabletState::GetMixedRangeIndex(const TVector<TBlock>& blocks) const
{
    TABLET_VERIFY(Impl->RangeIdHasher);

    return NStorage::GetMixedRangeIndex(*Impl->RangeIdHasher, blocks);
}

const IBlockLocation2RangeIndex& TIndexTabletState::GetRangeIdHasher() const
{
    TABLET_VERIFY(Impl->RangeIdHasher);

    return *Impl->RangeIdHasher;
}

ui32 TIndexTabletState::GetBlockGroupSize() const
{
    return GetRangeIdHasher().GetBlockGroupSize();
}

ui32 TIndexTabletState::CalculateMixedIndexRangeGarbageBlockCount(
    ui32 rangeId) const
{
    return Impl->MixedBlocks.CalculateGarbageBlockCount(rangeId);
}


TBlobMetaMapStats TIndexTabletState::GetBlobMetaMapStats() const
{
    return Impl->MixedBlocks.GetBlobMetaMapStats();
}


////////////////////////////////////////////////////////////////////////////////
// LargeBlocks

void TIndexTabletState::FindLargeBlocks(
    ILargeBlockVisitor& visitor,
    ui64 nodeId,
    ui64 commitId,
    ui32 blockIndex,
    ui32 blocksCount) const
{
    Impl->LargeBlocks.FindBlocks(
        visitor,
        nodeId,
        commitId,
        blockIndex,
        blocksCount);
}

////////////////////////////////////////////////////////////////////////////////
// Garbage

void TIndexTabletState::LoadGarbage(
    const TVector<TPartialBlobId>& newBlobs,
    const TVector<TPartialBlobId>& garbageBlobs)
{
    for (const auto& blobId: newBlobs) {
        bool added = Impl->GarbageQueue.AddNewBlob(blobId);
        TABLET_VERIFY(added);
    }

    for (const auto& blobId: garbageBlobs) {
        bool added = Impl->GarbageQueue.AddGarbageBlob(blobId);
        TABLET_VERIFY(added);
    }
}

void TIndexTabletState::AcquireCollectBarrier(ui64 commitId)
{
    Impl->GarbageQueue.AcquireCollectBarrier(commitId);
}

// returns true if the barrier was present
bool TIndexTabletState::TryReleaseCollectBarrier(ui64 commitId)
{
    return Impl->GarbageQueue.TryReleaseCollectBarrier(commitId);
}

bool TIndexTabletState::IsCollectBarrierAcquired(ui64 commitId) const
{
    return Impl->GarbageQueue.IsCollectBarrierAcquired(commitId);
}

ui64 TIndexTabletState::GetCollectCommitId() const
{
    // should not collect after any barrier
    return Min(
        GetCurrentCommitId() - 1,
        Impl->GarbageQueue.GetCollectCommitId());
}

void TIndexTabletState::AddNewBlob(
    IIndexTabletDatabase& db,
    const TPartialBlobId& blobId)
{
    bool added = Impl->GarbageQueue.AddNewBlob(blobId);
    TABLET_VERIFY(added);

    db.WriteNewBlob(blobId);
    IncrementGarbageQueueSize(db, blobId.BlobSize());
}

void TIndexTabletState::AddGarbageBlob(
    IIndexTabletDatabase& db,
    const TPartialBlobId& blobId)
{
    bool added = Impl->GarbageQueue.AddGarbageBlob(blobId);
    TABLET_VERIFY(added);

    db.WriteGarbageBlob(blobId);
    IncrementGarbageQueueSize(db, blobId.BlobSize());
}

TVector<TPartialBlobId> TIndexTabletState::GetNewBlobs(ui64 collectCommitId) const
{
    return Impl->GarbageQueue.GetNewBlobs(collectCommitId);
}

TVector<TPartialBlobId> TIndexTabletState::GetGarbageBlobs(ui64 collectCommitId) const
{
    return Impl->GarbageQueue.GetGarbageBlobs(collectCommitId);
}

void TIndexTabletState::DeleteGarbage(
    IIndexTabletDatabase& db,
    ui64 collectCommitId,
    const TVector<TPartialBlobId>& newBlobs,
    const TVector<TPartialBlobId>& garbageBlobs)
{
    SetLastCollectCommitId(db, collectCommitId);

    ui64 blobSizeSum = 0;

    for (const auto& blobId: newBlobs) {
        bool removed = Impl->GarbageQueue.RemoveNewBlob(blobId);
        TABLET_VERIFY(removed);

        db.DeleteNewBlob(blobId);

        blobSizeSum += blobId.BlobSize();
    }

    for (const auto& blobId: garbageBlobs) {
        bool removed = Impl->GarbageQueue.RemoveGarbageBlob(blobId);
        TABLET_VERIFY(removed);

        db.DeleteGarbageBlob(blobId);

        blobSizeSum += blobId.BlobSize();
    }

    DecrementGarbageQueueSize(db, blobSizeSum);
}

////////////////////////////////////////////////////////////////////////////////
// Compaction

void TIndexTabletState::UpdateCompactionMap(
    ui32 rangeId,
    ui32 blobsCount,
    ui32 deletionsCount,
    ui32 garbageBlocksCount,
    bool compacted)
{
    Impl->CompactionMap.Update(
        rangeId,
        blobsCount,
        deletionsCount,
        garbageBlocksCount,
        compacted);
}

TCompactionStats TIndexTabletState::GetCompactionStats(ui32 rangeId) const
{
    return Impl->CompactionMap.Get(rangeId);
}

TCompactionCounter TIndexTabletState::GetRangeToCompact() const
{
    return Impl->CompactionMap.GetTopCompactionScore();
}

TCompactionCounter TIndexTabletState::GetRangeToCleanup() const
{
    return Impl->CompactionMap.GetTopCleanupScore();
}

TCompactionCounter TIndexTabletState::GetRangeToCompactByGarbage() const
{
    return Impl->CompactionMap.GetTopGarbageScore();
}

TMaybe<TIndexTabletState::TPriorityRange>
TIndexTabletState::NextPriorityRangeForCleanup() const
{
    if (PriorityRangesForCleanup.empty()
            && GetLargeDeletionMarkersCount()
                >= LargeDeletionMarkersCleanupThreshold)
    {
        auto one = Impl->LargeBlocks.GetOne();
        SplitRange(
            one.BlockIndex,
            one.BlockCount,
            GetBlockGroupSize(),
            [&] (ui32 blockOffset, ui32 blocksCount) {
                PriorityRangesForCleanup.push_back({
                    one.NodeId,
                    one.BlockIndex + blockOffset,
                    blocksCount,
                    GetMixedRangeIndex(
                        one.NodeId,
                        one.BlockIndex + blockOffset)});
            });
    }

    if (PriorityRangesForCleanup) {
        return PriorityRangesForCleanup.front();
    }

    return {};
}

ui32 TIndexTabletState::GetPriorityRangeCount() const
{
    return PriorityRangesForCleanup.size();
}

TCompactionMapStats TIndexTabletState::GetCompactionMapStats(ui32 topSize) const
{
    return Impl->CompactionMap.GetStats(topSize);
}

TVector<ui32> TIndexTabletState::GetNonEmptyCompactionRanges() const
{
    return Impl->CompactionMap.GetNonEmptyCompactionRanges();
}

TVector<ui32> TIndexTabletState::GetAllCompactionRanges() const
{
    return Impl->CompactionMap.GetAllCompactionRanges();
}

TVector<TCompactionRangeInfo> TIndexTabletState::GetTopRangesByCompactionScore(
    ui32 topSize) const
{
    return Impl->CompactionMap.GetTopRangesByCompactionScore(topSize);
}

TVector<TCompactionRangeInfo> TIndexTabletState::GetTopRangesByCleanupScore(
    ui32 topSize) const
{
    return Impl->CompactionMap.GetTopRangesByCleanupScore(topSize);
}

TVector<TCompactionRangeInfo> TIndexTabletState::GetTopRangesByGarbageScore(
    ui32 topSize) const
{
    return Impl->CompactionMap.GetTopRangesByGarbageScore(topSize);
}

void TIndexTabletState::LoadCompactionMap(
    const TVector<TCompactionRangeInfo>& compactionMap)
{
    Impl->CompactionMap.Update(compactionMap);
}

TString TIndexTabletState::EnqueueForcedRangeOperation(
    TEvIndexTabletPrivate::EForcedRangeOperationMode mode,
    TVector<ui32> ranges,
    TString operationId)
{
    if (operationId.empty()) {
        operationId = CreateGuidAsString();
    }
    PendingForcedOperations.emplace_back(
        TPendingForcedRangeOperation(mode, std::move(ranges), operationId));
    return operationId;
}

TString TIndexTabletState::EnqueueForcedTabletOperation(
    TEvIndexTabletPrivate::EForcedTabletOperationMode mode,
    TString operationId)
{
    if (!operationId) {
        operationId = CreateGuidAsString();
    }
    PendingForcedOperations.emplace_back(
        TPendingForcedTabletOperation(mode, operationId));
    return operationId;
}

TMaybe<TIndexTabletState::TPendingForcedOperation>
TIndexTabletState::DequeueForcedOperation()
{
    if (PendingForcedOperations.empty()) {
        return {};
    }

    auto op = std::move(PendingForcedOperations.back());
    PendingForcedOperations.pop_back();

    return op;
}

TIndexTabletState::TForcedRangeOperationState*
TIndexTabletState::StartForcedRangeOperation(
    TEvIndexTabletPrivate::EForcedRangeOperationMode mode,
    TVector<ui32> ranges,
    TString operationId)
{
    if (ForcedOperationState.Defined()) {
        ReportForcedOperationUnexpectedState("operation already running");
        return nullptr;
    }

    ForcedOperationState.ConstructInPlace(
        std::in_place_type_t<TForcedRangeOperationState>{},
        mode,
        std::move(ranges),
        std::move(operationId));
    auto* ret =
        std::get_if<TForcedRangeOperationState>(ForcedOperationState.Get());
    ret->Status = NProtoPrivate::TForcedOperationStatusResponse::E_RUNNING;
    return ret;
}

TIndexTabletState::TForcedTabletOperationState*
TIndexTabletState::StartForcedTabletOperation(
    TEvIndexTabletPrivate::EForcedTabletOperationMode mode,
    TString operationId)
{
    if (ForcedOperationState.Defined()) {
        ReportForcedOperationUnexpectedState("operation already running");
        return nullptr;
    }

    ForcedOperationState.ConstructInPlace(
        std::in_place_type_t<TForcedTabletOperationState>{},
        mode,
        std::move(operationId));
    auto* ret =
        std::get_if<TForcedTabletOperationState>(ForcedOperationState.Get());
    ret->Status = NProtoPrivate::TForcedOperationStatusResponse::E_RUNNING;
    return ret;
}

void TIndexTabletState::UpdateForcedRangeOperationProgress(ui32 current)
{
    if (!ForcedOperationState) {
        ReportForcedOperationUnexpectedState("no current operation");
        return;
    }

    auto* state =
        std::get_if<TForcedRangeOperationState>(ForcedOperationState.Get());
    if (!state) {
        ReportForcedOperationUnexpectedState("range state expected");
        return;
    }
    state->Current = Max(state->Current, current);
}

void TIndexTabletState::AbortForcedRangeOperation(
    TEvIndexTabletPrivate::EForcedRangeOperationMode mode,
    TVector<ui32> ranges,
    TString operationId,
    const NProto::TError& error)
{
    TForcedRangeOperationState state(
        mode,
        std::move(ranges),
        std::move(operationId));
    state.Status =
        HasError(error)
            ? NProtoPrivate::TForcedOperationStatusResponse::E_FAILED
            : NProtoPrivate::TForcedOperationStatusResponse::E_COMPLETED;
    state.Error = error;
    CompletedForcedOperations.push_back(state);
}

void TIndexTabletState::CompleteForcedOperation(const NProto::TError& error)
{
    if (!ForcedOperationState) {
        ReportForcedOperationUnexpectedState("no current operation");
        return;
    }

    // clang-format off
    const auto onSuccess = TOverloaded{
        [&](TForcedRangeOperationState& state)
        {
            state.Current = state.RangesToCompact.size();
        },
        [&](TForcedTabletOperationState&)
        {}
    };
    // clang-format on

    const bool failed = HasError(error);

    using TStatus = NProtoPrivate::TForcedOperationStatusResponse;
    std::visit(
        [&](auto& state)
        {
            state.Error = error;
            state.Status = failed ? TStatus::E_FAILED : TStatus::E_COMPLETED;
            if (!failed) {
                onSuccess(state);
            }
        },
        *ForcedOperationState);
    CompletedForcedOperations.push_back(*ForcedOperationState);
    ForcedOperationState.Clear();
}

auto TIndexTabletState::FindForcedOperation(
    const TString& operationId) const -> const TForcedOperationState*
{
    auto checkId = [&operationId](const TForcedOperationState& state)
    {
        return std::visit(
            [&operationId](const auto& state)
            { return state.OperationId == operationId; },
            state);
    };

    if (ForcedOperationState && checkId(*ForcedOperationState.Get())) {
        return ForcedOperationState.Get();
    }

    for (const auto& op: CompletedForcedOperations) {
        if (checkId(op)) {
            return &op;
        }
    }

    return nullptr;
}

bool TIndexTabletState::IsForcedRangeOperationPending(
    const TString& operationId) const
{
    for (auto const& op: PendingForcedOperations) {
        const auto& opId = std::visit(
            [](const auto& op) -> const TString& { return op.OperationId; },
            op);
        if (opId == operationId) {
            return true;
        }
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////
// ReadAhead

bool TIndexTabletState::TryFillDescribeResult(
    ui64 nodeId,
    ui64 handle,
    ui64 commitId,
    const TByteRange& range,
    NProtoPrivate::TDescribeDataResponse* response)
{
    if (Impl->CacheReadBypass.ShouldBypassRead(nodeId, commitId, range)) {
        return false;
    }

    return Impl->ReadAheadCache.TryFillResult(nodeId, handle, range, response);
}

TMaybe<TByteRange> TIndexTabletState::RegisterDescribe(
    ui64 nodeId,
    ui64 handle,
    const TByteRange inputRange)
{
    return Impl->ReadAheadCache.RegisterDescribe(nodeId, handle, inputRange);
}

void TIndexTabletState::InvalidateReadAheadCache(ui64 nodeId)
{
    Impl->ReadAheadCache.InvalidateCache(nodeId);
}

void TIndexTabletState::RegisterReadAheadResult(
    ui64 nodeId,
    ui64 handle,
    const TByteRange& range,
    const NProtoPrivate::TDescribeDataResponse& result)
{
    Impl->ReadAheadCache.RegisterResult(nodeId, handle, range, result);
}

TReadAheadCacheStats TIndexTabletState::CalculateReadAheadCacheStats() const
{
    return Impl->ReadAheadCache.GetStats();
}

////////////////////////////////////////////////////////////////////////////////
// Balancing

NProto::TError TIndexTabletState::SelectShard(
    NProto::ENodeType nodeType,
    ui64 parentNodeId,
    ui64 fileSize,
    TString* shardId)
{
    auto* balancer = Impl->ShardBalancer.get();
    if (nodeType == NProto::E_REGULAR_NODE && Impl->FileShardBalancer) {
        balancer = Impl->FileShardBalancer.get();
    }

    // ShardNo is used as a hint to the shard balancer. The balancer uses this
    // hint to calculate a set of shards for parentNodeId.
    return balancer->SelectShard(
        fileSize,
        shardId,
        ExtractShardNo(parentNodeId) /*hint*/);
}

NProto::TError TIndexTabletState::UpdateShardBalancer(
    const TVector<TShardStats>& stats)
{
    std::optional<ui64> desiredFreeSpaceReserve;
    std::optional<ui64> minFreeSpaceReserve;
    // TODO: remove this code when all the file systems will be switched to
    // strict mode (https://github.com/ydb-platform/nbs/issues/4485, assigned to
    // https://github.com/ruslan-gar)
    if (GetFileSystem().GetStrictFileSystemSizeEnforcementEnabled()) {
        desiredFreeSpaceReserve = 0;
        minFreeSpaceReserve = 0;
    }

    if (!Impl->FileShardBalancer) {
        return Impl->ShardBalancer->Update(
            stats,
            desiredFreeSpaceReserve,
            minFreeSpaceReserve);
    }

    // TODO(#8034): switch to shard topology
    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();
    const auto fileShardIds = GetFileShardIds(GetFileSystem());
    THashSet<TString> fileShardIdSet(fileShardIds.begin(), fileShardIds.end());
    TVector<TShardStats> filteredStats;
    TVector<TShardStats> fileShardStats;
    for (ui32 i = 0; i < Min<ui32>(shardIds.size(), stats.size()); ++i) {
        if (fileShardIdSet.contains(shardIds[i])) {
            fileShardStats.push_back(stats[i]);
        } else {
            filteredStats.push_back(stats[i]);
        }
    }

    auto e = Impl->ShardBalancer->Update(
        filteredStats,
        desiredFreeSpaceReserve,
        minFreeSpaceReserve);
    if (HasError(e)) {
        return e;
    }

    return Impl->FileShardBalancer->Update(
        fileShardStats,
        desiredFreeSpaceReserve,
        minFreeSpaceReserve);
}

TString TIndexTabletState::DescribeShardBalancers() const
{
    TStringBuilder ret;
    ret << Impl->ShardBalancer->Describe();

    if (Impl->FileShardBalancer) {
        ret << " File shard balancer: " << Impl->FileShardBalancer->Describe();
    }

    return ret;
}

}   // namespace NCloud::NFileStore::NStorage
