#include "cleanup_queue.h"

#include <util/generic/algorithm.h>
#include <util/generic/set.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage::NPartition {

////////////////////////////////////////////////////////////////////////////////

namespace {

ui32 GetLogicalBlocksCount(const TCleanupQueueItem& item, ui64 blockSize)
{
    if (item.LogicalBlocksCount) {
        return *item.LogicalBlocksCount;
    }

    Y_DEBUG_ABORT_UNLESS(
        blockSize && item.BlobId.BlobSize() % blockSize == 0,
        "LogicalBlocksCount is required when blob size is not divisible by "
        "block size");
    return item.BlobId.BlobSize() / blockSize;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

struct TCleanupQueue::TImpl
{
    struct TLess
    {
        bool operator ()(const TCleanupQueueItem& l, const TCleanupQueueItem& r) const
        {
            return std::forward_as_tuple(l.CommitId, l.BlobId)
                <  std::forward_as_tuple(r.CommitId, r.BlobId);
        }
    };

    TSet<TCleanupQueueItem, TLess> Items;
    THashSet<TPartialBlobId, TPartialBlobIdHash> BlobIds;

    bool Add(const TCleanupQueueItem& item)
    {
        bool result = BlobIds.insert(item.BlobId).second;
        if (result) {
            bool inserted = Items.insert(item).second;
            Y_DEBUG_ABORT_UNLESS(inserted);
        }

        return result;
    }

    std::optional<ui32> Remove(const TCleanupQueueItem& item, ui64 blockSize)
    {
        auto itBlob = BlobIds.find(item.BlobId);
        if (itBlob == BlobIds.end()) {
            Y_DEBUG_ABORT_UNLESS(!Items.contains(item));
            return std::nullopt;
        }

        auto itItem = Items.find(item);
        if (itItem == Items.end()) {
            return std::nullopt;
        }

        const ui32 blocks = GetLogicalBlocksCount(*itItem, blockSize);
        BlobIds.erase(itBlob);
        Items.erase(itItem);
        return blocks;
    }

    bool HasBlob(const TPartialBlobId& blobId) const
    {
        return BlobIds.contains(blobId);
    }

    size_t GetCount(ui64 toCommitId) const
    {
        if (toCommitId == InvalidCommitId) {
            return Items.size();
        }

        return GetCount(0, TPartialBlobId(0, 0), toCommitId, Max<size_t>());
    }

    size_t GetCount(
        ui64 fromCommitId,
        const TPartialBlobId& fromBlobId,
        ui64 toCommitId,
        size_t limit) const
    {
        auto it = Items.upper_bound(TCleanupQueueItem{
            .BlobId = fromBlobId,
            .CommitId = fromCommitId,
            .BlobMeta = {},
            .LogicalBlocksCount = std::nullopt});

        size_t result = 0;
        for (; it != Items.end() && result < limit; ++it) {
            if (it->CommitId > toCommitId) {
                break;
            }
            ++result;
        }
        return result;
    }

    TVector<TCleanupQueueItem> GetItems(ui64 toCommitId, size_t limit) const
    {
        return GetItems(0, TPartialBlobId(0, 0), toCommitId, limit);
    }

    TVector<TCleanupQueueItem> GetItems(
        ui64 fromCommitId,
        const TPartialBlobId& fromBlobId,
        ui64 toCommitId,
        size_t limit) const
    {
        auto it = Items.upper_bound(TCleanupQueueItem{
            .BlobId = fromBlobId,
            .CommitId = fromCommitId,
            .BlobMeta = {},
            .LogicalBlocksCount = std::nullopt});

        TVector<TCleanupQueueItem> result;
        for (; it != Items.end(); ++it) {
            if (it->CommitId > toCommitId) {
                break;
            }
            result.emplace_back(*it);
            if (result.size() == limit) {
                break;
            }
        }
        return result;
    }
};

////////////////////////////////////////////////////////////////////////////////

TCleanupQueue::TCleanupQueue(ui64 blockSize, TVector<ui32> mixedChannels)
    : Impl(new TImpl())
    , BlockSize(blockSize)
    , MixedChannels(std::move(mixedChannels))
{
    Sort(MixedChannels);
}

TCleanupQueue::~TCleanupQueue()
{}

bool TCleanupQueue::Add(const TCleanupQueueItem& item)
{
    bool result = Impl->Add(item);
    if (result) {
        const ui32 blocks = GetLogicalBlocksCount(item, BlockSize);
        QueueBytes += item.BlobId.BlobSize();
        QueueBlocks += blocks;
        const bool isMixed = BinarySearch(
            MixedChannels.begin(),
            MixedChannels.end(),
            item.BlobId.Channel());
        if (isMixed) {
            QueueMixedBytes += item.BlobId.BlobSize();
            QueueMixedBlocks += blocks;
        }
    }
    return result;
}

bool TCleanupQueue::Add(const TVector<TCleanupQueueItem>& items)
{
    for (const auto& item: items) {
        bool result = Add(item);
        if (!result) {
            return false;
        }
    }
    return true;
}

bool TCleanupQueue::Remove(const TCleanupQueueItem& item)
{
    const auto blocks = Impl->Remove(item, BlockSize);
    if (blocks) {
        QueueBytes -= item.BlobId.BlobSize();
        QueueBlocks -= *blocks;
        const bool isMixed = BinarySearch(
            MixedChannels.begin(),
            MixedChannels.end(),
            item.BlobId.Channel());
        if (isMixed) {
            QueueMixedBytes -= item.BlobId.BlobSize();
            QueueMixedBlocks -= *blocks;
        }
    }
    return blocks.has_value();
}

bool TCleanupQueue::HasBlob(const TPartialBlobId& blobId) const
{
    return Impl->HasBlob(blobId);
}

size_t TCleanupQueue::GetCount(ui64 toCommitId) const
{
    return Impl->GetCount(toCommitId);
}

size_t TCleanupQueue::GetCount(
    ui64 fromCommitId,
    const TPartialBlobId& fromBlobId,
    ui64 toCommitId,
    size_t limit) const
{
    return Impl->GetCount(fromCommitId, fromBlobId, toCommitId, limit);
}

TVector<TCleanupQueueItem> TCleanupQueue::GetItems(
    ui64 toCommitId,
    size_t limit) const
{
    return Impl->GetItems(toCommitId, limit);
}

TVector<TCleanupQueueItem> TCleanupQueue::GetItems(
    ui64 fromCommitId,
    const TPartialBlobId& fromBlobId,
    ui64 toCommitId,
    size_t limit) const
{
    return Impl->GetItems(fromCommitId, fromBlobId, toCommitId, limit);
}

ui64 TCleanupQueue::GetQueueBytes() const
{
    return QueueBytes;
}

ui64 TCleanupQueue::GetQueueBlocks() const
{
    return QueueBlocks;
}

ui64 TCleanupQueue::GetQueueMixedBytes() const
{
    return QueueMixedBytes;
}

ui64 TCleanupQueue::GetQueueMixedBlocks() const
{
    return QueueMixedBlocks;
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
