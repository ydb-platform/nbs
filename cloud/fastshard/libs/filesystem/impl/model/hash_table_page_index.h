#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_bitmap.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// page index layout

constexpr ui32 PageIndexLayoutMinVersion = 1;
constexpr ui32 PageIndexLayoutVersion = 1;

constexpr ui64 PageClusterPageCount = 8;
constexpr ui64 NodePageClusterSlotSize = 24;

// Spare slots so the index is not full when the data area is.
constexpr ui64 PageIndexSpareSlotShare = 16;
constexpr ui64 MaxSpacePerStorageGroup = 100_GB;
constexpr ui64 MaxNodePageClusterTableSlotCount =
    MaxSpacePerStorageGroup / (PageClusterPageCount * DefaultBlockSize);
constexpr ui64 MaxNodePageClusterTableSize =
    MaxNodePageClusterTableSlotCount * NodePageClusterSlotSize;
constexpr ui64 InvalidStoragePageClusterId = Max<ui64>();

static_assert(MaxNodePageClusterTableSize == 75_MB);

struct TNodePageClusterKey
{
    ui64 NodeId;
    ui64 PageClusterId;

    bool operator==(const TNodePageClusterKey& rhs) const
    {
        return NodeId == rhs.NodeId && PageClusterId == rhs.PageClusterId;
    }
};

struct TNodePageClusterSlot
{
    TNodePageClusterKey Key;
    ui64 StoragePageClusterId;
};

static_assert(sizeof(TNodePageClusterSlot) <= NodePageClusterSlotSize);

////////////////////////////////////////////////////////////////////////////////

struct TLoggingContext
{
    TString FileSystemId;
    TString Name;
    ui64 NodeId = 0;
    ui64 Handle = 0;
    TVector<ui64> PageClusterIds;
    TVector<ui64> StoragePageClusterIds;

    /**
     * @return - Description of the context for the log messages.
     */
    [[nodiscard]] TString Describe() const;
};

////////////////////////////////////////////////////////////////////////////////

/**
 * Calculates the number of the page clusters in the data area of a storage
 * group.
 *
 * @param expectedGroupCapacity - Expected capacity of the storage group.
 * @param pageSize - Page size.
 * @return - Number of the page clusters.
 */
[[nodiscard]] ui64 CalcPageClusterCount(
    ui64 expectedGroupCapacity,
    ui64 pageSize);

////////////////////////////////////////////////////////////////////////////////

using THashTablePageIndexBase =
    TComponentBase<PageIndexLayoutMinVersion, PageIndexLayoutVersion>;
class THashTablePageIndex: public THashTablePageIndexBase
{
private:
    using THt = TPersistentHashTable<TNodePageClusterKey, TNodePageClusterSlot>;
    std::unique_ptr<THt> Slots;

public:
    /**
     * Calculates the number of the pages occupied by the index.
     *
     * @param expectedGroupCapacity - Expected capacity of the storage group.
     * @param pageSize - Page size.
     * @return - Number of the pages.
     */
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 expectedGroupCapacity,
        ui32 pageSize);

    /**
     * Initializes the index over the pages starting at firstPageNo.
     *
     * @param expectedGroupCapacity - Expected capacity of the storage group.
     * @param firstPageNo - First page of the index.
     * @param pageStore - Page store.
     * @return - Number of the pages occupied by the index.
     */
    ui64 Init(
        ui64 expectedGroupCapacity,
        ui64 firstPageNo,
        IPageStorePtr pageStore);

    /**
     * @return - Number of the slots.
     */
    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    /**
     * Maps a node page cluster to a storage page cluster.
     *
     * @param slot - Mapping.
     * @param writeContext - Write context.
     * @return - Error.
     */
    NProto::TError Put(TNodePageClusterSlot slot, TWriteContext& writeContext);

    /**
     * Removes the mapping of a node page cluster.
     *
     * @param key - Node page cluster.
     * @param writeContext - Write context.
     * @param slot - (out) Removed mapping.
     * @return - Error, E_FS_NOENT if there is no mapping.
     */
    NProto::TError Delete(
        const TNodePageClusterKey& key,
        TWriteContext& writeContext,
        TNodePageClusterSlot* slot);

    /**
     * Looks up the storage page cluster of a node page cluster.
     *
     * @param key - Node page cluster.
     * @param storagePageClusterId - (out) Storage page cluster.
     * @return - Error, E_FS_NOENT if there is no mapping.
     */
    NProto::TError GetForLookup(
        const TNodePageClusterKey& key,
        ui64* storagePageClusterId) const;

    /**
     * Looks up the storage page cluster of a node page cluster which is
     * going to be updated within writeContext.
     *
     * @param key - Node page cluster.
     * @param writeContext - Write context.
     * @param storagePageClusterId - (out) Storage page cluster.
     * @return - Error, E_FS_NOENT if there is no mapping.
     */
    NProto::TError GetForUpdate(
        const TNodePageClusterKey& key,
        TWriteContext& writeContext,
        ui64* storagePageClusterId) const;

    /**
     * Fills the page counts of the stats.
     *
     * @param stats - (out) Stats.
     * @return - Error.
     */
    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

////////////////////////////////////////////////////////////////////////////////

//
// PageAllocator format heavily depends on PageIndex format so it reports the
// same MinVersion and Version.
//

using TPageAllocatorBase =
    TComponentBase<PageIndexLayoutMinVersion, PageIndexLayoutVersion>;
class TPageAllocator: public TPageAllocatorBase
{
private:
    std::unique_ptr<TPersistentBitmap> Bitmap;
    ui64 PageClusterSize = 0;
    ui64 FirstStoragePageClusterId = 0;
    ui64 BitCount = 0;
    ui64 MetadataSize = 0;

    //
    // Pinned storage page clusters, see Pin. A pinned page cluster is not
    // allocated even if it's free. Kept in memory only: nothing is pinned
    // after a restart.
    //

    THashMap<ui64, ui32> PinCounts;

    //
    // Storage page clusters deallocated by the writes whose log records are
    // not committed yet, see AddPendingDeallocations. Such a page cluster is
    // not allocated even though it's free.
    //

    THashSet<ui64> PendingDeallocations;

public:
    /**
     * Calculates the number of the metadata pages occupied by the allocator.
     * The data area is not taken into account - unlike in Init.
     *
     * @param expectedGroupCapacity - Expected capacity of the storage group.
     * @param pageSize - Page size.
     * @return - Number of the pages.
     */
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 expectedGroupCapacity,
        ui32 pageSize);

    /**
     * Initializes the allocator over the pages starting at firstPageNo. The
     * data area follows the metadata, aligned to the page cluster size.
     *
     * @param expectedGroupCapacity - Expected capacity of the storage group.
     * @param firstPageNo - First page of the allocator.
     * @param pageStore - Page store.
     * @return - Number of the pages occupied by the allocator, the data area
     *  included.
     */
    ui64 Init(
        ui64 expectedGroupCapacity,
        ui64 firstPageNo,
        IPageStorePtr pageStore);

    /**
     * @return - Number of the page clusters in the data area.
     */
    [[nodiscard]] ui64 GetBitCount() const
    {
        return BitCount;
    }

    /**
     * @return - Size of the metadata in bytes.
     */
    [[nodiscard]] ui64 GetMetadataSize() const
    {
        return MetadataSize;
    }

    /**
     * @return - Offset of the data area in bytes.
     */
    [[nodiscard]] ui64 GetDataOffset() const
    {
        return FirstStoragePageClusterId * PageClusterSize;
    }

    /**
     * @return - Size of the data area in bytes.
     */
    [[nodiscard]] ui64 GetDataSize() const
    {
        return BitCount * PageClusterSize;
    }

    /**
     * Allocates page clusters, all or none.
     *
     * @param lc - Logging context.
     * @param pageClusterCount - Number of the page clusters to allocate.
     * @param storagePageClusterIds - (out) Allocated storage page clusters.
     * @param writeContext - Write context.
     * @return - Error.
     */
    NProto::TError Allocate(
        const TLoggingContext& lc,
        ui64 pageClusterCount,
        TVector<ui64>* storagePageClusterIds,
        TWriteContext& writeContext);

    /**
     * Deallocates page clusters, all or none. The page clusters are added to
     * writeContext.DeallocatedPageClusterIds and are not allocated within
     * the same write context.
     *
     * @param lc - Logging context.
     * @param storagePageClusterIds - Storage page clusters to deallocate.
     * @param writeContext - Write context.
     * @return - Error.
     */
    NProto::TError Deallocate(
        const TLoggingContext& lc,
        const TVector<ui64>& storagePageClusterIds,
        TWriteContext& writeContext);

    /**
     * Makes the page clusters deallocated by the write unavailable for
     * allocation until CompleteDeallocations: until the log record of the
     * write is committed, the readers find these page clusters in the
     * committed page index, so another node must not get them meanwhile.
     * Must be called once the write can't be rolled back without writing its
     * log record, before the lock under which the allocator is used is
     * released.
     *
     * @param writeContext - Write context of the write.
     */
    void AddPendingDeallocations(const TWriteContext& writeContext);

    /**
     * Makes the page clusters deallocated by the write available for
     * allocation unless they are pinned. Must be called after the log record
     * of the write is committed or rolled back.
     *
     * @param writeContext - Write context of the write.
     */
    void CompleteDeallocations(const TWriteContext& writeContext);

    /**
     * Pins a storage page cluster for a reader which has looked it up and
     * reads its pages without holding the lock under which the mapping can
     * change. If the page cluster gets deallocated, it's not allocated again
     * until it's unpinned, so the reader doesn't observe the data of another
     * node. A page cluster may be pinned several times.
     *
     * @param storagePageClusterId - Storage page cluster.
     */
    void Pin(ui64 storagePageClusterId);

    /**
     * Unpins a storage page cluster pinned by Pin. A page cluster which is
     * not pinned is ignored: the pins are dropped by Init.
     *
     * @param storagePageClusterId - Storage page cluster.
     */
    void Unpin(ui64 storagePageClusterId);

    /**
     * Fills the page counts of the stats.
     *
     * @param stats - (out) Stats.
     * @return - Error.
     */
    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;

private:
    [[nodiscard]] bool IsAvailable(
        ui64 storagePageClusterId,
        const TWriteContext& writeContext) const;

    void ResetBits(const TVector<ui64>& bits, TWriteContext& writeContext);
};

}   // namespace NCloud::NFastShard
