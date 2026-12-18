#include "hash_table_page_index.h"

#include "helpers.h"

#include <silk/util/logger.h>

#include <util/digest/city.h>
#include <util/generic/algorithm.h>
#include <util/string/builder.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

TString TLoggingContext::Describe() const
{
    TStringBuilder s;
    if (FileSystemId) {
        s << "F=" << FileSystemId;
    }

    if (Name) {
        if (s) {
            s << " ";
        }

        s << "N=" << Name;
    }

    if (NodeId) {
        if (s) {
            s << " ";
        }

        s << "I=" << NodeId;
    }

    if (Handle) {
        if (s) {
            s << " ";
        }

        s << "H=" << Handle;
    }

    for (const ui64 pageClusterId: PageClusterIds) {
        if (s) {
            s << " ";
        }

        s << "P=" << pageClusterId;
    }

    for (const ui64 storagePageClusterId: StoragePageClusterIds) {
        if (s) {
            s << " ";
        }

        s << "S=" << storagePageClusterId;
    }

    return s;
}

////////////////////////////////////////////////////////////////////////////////

ui64 CalcPageClusterCount(ui64 expectedGroupCapacity, ui64 pageSize)
{
    const ui64 dataPageCount = expectedGroupCapacity / pageSize;
    return RoundUp(dataPageCount, PageClusterPageCount) / PageClusterPageCount;
}

namespace {

////////////////////////////////////////////////////////////////////////////////

// Returns the slot where the search for the key starts. Consecutive page
// clusters of a node share an index page.
ui64 CalcSlotNo(
    const TNodePageClusterKey& k,
    ui64 slotsPerPage,
    ui64 indexPageCount)
{
    const TNodePageClusterKey first{
        .NodeId = k.NodeId,
        .PageClusterId = k.PageClusterId / slotsPerPage,
    };
    ui64 indexPageNo = CityHash64(
        reinterpret_cast<const char*>(&first),
        sizeof(TNodePageClusterKey));
    indexPageNo %= indexPageCount;
    return indexPageNo * slotsPerPage + k.PageClusterId % slotsPerPage;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 THashTablePageIndex::CalcRequiredPageCount(
    ui64 expectedGroupCapacity,
    ui32 pageSize)
{
    ui64 totalPageCount = 0;

    //
    // FormatPage.
    //

    totalPageCount += 1;

    //
    // Slots.
    //

    {
        const ui64 slotsPerPage = pageSize / NodePageClusterSlotSize;
        const ui64 pageClusterCount =
            CalcPageClusterCount(expectedGroupCapacity, pageSize);
        const ui64 slotCount = pageClusterCount
            + pageClusterCount / PageIndexSpareSlotShare;
        const ui64 indexPageCount =
            RoundUp(slotCount, slotsPerPage) / slotsPerPage;
        totalPageCount += indexPageCount;
    }

    return totalPageCount;
}

ui64 THashTablePageIndex::Init(
    ui64 expectedGroupCapacity,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder("PageIndex");

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Slots", firstPageNo);

        const ui64 slotsPerPage = pageSize / NodePageClusterSlotSize;
        const ui64 pageClusterCount =
            CalcPageClusterCount(expectedGroupCapacity, pageSize);
        const ui64 slotCount = pageClusterCount
            + pageClusterCount / PageIndexSpareSlotShare;
        const ui64 indexPageCount =
            RoundUp(slotCount, slotsPerPage) / slotsPerPage;
        TNodePageClusterSlot tombstone{};
        tombstone.Key.NodeId = Max<ui64>();
        Slots = std::make_unique<THt>(
            firstPageNo,
            indexPageCount,
            pageSize,
            NodePageClusterSlotSize,
            tombstone,
            std::move(pageStore),
            [](const TNodePageClusterSlot& s) -> TNodePageClusterKey
            { return s.Key; },
            [slotsPerPage, indexPageCount](const TNodePageClusterKey& k) -> ui64
            { return CalcSlotNo(k, slotsPerPage, indexPageCount); });

        totalPageCount += indexPageCount;
        firstPageNo += indexPageCount;
    }

    Description = debuilder.Build();

    return totalPageCount;
}

NProto::TError THashTablePageIndex::Put(
    TNodePageClusterSlot slot,
    TWriteContext& writeContext)
{
    return Slots->Put(writeContext.Lsn, slot, writeContext.PageGroups);
}

NProto::TError THashTablePageIndex::Delete(
    const TNodePageClusterKey& key,
    TWriteContext& writeContext,
    TNodePageClusterSlot* slot)
{
    return Slots->Delete(writeContext.Lsn, key, slot, writeContext.PageGroups);
}

NProto::TError THashTablePageIndex::GetForLookup(
    const TNodePageClusterKey& key,
    ui64* storagePageClusterId) const
{
    ui64 slotNo = 0;
    TNodePageClusterSlot slot{};
    auto error = Slots->GetForLookup(key, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    *storagePageClusterId = slot.StoragePageClusterId;
    return {};
}

NProto::TError THashTablePageIndex::GetForUpdate(
    const TNodePageClusterKey& key,
    TWriteContext& writeContext,
    ui64* storagePageClusterId) const
{
    ui64 slotNo = 0;
    TNodePageClusterSlot slot{};
    auto error = Slots->GetForUpdate(writeContext.Lsn, key, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    *storagePageClusterId = slot.StoragePageClusterId;
    return {};
}

NProto::TError THashTablePageIndex::CollectStats(
    TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto e = Slots->CollectStats(&slotStats);
    if (HasError(e)) {
        return e;
    }

    const ui64 totalPages = slotStats.SlotCount * PageClusterPageCount;
    const ui64 usedPages = slotStats.ValueCount * PageClusterPageCount;
    if (stats->TotalPageCount) {
        stats->TotalPageCount = Min(stats->TotalPageCount, totalPages);
    } else {
        stats->TotalPageCount = totalPages;
    }
    stats->UsedPageCount = Max(stats->UsedPageCount, usedPages);
    return {};
}

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TPageAllocator::CalcRequiredPageCount(
    ui64 expectedGroupCapacity,
    ui32 pageSize)
{
    ui64 totalPageCount = 0;

    //
    // FormatPage.
    //

    totalPageCount += 1;

    //
    // Bitmap. Data area not taken into account - unlike in Init().
    //

    {
        const ui64 pageClusterCount =
            CalcPageClusterCount(expectedGroupCapacity, pageSize);
        const ui64 pageCount =
            TPersistentBitmap::GetPageCount(pageSize, pageClusterCount);
        totalPageCount += pageCount;
    }

    return totalPageCount;
}

ui64 TPageAllocator::Init(
    ui64 expectedGroupCapacity,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    MetadataSize = 0;
    PinCounts.clear();
    PendingDeallocations.clear();

    TDescriptionBuilder debuilder("PageAllocator");

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;
    MetadataSize += pageSize;

    {
        debuilder.RegisterOffset("Bitmap", firstPageNo);

        PageClusterSize = PageClusterPageCount * pageSize;
        const ui64 pageClusterCount =
            CalcPageClusterCount(expectedGroupCapacity, pageSize);
        BitCount = pageClusterCount;
        Bitmap = std::make_unique<TPersistentBitmap>(
            firstPageNo,
            BitCount,
            pageSize,
            std::move(pageStore));
        MetadataSize += Bitmap->GetPageCount() * pageSize;
        const ui64 bitmapEndPageNo = firstPageNo + Bitmap->GetPageCount();
        FirstStoragePageClusterId =
            RoundUp(bitmapEndPageNo, PageClusterPageCount)
            / PageClusterPageCount;

        const ui64 pageCount = Bitmap->GetPageCount()
            + (FirstStoragePageClusterId * PageClusterPageCount
                    - bitmapEndPageNo)
            + pageClusterCount * PageClusterPageCount;

        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    debuilder.RegisterOffset("Data", GetDataOffset() / pageSize);
    Description = debuilder.Build();

    return totalPageCount;
}

NProto::TError TPageAllocator::Allocate(
    const TLoggingContext& lc,
    ui64 pageClusterCount,
    TVector<ui64>* storagePageClusterIds,
    TWriteContext& writeContext)
{
    //
    // A free page cluster may still be unavailable: pinned by a reader or
    // deallocated by a write which is not committed yet, see
    // IsAvailable. The bitmap may return the bit of such a page cluster -
    // these bits are kept set until the allocation completes, so that the
    // bitmap returns other bits, and are reset afterwards.
    //

    TVector<ui64> allocatedBits;
    TVector<ui64> skippedBits;
    NProto::TError error;
    while (allocatedBits.size() < pageClusterCount) {
        ui64 bit = 0;
        error = Bitmap->Allocate(
            writeContext.Lsn,
            &bit,
            writeContext.PageGroups);
        if (HasError(error)) {
            break;
        }

        //
        // TODO(#6958) - this is pretty inefficient in presense of a large
        // number of skipped bits. Consider skipping inside the bitmap code.
        //

        if (IsAvailable(bit + FirstStoragePageClusterId, writeContext)) {
            allocatedBits.push_back(bit);
        } else {
            skippedBits.push_back(bit);
        }
    }

    ResetBits(skippedBits, writeContext);

    if (HasError(error)) {
        ResetBits(allocatedBits, writeContext);

        //
        // The skipped page clusters become available once their readers and
        // writes complete, so the request can be retried.
        //

        if (error.GetCode() == E_FS_OUT_OF_SPACE && !skippedBits.empty()) {
            error = MakeError(E_REJECTED, TStringBuilder()
                << "free page clusters are not available yet: "
                << skippedBits.size());
        }

        SILK_WARN(
            "[%s] TPageAllocator.Allocate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    for (const ui64 bit: allocatedBits) {
        const ui64 storagePageClusterId = bit + FirstStoragePageClusterId;
        storagePageClusterIds->push_back(storagePageClusterId);

        SILK_DEBUG(
            "[%s] TPageAllocator.Allocate storagePageCluster=%lu",
            lc.Describe().c_str(),
            storagePageClusterId);
    }

    return {};
}

NProto::TError TPageAllocator::Deallocate(
    const TLoggingContext& lc,
    const TVector<ui64>& storagePageClusterIds,
    TWriteContext& writeContext)
{
    for (ui64 i = 0; i < storagePageClusterIds.size(); ++i) {
        Y_ABORT_UNLESS(storagePageClusterIds[i] >= FirstStoragePageClusterId);
        auto error = Bitmap->Reset(
            writeContext.Lsn,
            storagePageClusterIds[i] - FirstStoragePageClusterId,
            writeContext.PageGroups);
        if (HasError(error)) {
            SILK_WARN(
                "[%s] TPageAllocator.Deallocate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());

            for (ui64 j = 0; j < i; ++j) {
                auto error2 = Bitmap->Set(
                    writeContext.Lsn,
                    storagePageClusterIds[j] - FirstStoragePageClusterId,
                    writeContext.PageGroups);
                Y_ABORT_UNLESS(
                    !HasError(error2),
                    "failed to rollback page allocator bitmap changes"
                    ", pageClusterId=%lu, error=%s",
                    storagePageClusterIds[j],
                    FormatError(error2).c_str());
            }

            return error;
        }
    }

    for (ui64 storagePageClusterId: storagePageClusterIds) {
        SILK_DEBUG(
            "[%s] TPageAllocator.Deallocate storagePageCluster=%lu",
            lc.Describe().c_str(),
            storagePageClusterId);

        writeContext.DeallocatedPageClusterIds.push_back(storagePageClusterId);
    }

    return {};
}

void TPageAllocator::AddPendingDeallocations(const TWriteContext& writeContext)
{
    for (const ui64 id: writeContext.DeallocatedPageClusterIds) {
        PendingDeallocations.insert(id);
    }
}

void TPageAllocator::CompleteDeallocations(const TWriteContext& writeContext)
{
    for (const ui64 id: writeContext.DeallocatedPageClusterIds) {
        PendingDeallocations.erase(id);
    }
}

void TPageAllocator::Pin(ui64 storagePageClusterId)
{
    ++PinCounts[storagePageClusterId];
}

void TPageAllocator::Unpin(ui64 storagePageClusterId)
{
    auto it = PinCounts.find(storagePageClusterId);
    if (it == PinCounts.end()) {
        return;
    }

    if (--it->second == 0) {
        PinCounts.erase(it);
    }
}

bool TPageAllocator::IsAvailable(
    ui64 storagePageClusterId,
    const TWriteContext& writeContext) const
{
    if (PinCounts.contains(storagePageClusterId)) {
        return false;
    }

    if (PendingDeallocations.contains(storagePageClusterId)) {
        return false;
    }

    const auto& deallocated = writeContext.DeallocatedPageClusterIds;
    return Find(deallocated, storagePageClusterId) == deallocated.end();
}

void TPageAllocator::ResetBits(
    const TVector<ui64>& bits,
    TWriteContext& writeContext)
{
    for (const ui64 bit: bits) {
        auto error = Bitmap->Reset(
            writeContext.Lsn,
            bit,
            writeContext.PageGroups);
        Y_ABORT_UNLESS(
            !HasError(error),
            "failed to rollback page allocator bitmap changes"
            ", pageClusterId=%lu, error=%s",
            bit + FirstStoragePageClusterId,
            FormatError(error).c_str());
    }
}

NProto::TError TPageAllocator::CollectStats(
    TFileSystemShardStats* stats) const
{
    ui64 bits = 0;
    auto e = Bitmap->CountBits(&bits);
    if (HasError(e)) {
        return e;
    }

    const ui64 totalPages = BitCount * PageClusterPageCount;
    const ui64 usedPages = bits * PageClusterPageCount;
    if (stats->TotalPageCount) {
        stats->TotalPageCount = Min(stats->TotalPageCount, totalPages);
    } else {
        stats->TotalPageCount = totalPages;
    }
    stats->UsedPageCount = Max(stats->UsedPageCount, usedPages);
    return {};
}

}   // namespace NCloud::NFastShard
