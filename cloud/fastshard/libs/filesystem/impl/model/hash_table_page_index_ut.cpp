#include <cloud/fastshard/libs/filesystem/impl/model/hash_table_page_index.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/hash_set.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t PageSize = 4_KB;
constexpr ui64 PageClusterCount = 64;
constexpr ui64 ExpectedGroupCapacity =
    PageClusterCount * PageClusterPageCount * PageSize;

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    IPageStorePtr PageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = 0,
        .MaxCachedPageCount = 1024,
    });

    template <typename F>
    NCloud::NProto::TError Write(F f)
    {
        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        auto error = f(writeContext);

        TVector<ui64> pages;
        for (const auto& [firstPageNo, content]: writeContext.PageGroups) {
            for (ui64 i = 0; i < content.size(); ++i) {
                pages.push_back(firstPageNo + i);
            }
        }
        PageStore->CommitPages(writeContext.Lsn, pages);

        return error;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTablePageIndexTest, PutsGetsAndDeletes)
{
    TFixture fx;
    THashTablePageIndex index;
    index.Init(ExpectedGroupCapacity, 0 /* firstPageNo */, fx.PageStore);

    const TNodePageClusterKey key{.NodeId = 2, .PageClusterId = 3};
    ui64 storagePageClusterId = 0;
    ASSERT_EQ(
        E_FS_NOENT,
        index.GetForLookup(key, &storagePageClusterId).GetCode());

    auto error = fx.Write(
        [&](TWriteContext& wc)
        {
            return index.Put({.Key = key, .StoragePageClusterId = 100}, wc);
        });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = index.GetForLookup(key, &storagePageClusterId);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(100U, storagePageClusterId);

    const TNodePageClusterKey otherKey{.NodeId = 3, .PageClusterId = 3};
    ASSERT_EQ(
        E_FS_NOENT,
        index.GetForLookup(otherKey, &storagePageClusterId).GetCode());

    TNodePageClusterSlot slot{};
    error = fx.Write(
        [&](TWriteContext& wc) { return index.Delete(key, wc, &slot); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(100U, slot.StoragePageClusterId);
    ASSERT_EQ(
        E_FS_NOENT,
        index.GetForLookup(key, &storagePageClusterId).GetCode());
}

TEST(HashTablePageIndexTest, KeepsConsecutivePageClustersInOneIndexPage)
{
    //
    // Large enough to have many index pages.
    //

    constexpr ui64 groupCapacity = 1_GB;
    constexpr ui64 slotsPerPage = PageSize / NodePageClusterSlotSize;

    TFixture fx;
    THashTablePageIndex index;
    const ui64 indexPageCount =
        index.Init(groupCapacity, 0 /* firstPageNo */, fx.PageStore);
    ASSERT_LT(100U, indexPageCount);

    //
    // Slots of one index page cover slotsPerPage consecutive page clusters.
    //

    for (ui64 first: {0UL, slotsPerPage, 7 * slotsPerPage}) {
        TWriteContext writeContext;
        auto error = fx.Write(
            [&](TWriteContext& wc)
            {
                for (ui64 i = 0; i < slotsPerPage; ++i) {
                    auto error = index.Put(
                        {
                            .Key = {.NodeId = 2, .PageClusterId = first + i},
                            .StoragePageClusterId = 100 + first + i,
                        },
                        wc);
                    if (HasError(error)) {
                        return error;
                    }
                }

                writeContext.PageGroups = wc.PageGroups;
                return NCloud::NProto::TError();
            });
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(1U, writeContext.PageGroups.size());
        ASSERT_EQ(1U, writeContext.PageGroups.begin()->second.size());
    }

    for (ui64 i = 0; i < slotsPerPage; ++i) {
        ui64 storagePageClusterId = 0;
        auto error = index.GetForLookup(
            {.NodeId = 2, .PageClusterId = 7 * slotsPerPage + i},
            &storagePageClusterId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(100 + 7 * slotsPerPage + i, storagePageClusterId);
    }
}

TEST(PageAllocatorTest, AllocatesAndDeallocates)
{
    TFixture fx;
    TPageAllocator allocator;
    allocator.Init(ExpectedGroupCapacity, 0 /* firstPageNo */, fx.PageStore);
    ASSERT_EQ(PageClusterCount, allocator.GetBitCount());

    const auto getUsedPageCount = [&]
    {
        TFileSystemShardStats stats;
        auto error = allocator.CollectStats(&stats);
        EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
        return stats.UsedPageCount;
    };

    const ui64 firstId =
        allocator.GetDataOffset() / (PageClusterPageCount * PageSize);

    TVector<ui64> ids;
    auto error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, PageClusterCount, &ids, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(PageClusterCount, THashSet<ui64>(ids.begin(), ids.end()).size());
    for (const ui64 id: ids) {
        ASSERT_LE(firstId, id);
        ASSERT_GT(firstId + PageClusterCount, id);
    }
    ASSERT_EQ(PageClusterCount * PageClusterPageCount, getUsedPageCount());

    //
    // The data area is full.
    //

    TVector<ui64> moreIds;
    error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, 1, &moreIds, wc); });
    ASSERT_TRUE(HasError(error));
    ASSERT_TRUE(moreIds.empty());

    error = fx.Write(
        [&](TWriteContext& wc) { return allocator.Deallocate({}, ids, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(0U, getUsedPageCount());
}

TEST(PageAllocatorTest, RollsBackFailedDeallocation)
{
    TFixture fx;
    TPageAllocator allocator;
    allocator.Init(ExpectedGroupCapacity, 0 /* firstPageNo */, fx.PageStore);

    const auto getUsedPageCount = [&]
    {
        TFileSystemShardStats stats;
        auto error = allocator.CollectStats(&stats);
        EXPECT_EQ(S_OK, error.GetCode()) << FormatError(error);
        return stats.UsedPageCount;
    };

    const ui64 firstId =
        allocator.GetDataOffset() / (PageClusterPageCount * PageSize);

    TVector<ui64> ids;
    auto error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, PageClusterCount, &ids, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(PageClusterCount * PageClusterPageCount, getUsedPageCount());

    //
    // The second id is out of the data area: the deallocation fails after the
    // first cluster has been released and the release is rolled back.
    //

    const TVector<ui64> toDeallocate = {ids[0], firstId + PageClusterCount};
    error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Deallocate({}, toDeallocate, wc); });
    ASSERT_TRUE(HasError(error));
    ASSERT_EQ(PageClusterCount * PageClusterPageCount, getUsedPageCount());

    error = fx.Write(
        [&](TWriteContext& wc) { return allocator.Deallocate({}, ids, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(0U, getUsedPageCount());
}

TEST(PageAllocatorTest, DoesNotReusePinnedDeallocatedClusters)
{
    TFixture fx;
    TPageAllocator allocator;
    allocator.Init(ExpectedGroupCapacity, 0 /* firstPageNo */, fx.PageStore);

    const auto allocate = [&](TVector<ui64>* ids)
    {
        return fx.Write(
            [&](TWriteContext& wc)
            { return allocator.Allocate({}, 1, ids, wc); });
    };

    TVector<ui64> ids;
    auto error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, PageClusterCount, &ids, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // A reader has pinned the first cluster, then both the first and the
    // second clusters get deallocated: only the second one is reused.
    //

    allocator.Pin(ids[0]);
    const TVector<ui64> toDeallocate = {ids[0], ids[1]};
    error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Deallocate({}, toDeallocate, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    TVector<ui64> newIds;
    error = allocate(&newIds);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(TVector<ui64>{ids[1]}, newIds);

    newIds.clear();
    error = allocate(&newIds);
    ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);
    ASSERT_TRUE(newIds.empty());

    allocator.Unpin(ids[0]);
    error = allocate(&newIds);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(TVector<ui64>{ids[0]}, newIds);
}

TEST(PageAllocatorTest, DoesNotReuseClustersOfUncommittedDeallocation)
{
    TFixture fx;
    TPageAllocator allocator;
    allocator.Init(ExpectedGroupCapacity, 0 /* firstPageNo */, fx.PageStore);

    TVector<ui64> ids;
    auto error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, PageClusterCount, &ids, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The deallocating write can't reuse the page cluster either.
    //

    TWriteContext deallocation;
    deallocation.Lsn = fx.PageStore->AllocateLsn();
    error = allocator.Deallocate({}, {ids[0]}, deallocation);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    TVector<ui64> newIds;
    error = allocator.Allocate({}, 1, &newIds, deallocation);
    ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);
    ASSERT_TRUE(newIds.empty());

    allocator.AddPendingDeallocations(deallocation);

    //
    // The page cluster is free in the latest bitmap version but stays
    // unavailable until the deallocation completes.
    //

    error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, 1, &newIds, wc); });
    ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);
    ASSERT_TRUE(newIds.empty());

    fx.PageStore->CommitPages(deallocation.Lsn, CollectPages(deallocation));
    allocator.CompleteDeallocations(deallocation);

    error = fx.Write(
        [&](TWriteContext& wc)
        { return allocator.Allocate({}, 1, &newIds, wc); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(TVector<ui64>{ids[0]}, newIds);
}

TEST(PageAllocatorTest, SizesDataAreaByCapacity)
{
    TFixture fx;
    const ui64 capacity = 1_TB;
    const ui64 pageClusterCount =
        capacity / (PageClusterPageCount * PageSize);

    TPageAllocator allocator;
    allocator.Init(capacity, 0 /* firstPageNo */, fx.PageStore);
    ASSERT_EQ(pageClusterCount, allocator.GetBitCount());
    ASSERT_EQ(capacity, allocator.GetDataSize());

    THashTablePageIndex pageIndex;
    pageIndex.Init(capacity, 0 /* firstPageNo */, fx.PageStore);
    ASSERT_LE(
        pageClusterCount + pageClusterCount / PageIndexSpareSlotShare,
        pageIndex.GetSlotCount());
}
