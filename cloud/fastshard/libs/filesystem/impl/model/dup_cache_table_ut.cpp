#include <cloud/fastshard/libs/filesystem/impl/model/dup_cache_table.h>

#include <cloud/storage/core/libs/common/error.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t PageSize = 4_KB;
constexpr ui64 FirstPageNo = 10;
constexpr ui64 SessionsPerGroup = 256;

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    IPageStorePtr PageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = 0,
        .MaxCachedPageCount = 16384,
    });
    TDupCacheTable Table;
    // Set by Put.
    bool Added = false;

    TFixture()
    {
        Table.Init(SessionsPerGroup, FirstPageNo, PageStore);
    }

    template <typename F>
    NCloud::NProto::TError Write(F f)
    {
        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        auto error = f(writeContext);
        PageStore->CommitPages(writeContext.Lsn, CollectPages(writeContext));
        return error;
    }

    NCloud::NProto::TError Put(ui64 sessionKey, ui64 entryId, ui64 requestId)
    {
        TDupCacheTableSlot slot{};
        slot.SessionKey = sessionKey;
        slot.EntryId = entryId;
        slot.RequestId = requestId;
        return Write(
            [&](TWriteContext& wc) { return Table.Put(slot, wc, &Added); });
    }

    TVector<TDupCacheTableSlot> Entries()
    {
        TVector<TDupCacheTableSlot> entries;
        auto error = Table.ForEachEntry(
            [&](const TDupCacheTableSlot& slot) { entries.push_back(slot); });
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return entries;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(DupCacheTableTest, ReplacesRingPositionAndDeletesSession)
{
    TFixture fx;

    auto error = fx.Put(1 /* sessionKey */, 1 /* entryId */, 100);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Put(2 /* sessionKey */, 1 /* entryId */, 200);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The next lap of the ring of session 1 takes the place of entry 1.
    //

    const ui64 nextLapEntryId = 1 + DupCacheEntriesPerSession;
    error = fx.Put(1 /* sessionKey */, nextLapEntryId, 101);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto entries = fx.Entries();
    ASSERT_EQ(2U, entries.size());
    for (const auto& e: entries) {
        if (e.SessionKey == 1) {
            EXPECT_EQ(nextLapEntryId, e.EntryId);
            EXPECT_EQ(101U, e.RequestId);
        }
    }

    ui64 deletedCount = 0;
    error = fx.Write(
        [&](TWriteContext& wc)
        { return fx.Table.DeleteSession(1, wc, &deletedCount); });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(1U, deletedCount);

    entries = fx.Entries();
    ASSERT_EQ(1U, entries.size());
    EXPECT_EQ(2U, entries[0].SessionKey);
}

TEST(DupCacheTableTest, CollectsStats)
{
    TFixture fx;

    const auto stats = [&]
    {
        TFileSystemShardStats stats;
        auto error = fx.Table.CollectStats(&stats);
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats;
    };

    EXPECT_EQ(0U, stats().UsedDupCacheEntryCount);
    EXPECT_EQ(fx.Table.GetSlotCount(), stats().TotalDupCacheEntryCount);

    auto error = fx.Put(1 /* sessionKey */, 1 /* entryId */, 100);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Put(1 /* sessionKey */, 2 /* entryId */, 101);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Put(2 /* sessionKey */, 1 /* entryId */, 200);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_TRUE(fx.Added);
    EXPECT_EQ(3U, stats().UsedDupCacheEntryCount);

    //
    // The next lap of the ring replaces an entry.
    //

    error = fx.Put(1 /* sessionKey */, 1 + DupCacheEntriesPerSession, 102);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_FALSE(fx.Added);
    EXPECT_EQ(3U, stats().UsedDupCacheEntryCount);

    ui64 deletedCount = 0;
    error = fx.Write(
        [&](TWriteContext& wc)
        {
            return fx.Table.DeleteSession(
                1 /* sessionKey */,
                wc,
                &deletedCount);
        });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    EXPECT_EQ(2U, deletedCount);
    EXPECT_EQ(1U, stats().UsedDupCacheEntryCount);
    EXPECT_EQ(fx.Table.GetSlotCount(), stats().TotalDupCacheEntryCount);
}
