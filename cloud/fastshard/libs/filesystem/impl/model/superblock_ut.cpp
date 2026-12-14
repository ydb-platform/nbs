#include <cloud/fastshard/libs/filesystem/impl/model/superblock.h>

#include <cloud/storage/core/libs/common/error.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t PageSize = 4_KB;
constexpr ui64 PinnedPageCount = 0;
constexpr ui64 MaxCachedPageCount = 1024;

////////////////////////////////////////////////////////////////////////////////

TVector<ui64> CollectPages(const TPageGroupMap& groups)
{
    TVector<ui64> res;
    for (const auto& [firstPageNo, content]: groups) {
        for (ui64 i = 0; i < content.size(); ++i) {
            res.push_back(firstPageNo + i);
        }
    }

    return res;
}

void Flush(TWriteContext& writeContext, IPageStore& pageStore)
{
    pageStore.CommitPages(
        writeContext.Lsn,
        CollectPages(writeContext.PageGroups));
}

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    const ui64 FirstPageNo = 10;

    IPageStorePtr PageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = PinnedPageCount,
        .MaxCachedPageCount = MaxCachedPageCount,
    });
    TSuperBlock SB;

    TFixture()
    {
        SB.Init(FirstPageNo, PageStore);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(SuperBlockTest, AllocatesNodeIds)
{
    TFixture fx;

    ui64 nodeId = 0;

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateNodeId(writeContext, &nodeId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(2U, nodeId);
        Flush(writeContext, *fx.PageStore);
    }

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateNodeId(writeContext, &nodeId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(3U, nodeId);
        Flush(writeContext, *fx.PageStore);
    }

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateNodeId(writeContext, &nodeId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(4U, nodeId);
        Flush(writeContext, *fx.PageStore);
    }

    TSuperBlock sb2;
    sb2.Init(fx.FirstPageNo, fx.PageStore);

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateNodeId(writeContext, &nodeId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(5U, nodeId);
        Flush(writeContext, *fx.PageStore);
    }
}

TEST(SuperBlockTest, AllocatesHandleIds)
{
    TFixture fx;

    ui64 handleId = 0;

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateHandleId(writeContext, &handleId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(2U, handleId);
        Flush(writeContext, *fx.PageStore);
    }

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateHandleId(writeContext, &handleId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(3U, handleId);
        Flush(writeContext, *fx.PageStore);
    }

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateHandleId(writeContext, &handleId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(4U, handleId);
        Flush(writeContext, *fx.PageStore);
    }

    TSuperBlock sb2;
    sb2.Init(fx.FirstPageNo, fx.PageStore);

    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateHandleId(writeContext, &handleId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(5U, handleId);
        Flush(writeContext, *fx.PageStore);
    }
}

TEST(SuperBlockTest, AllocatesSessionKeys)
{
    TFixture fx;

    auto allocate = [&](TSuperBlock& sb, ui64* sessionKey)
    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = sb.AllocateSessionKey(writeContext, sessionKey);
        Flush(writeContext, *fx.PageStore);
        return error;
    };

    ui64 sessionKey = 0;
    for (ui64 expected = 1; expected <= 3; ++expected) {
        auto error = allocate(fx.SB, &sessionKey);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(expected, sessionKey);
    }

    //
    // The counter is persistent: a superblock initialized over the same page
    // store continues it.
    //

    TSuperBlock sb2;
    sb2.Init(fx.FirstPageNo, fx.PageStore);

    auto error = allocate(sb2, &sessionKey);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(4U, sessionKey);
}

TEST(SuperBlockTest, CollectsStats)
{
    TFixture fx;

    const ui64 nodeCount = 20;
    const ui64 handleCount = 100;
    const ui64 sessionCount = 7;

    for (ui64 i = 0; i < nodeCount; ++i) {
        ui64 nodeId = 0;
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateNodeId(writeContext, &nodeId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(i + 2, nodeId);
        Flush(writeContext, *fx.PageStore);
    }

    for (ui64 i = 0; i < handleCount; ++i) {
        ui64 handleId = 0;
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateHandleId(writeContext, &handleId);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(i + 2, handleId);
        Flush(writeContext, *fx.PageStore);
    }

    for (ui64 i = 0; i < sessionCount; ++i) {
        ui64 sessionKey = 0;
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.AllocateSessionKey(writeContext, &sessionKey);
        ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
        ASSERT_EQ(i + 1, sessionKey);
        Flush(writeContext, *fx.PageStore);
    }

    TFileSystemShardStats stats;
    auto error = fx.SB.CollectStats(&stats);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(nodeCount + 1, stats.LastNodeId);
    ASSERT_EQ(handleCount + 1, stats.LastHandleId);
    ASSERT_EQ(sessionCount, stats.LastSessionKey);
}

TEST(SuperBlockTest, UpdatesCounters)
{
    TFixture fx;

    auto update = [&](const TSuperBlockCounterDelta& delta)
    {
        TWriteContext writeContext;
        writeContext.Lsn = fx.PageStore->AllocateLsn();
        auto error = fx.SB.UpdateCounters(writeContext, delta);
        Flush(writeContext, *fx.PageStore);
        return error;
    };

    auto error = update({
        .NodeCount = 3,
        .NameCount = 4,
        .HandleCount = 5,
        .PageClusterCount = 6,
        .SessionCount = 7,
        .LockCount = 8,
    });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = update({
        .NodeCount = -1,
        .NameCount = -2,
        .HandleCount = 1,
        .PageClusterCount = -6,
        .SessionCount = 0,
    });
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // The counters are persistent: a superblock initialized over the same
    // page store reads them.
    //

    TSuperBlock sb2;
    sb2.Init(fx.FirstPageNo, fx.PageStore);

    TSuperBlockSlot slot{};
    error = sb2.ReadSlot(&slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(2U, slot.UsedNodeCount);
    ASSERT_EQ(2U, slot.UsedNameCount);
    ASSERT_EQ(6U, slot.UsedHandleCount);
    ASSERT_EQ(0U, slot.UsedPageClusterCount);
    ASSERT_EQ(7U, slot.UsedSessionCount);
    ASSERT_EQ(8U, slot.UsedLockCount);
}

TEST(SuperBlockTest, ClampsCountersAtZero)
{
    TFixture fx;

    TWriteContext writeContext;
    writeContext.Lsn = fx.PageStore->AllocateLsn();
    auto error = fx.SB.UpdateCounters(
        writeContext,
        {.NodeCount = 1, .HandleCount = -1});
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.SB.UpdateCounters(
        writeContext,
        {.NodeCount = -2, .SessionCount = -1});
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    Flush(writeContext, *fx.PageStore);

    TSuperBlockSlot slot{};
    error = fx.SB.ReadSlot(&slot);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(0U, slot.UsedNodeCount);
    ASSERT_EQ(0U, slot.UsedHandleCount);
    ASSERT_EQ(0U, slot.UsedSessionCount);
}
