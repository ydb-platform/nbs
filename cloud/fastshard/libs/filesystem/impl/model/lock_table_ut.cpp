#include <cloud/fastshard/libs/filesystem/impl/model/lock_table.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/size_literals.h>
#include <util/generic/ylimits.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t PageSize = 4_KB;
constexpr ui64 FirstPageNo = 10;
constexpr ui64 NodesPerGroup = 16;
constexpr ui64 NodeId = 42;

constexpr bool Shared = false;
constexpr bool Exclusive = true;

////////////////////////////////////////////////////////////////////////////////

// A lock of the owner of session 1 through handle 10.
TLockEntry MakeLock(ui64 ownerId, ui64 offset, ui64 length, bool exclusive)
{
    TLockEntry lock;
    lock.SessionKey = 1;
    lock.OwnerId = ownerId;
    lock.HandleId = 10;
    lock.Offset = offset;
    lock.End = offset + length;
    lock.Pid = static_cast<i32>(1000 + ownerId);
    lock.Exclusive = exclusive;
    return lock;
}

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    IPageStorePtr PageStore = CreateMemPageStore({
        .PageSize = PageSize,
        .PinnedPageCount = 0,
        .MaxCachedPageCount = 16384,
    });
    TLockTable Table;

    // The conflict and the origin that the last failed Test reported.
    TLockEntry Conflict;
    ui8 NodeOrigin = 0;
    // The change of the locked node count that the last update reported.
    i64 LockCount = 0;

    TFixture()
    {
        Table.Init(NodesPerGroup, FirstPageNo, PageStore);
    }

    template <typename F>
    ui32 Write(F f)
    {
        TWriteContext writeContext;
        writeContext.Lsn = PageStore->AllocateLsn();
        auto error = f(writeContext);
        PageStore->CommitPages(writeContext.Lsn, CollectPages(writeContext));
        return error.GetCode();
    }

    ui32 Acquire(const TLockEntry& lock, ui8 origin = 0, ui64 nodeId = NodeId)
    {
        return Write(
            [&](TWriteContext& wc) {
                return Table.Acquire(nodeId, origin, lock, wc, &LockCount);
            });
    }

    ui32 Release(const TLockEntry& lock, ui8 origin = 0)
    {
        return Write(
            [&](TWriteContext& wc) {
                return Table.Release(NodeId, origin, lock, wc, &LockCount);
            });
    }

    ui32 ReleaseHandleLocks(ui64 handleId)
    {
        return Write(
            [&](TWriteContext& wc)
            {
                return Table.ReleaseHandleLocks(
                    NodeId,
                    handleId,
                    wc,
                    &LockCount);
            });
    }

    ui32 Test(const TLockEntry& lock, ui8 origin = 0)
    {
        return Write(
            [&](TWriteContext& wc) {
                return Table.Test(
                    NodeId,
                    origin,
                    lock,
                    wc,
                    &Conflict,
                    &NodeOrigin);
            });
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(LockTableTest, AcquiresTestsAndReleases)
{
    TFixture fx;

    // The first lock of a node should be reported.
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 0, 100, Exclusive)));
    ASSERT_EQ(1, fx.LockCount);
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 200, 100, Exclusive)));
    ASSERT_EQ(0, fx.LockCount);

    // Another owner and the same owner of another session should conflict.
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 50, 10, Shared)));
    ASSERT_EQ(1U, fx.Conflict.SessionKey);
    ASSERT_EQ(1U, fx.Conflict.OwnerId);
    ASSERT_EQ(10U, fx.Conflict.HandleId);
    ASSERT_EQ(0U, fx.Conflict.Offset);
    ASSERT_EQ(100U, fx.Conflict.End);
    ASSERT_EQ(1001, fx.Conflict.Pid);
    ASSERT_TRUE(fx.Conflict.Exclusive);

    auto otherSession = MakeLock(1, 50, 10, Shared);
    otherSession.SessionKey = 2;
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(otherSession));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(otherSession));

    // The owner itself and the ranges outside the lock should not.
    ASSERT_EQ(S_OK, fx.Test(MakeLock(1, 50, 10, Exclusive)));
    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 100, 10, Exclusive)));

    ASSERT_EQ(S_OK, fx.Release(MakeLock(1, 0, 100, Shared)));
    ASSERT_EQ(0, fx.LockCount);
    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 50, 10, Exclusive)));

    // Unlocking a range which is not locked should succeed.
    ASSERT_EQ(S_OK, fx.Release(MakeLock(1, 0, 100, Shared)));
    ASSERT_EQ(0, fx.LockCount);

    // The last unlock of a node should be reported.
    ASSERT_EQ(S_OK, fx.Release(MakeLock(1, 200, 100, Shared)));
    ASSERT_EQ(-1, fx.LockCount);
}

TEST(LockTableTest, SharesLocksBetweenOwners)
{
    TFixture fx;

    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 0, 100, Shared)));
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(2, 50, 100, Shared)));

    ASSERT_EQ(S_OK, fx.Test(MakeLock(3, 60, 10, Shared)));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(3, 60, 10, Exclusive)));
}

TEST(LockTableTest, ReplacesTrimsAndSplitsLocksOfOwner)
{
    TFixture fx;

    // An exclusive lock in the middle of a shared one.
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 0, 100, Shared)));
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 40, 20, Exclusive)));

    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 0, 40, Shared)));
    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 60, 40, Shared)));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 0, 100, Shared)));
    ASSERT_EQ(40U, fx.Conflict.Offset);
    ASSERT_EQ(60U, fx.Conflict.End);
    ASSERT_TRUE(fx.Conflict.Exclusive);

    // An unlock in the middle of the left shared part.
    ASSERT_EQ(S_OK, fx.Release(MakeLock(1, 10, 10, Shared)));

    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 10, 10, Exclusive)));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 0, 20, Exclusive)));
    ASSERT_EQ(0U, fx.Conflict.Offset);
    ASSERT_EQ(10U, fx.Conflict.End);
    ASSERT_FALSE(fx.Conflict.Exclusive);
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 10, 30, Exclusive)));
    ASSERT_EQ(20U, fx.Conflict.Offset);
    ASSERT_EQ(40U, fx.Conflict.End);
}

TEST(LockTableTest, RejectsEmptyRange)
{
    TFixture fx;

    const auto empty = MakeLock(1, 100, 0, Exclusive);

    ASSERT_EQ(E_ARGUMENT, fx.Acquire(empty));
    ASSERT_EQ(E_ARGUMENT, fx.Release(empty));
    ASSERT_EQ(E_ARGUMENT, fx.Test(empty));
}

TEST(LockTableTest, RejectsAnotherOriginWhileNodeIsLocked)
{
    TFixture fx;

    const auto first = MakeLock(1, 0, 100, Exclusive);
    const auto second = MakeLock(1, 0, 10, Exclusive);

    ASSERT_EQ(S_OK, fx.Acquire(first, 1));

    ASSERT_EQ(E_FS_ACCESS, fx.Acquire(second, 2));
    ASSERT_EQ(E_FS_ACCESS, fx.Release(second, 2));
    ASSERT_EQ(E_FS_ACCESS, fx.Test(second, 2));
    ASSERT_EQ(1, fx.NodeOrigin);

    // A node without locks takes any origin.
    ASSERT_EQ(S_OK, fx.Release(first, 1));
    ASSERT_EQ(S_OK, fx.Acquire(second, 2));
}

TEST(LockTableTest, MergesAdjacentLocksOfOwner)
{
    TFixture fx;

    // More locks than a node holds: adjacent ones should take one entry.
    for (ui64 i = 0; i < 4 * LockTableSlotEntryCount; ++i) {
        ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, i, 1, Exclusive)));
    }

    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 100, 1, Exclusive)));
    ASSERT_EQ(0U, fx.Conflict.Offset);
    ASSERT_EQ(4 * LockTableSlotEntryCount, fx.Conflict.End);
}

TEST(LockTableTest, LimitsLocksOfNode)
{
    TFixture fx;

    for (ui64 owner = 1; owner <= LockTableSlotEntryCount; ++owner) {
        ASSERT_EQ(S_OK, fx.Acquire(MakeLock(owner, 0, 3, Shared)));
    }

    // One more owner should not fit.
    const ui64 extraOwner = LockTableSlotEntryCount + 1;
    ASSERT_EQ(E_FS_NOLCK, fx.Acquire(MakeLock(extraOwner, 0, 3, Shared)));

    // A lock which extends an existing one needs no room.
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 3, 3, Shared)));

    // An unlock which splits a lock should change nothing without room.
    ASSERT_EQ(E_FS_NOLCK, fx.Release(MakeLock(1, 4, 1, Shared)));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(extraOwner, 4, 1, Exclusive)));
    ASSERT_EQ(1U, fx.Conflict.OwnerId);

    // Another node has its own limit.
    const auto lock = MakeLock(extraOwner, 0, 3, Shared);
    ASSERT_EQ(S_OK, fx.Acquire(lock, 0, NodeId + 1));
}

TEST(LockTableTest, ReleasesHandleLocks)
{
    TFixture fx;

    // Adjacent locks of one owner through two handles.
    auto second = MakeLock(1, 10, 10, Exclusive);
    second.HandleId = 11;
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 0, 10, Exclusive)));
    ASSERT_EQ(S_OK, fx.Acquire(second));

    ASSERT_EQ(S_OK, fx.ReleaseHandleLocks(10));
    ASSERT_EQ(0, fx.LockCount);
    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 0, 10, Shared)));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 10, 10, Shared)));

    ASSERT_EQ(S_OK, fx.ReleaseHandleLocks(11));
    ASSERT_EQ(-1, fx.LockCount);
    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 0, 20, Exclusive)));

    // A node without locks.
    ASSERT_EQ(S_OK, fx.ReleaseHandleLocks(11));
}

TEST(LockTableTest, TestsAgainstUnfinishedUpdates)
{
    TFixture fx;

    // A lock which is neither committed nor rolled back yet.
    TWriteContext writeContext;
    writeContext.Lsn = fx.PageStore->AllocateLsn();
    i64 lockCount = 0;
    auto error = fx.Table.Acquire(
        NodeId,
        0,
        MakeLock(1, 0, 100, Exclusive),
        writeContext,
        &lockCount);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    // Test and Acquire should give the same answer.
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Test(MakeLock(2, 0, 100, Shared)));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(MakeLock(2, 0, 100, Shared)));

    fx.PageStore->RollbackPages(writeContext.Lsn, CollectPages(writeContext));

    ASSERT_EQ(S_OK, fx.Test(MakeLock(2, 0, 100, Shared)));
    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(2, 0, 100, Shared)));
}

TEST(LockTableTest, KeepsLocksAfterRestart)
{
    TFixture fx;

    ASSERT_EQ(S_OK, fx.Acquire(MakeLock(1, 0, 100, Exclusive)));
    ASSERT_EQ(S_OK, fx.Release(MakeLock(1, 0, 50, Shared)));

    TLockTable restarted;
    restarted.Init(NodesPerGroup, FirstPageNo, fx.PageStore);

    TWriteContext writeContext;
    writeContext.Lsn = fx.PageStore->AllocateLsn();
    TLockEntry conflict;
    ui8 nodeOrigin = 0;
    auto error = restarted.Test(
        NodeId,
        0,
        MakeLock(2, 0, 100, Exclusive),
        writeContext,
        &conflict,
        &nodeOrigin);
    ASSERT_EQ(E_FS_WOULDBLOCK, error.GetCode()) << FormatError(error);
    ASSERT_EQ(50U, conflict.Offset);
    ASSERT_EQ(100U, conflict.End);
}
