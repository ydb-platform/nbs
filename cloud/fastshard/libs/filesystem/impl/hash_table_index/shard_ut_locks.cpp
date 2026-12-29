#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/filestore/public/api/protos/locks.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <util/generic/size_literals.h>
#include <util/generic/ylimits.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NFileStore::NProto;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ShardNo = 1;
constexpr size_t PageSize = 4_KB;
constexpr size_t PageCount = 128_MB / PageSize;
constexpr size_t NodesPerGroup = 64;
constexpr size_t SessionsPerGroup = 256;

////////////////////////////////////////////////////////////////////////////////

// Two clients have one file open: Handle1 and Handle2.
struct TShardFixture
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    std::shared_ptr<TInMemoryStorageGroup> Group =
        std::make_shared<TInMemoryStorageGroup>(PageSize, PageCount);
    IFileSystemShardPtr Shard;
    ui64 Generation = 0;
    ui64 Handle1 = 0;
    ui64 Handle2 = 0;
    ui64 Owner = 7;

    TShardFixture()
    {
        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetSessionsPerGroup(SessionsPerGroup);
        Config.SetExpectedGroupCapacity(PageCount * PageSize);
        Config.SetPageSize(PageSize);

        Start();
        const ui32 readWrite = ProtoFlag(TCreateHandleRequest::E_READ)
            | ProtoFlag(TCreateHandleRequest::E_WRITE);

        Handle1 = Open("client1", readWrite);
        Handle2 = Open("client2", readWrite);
    }

    ~TShardFixture()
    {
        Shard->TearDown().Wait();
    }

    void Start()
    {
        Shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            ++Generation,
            Group,
            Config);
        auto error = Shard->Init().GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
    }

    void Restart()
    {
        Shard->TearDown().Wait();
        Shard.reset();
        Group->LastLsn = Group->WriteLinks.back().Lsn;
        Start();
    }

    // Creates the session of the client and opens the file.
    ui64 Open(const TString& clientId, ui32 flags)
    {
        TCreateSessionInternalRequest sessionRequest;
        sessionRequest.MutableHeaders()->SetClientId(clientId);
        sessionRequest.MutableHeaders()->SetSessionId(clientId);
        auto sessionResponse =
            Shard->CreateSessionInternal(sessionRequest).GetValueSync();
        Y_ABORT_UNLESS(!HasError(sessionResponse.GetError()));

        TCreateHandleRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(clientId);
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("file");
        request.SetFlags(flags | ProtoFlag(TCreateHandleRequest::E_CREATE));
        auto response = Shard->CreateHandle(request).GetValueSync();
        Y_ABORT_UNLESS(!HasError(response.GetError()));
        return response.GetHandle();
    }

    ui32 Close(const TString& clientId, ui64 handle)
    {
        TDestroyHandleRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(clientId);
        request.SetHandle(handle);
        auto response = Shard->DestroyHandle(request).GetValueSync();
        return response.GetError().GetCode();
    }

    template <typename TRequest>
    TRequest MakeRequest(ui64 handle, ui64 offset, ui64 length)
    {
        TString clientId = "client1";
        if (handle == Handle2) {
            clientId = "client2";
        }

        TRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(clientId);
        request.SetHandle(handle);
        request.SetOwner(Owner);
        request.SetOffset(offset);
        request.SetLength(length);
        request.SetPid(static_cast<i32>(handle % 1000));
        return request;
    }

    ui32 Acquire(
        ui64 handle,
        ui64 offset,
        ui64 length,
        ELockType lockType,
        ELockOrigin origin = E_FCNTL)
    {
        auto request =
            MakeRequest<TAcquireLockRequest>(handle, offset, length);
        request.SetLockType(lockType);
        request.SetLockOrigin(origin);
        auto response = Shard->AcquireLock(request).GetValueSync();
        return response.GetError().GetCode();
    }

    ui32 Release(
        ui64 handle,
        ui64 offset,
        ui64 length,
        ELockOrigin origin = E_FCNTL)
    {
        auto request =
            MakeRequest<TReleaseLockRequest>(handle, offset, length);
        request.SetLockOrigin(origin);
        auto response = Shard->ReleaseLock(request).GetValueSync();
        return response.GetError().GetCode();
    }

    ui64 LockCount()
    {
        TFileSystemShardStats stats;
        auto error = Shard->CollectBasicStats(&stats).GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats.UsedLockCount;
    }

    TTestLockResponse Test(
        ui64 handle,
        ui64 offset,
        ui64 length,
        ELockType lockType,
        ELockOrigin origin = E_FCNTL)
    {
        auto request = MakeRequest<TTestLockRequest>(handle, offset, length);
        request.SetLockType(lockType);
        request.SetLockOrigin(origin);
        return Shard->TestLock(request).GetValueSync();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardLocksTest, LocksRangesBetweenClients)
{
    TShardFixture fx;

    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));

    // The other client should see the lock and should not get the range.
    auto response = fx.Test(fx.Handle2, 50, 100, E_SHARED);
    ASSERT_EQ(E_FS_WOULDBLOCK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(7U, response.GetOwner());
    ASSERT_EQ(0U, response.GetOffset());
    ASSERT_EQ(100U, response.GetLength());
    ASSERT_EQ(E_EXCLUSIVE, response.GetLockType());
    ASSERT_EQ(static_cast<i32>(fx.Handle1 % 1000), response.GetPid());
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle2, 50, 100, E_SHARED));

    // The holder itself and a range outside the lock should pass.
    ASSERT_EQ(
        S_OK,
        fx.Test(fx.Handle1, 0, 100, E_EXCLUSIVE).GetError().GetCode());
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 100, 100, E_EXCLUSIVE));

    // A part of the range which the holder unlocks should become free.
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 50, 50));
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 50, 50, E_EXCLUSIVE));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle2, 0, 50, E_SHARED));

    // Shared locks of two clients on one range should coexist.
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 50, E_SHARED));
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 0, 50, E_SHARED));
}

TEST(HashTableIndexShardLocksTest, ReleasesLocksUponDestroyHandle)
{
    TShardFixture fx;

    // A zero length locks the whole file.
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 0, E_EXCLUSIVE, E_FLOCK));
    auto response = fx.Test(fx.Handle2, 1_TB, 1, E_EXCLUSIVE, E_FLOCK);
    ASSERT_EQ(E_FS_WOULDBLOCK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(0U, response.GetOffset());
    ASSERT_EQ(Max<ui64>(), response.GetLength());
    ASSERT_EQ(1U, fx.LockCount());

    ASSERT_EQ(S_OK, fx.Close("client1", fx.Handle1));
    ASSERT_EQ(0U, fx.LockCount());

    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 0, 0, E_EXCLUSIVE, E_FLOCK));
    ASSERT_EQ(1U, fx.LockCount());

    // A closed handle should not lock.
    ASSERT_EQ(
        E_FS_BADHANDLE,
        fx.Acquire(fx.Handle1, 0, 0, E_EXCLUSIVE, E_FLOCK));
}

TEST(HashTableIndexShardLocksTest, LocksRangesBetweenOwnersOfClient)
{
    TShardFixture fx;

    // Two processes of one client lock through one handle.
    fx.Owner = 1;
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));

    fx.Owner = 2;
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle1, 0, 100, E_SHARED));
    auto response = fx.Test(fx.Handle1, 0, 100, E_SHARED);
    ASSERT_EQ(E_FS_WOULDBLOCK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(1U, response.GetOwner());

    // An unlock of the second process should not touch the lock of the
    // first one.
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 0, 100));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle1, 0, 100, E_SHARED));

    fx.Owner = 1;
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 0, 100));

    fx.Owner = 2;
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_SHARED));
}

TEST(HashTableIndexShardLocksTest, LocksToTheEndOfFile)
{
    TShardFixture fx;

    // A zero length locks everything from the offset.
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 100, 0, E_EXCLUSIVE));

    // The range before the offset should stay free.
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 0, 100, E_EXCLUSIVE));

    // Any range after the offset should conflict.
    auto response = fx.Test(fx.Handle2, 1_TB, 1, E_SHARED);
    ASSERT_EQ(E_FS_WOULDBLOCK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(100U, response.GetOffset());
    ASSERT_EQ(Max<ui64>() - 100, response.GetLength());

    // An unlock of the tail should keep the head of the lock.
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 200, 0));
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 1_TB, 1, E_SHARED));
    response = fx.Test(fx.Handle2, 150, 1, E_SHARED);
    ASSERT_EQ(E_FS_WOULDBLOCK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(100U, response.GetOffset());
    ASSERT_EQ(100U, response.GetLength());
}

TEST(HashTableIndexShardLocksTest, RejectsHandleOfAnotherSession)
{
    TShardFixture fx;

    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));

    // The second client should not use the handle of the first one.
    auto request = fx.MakeRequest<TReleaseLockRequest>(fx.Handle1, 0, 100);
    request.MutableHeaders()->SetClientId("client2");
    request.MutableHeaders()->SetSessionId("client2");
    auto response = fx.Shard->ReleaseLock(request).GetValueSync();
    ASSERT_EQ(E_FS_BADHANDLE, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle2, 0, 100, E_SHARED));

    // A handle should not outlive a reset of its session.
    TResetSessionRequest reset;
    reset.MutableHeaders()->SetClientId("client1");
    reset.MutableHeaders()->SetSessionId("client1");
    ASSERT_EQ(
        S_OK,
        fx.Shard->ResetSession(reset).GetValueSync().GetError().GetCode());
    ASSERT_EQ(E_FS_BADHANDLE, fx.Release(fx.Handle1, 0, 100));
    ASSERT_EQ(
        E_FS_BADHANDLE,
        fx.Test(fx.Handle1, 0, 100, E_SHARED).GetError().GetCode());

    // A request without a session should be rejected.
    request.MutableHeaders()->SetClientId("no-such-client");
    response = fx.Shard->ReleaseLock(request).GetValueSync();
    ASSERT_EQ(E_FS_INVALID_SESSION, response.GetError().GetCode())
        << FormatError(response.GetError());
}

TEST(HashTableIndexShardLocksTest, KeepsLocksAfterRestart)
{
    TShardFixture fx;

    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 0, 50));

    fx.Restart();

    auto response = fx.Test(fx.Handle2, 0, 100, E_SHARED);
    ASSERT_EQ(E_FS_WOULDBLOCK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(50U, response.GetOffset());
    ASSERT_EQ(50U, response.GetLength());

    ASSERT_EQ(1U, fx.LockCount());

    // The holder should still be able to unlock.
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 50, 50));
    ASSERT_EQ(0U, fx.LockCount());
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 0, 100, E_EXCLUSIVE));
}

TEST(HashTableIndexShardLocksTest, RejectsInvalidRequests)
{
    TShardFixture fx;

    // A flock and an fcntl lock should not mix on one file.
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 0, E_SHARED, E_FLOCK));
    ASSERT_EQ(E_FS_ACCESS, fx.Acquire(fx.Handle2, 0, 10, E_SHARED));
    ASSERT_EQ(E_FS_ACCESS, fx.Release(fx.Handle1, 0, 10));
    auto response = fx.Test(fx.Handle2, 0, 10, E_SHARED);
    ASSERT_EQ(E_FS_ACCESS, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(E_FLOCK, response.GetIncompatibleLockOrigin());

    // An unlock is not a lock type.
    ASSERT_EQ(E_FS_INVAL, fx.Acquire(fx.Handle1, 0, 0, E_UNLOCK, E_FLOCK));
    ASSERT_EQ(
        E_FS_INVAL,
        fx.Test(fx.Handle1, 0, 0, E_UNLOCK, E_FLOCK).GetError().GetCode());

    const ui64 unknownHandle = fx.Handle2 + 1000;
    ASSERT_EQ(E_FS_BADHANDLE, fx.Acquire(unknownHandle, 0, 10, E_SHARED));
    ASSERT_EQ(E_FS_BADHANDLE, fx.Release(unknownHandle, 0, 10));
    ASSERT_EQ(
        E_FS_BADHANDLE,
        fx.Test(unknownHandle, 0, 10, E_SHARED).GetError().GetCode());
}

TEST(HashTableIndexShardLocksTest, ChecksOpenFlagsOfHandle)
{
    TShardFixture fx;

    const ui64 readHandle = fx.Open(
        "client1",
        ProtoFlag(TCreateHandleRequest::E_READ));

    const ui64 writeHandle = fx.Open(
        "client1",
        ProtoFlag(TCreateHandleRequest::E_WRITE));

    // An exclusive fcntl lock should need a handle which is open for writing.
    ASSERT_EQ(E_FS_INVAL, fx.Acquire(readHandle, 0, 100, E_EXCLUSIVE));

    auto error = fx.Test(readHandle, 0, 100, E_EXCLUSIVE);
    ASSERT_EQ(E_FS_INVAL, error.GetError().GetCode());

    ASSERT_EQ(S_OK, fx.Acquire(writeHandle, 0, 100, E_EXCLUSIVE));
    ASSERT_EQ(S_OK, fx.Release(writeHandle, 0, 100));

    // A shared fcntl lock should need a handle which is open for reading.
    ASSERT_EQ(E_FS_INVAL, fx.Acquire(writeHandle, 0, 100, E_SHARED));

    error = fx.Test(writeHandle, 0, 100, E_SHARED);
    ASSERT_EQ(E_FS_INVAL, error.GetError().GetCode());

    ASSERT_EQ(S_OK, fx.Acquire(readHandle, 0, 100, E_SHARED));
    ASSERT_EQ(S_OK, fx.Release(readHandle, 0, 100));

    // A flock should not depend on the open flags.
    ASSERT_EQ(S_OK, fx.Acquire(readHandle, 0, 0, E_EXCLUSIVE, E_FLOCK));
    ASSERT_EQ(S_OK, fx.Release(readHandle, 0, 0, E_FLOCK));
    ASSERT_EQ(S_OK, fx.Acquire(writeHandle, 0, 0, E_SHARED, E_FLOCK));
}

TEST(HashTableIndexShardLocksTest, WritesOneLogRecordPerChange)
{
    TShardFixture fx;

    const auto& links = fx.Group->WriteLinks;
    const ui64 linksBefore = links.size();

    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 0, 100));
    ASSERT_EQ(linksBefore + 2, links.size());
    ASSERT_EQ(links[links.size() - 2].Lsn, links.back().PrevLsn);

    // A rejected lock, a test and an unlock of a free range change nothing.
    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));
    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle2, 0, 100, E_SHARED));
    ASSERT_EQ(
        E_FS_WOULDBLOCK,
        fx.Test(fx.Handle2, 0, 100, E_SHARED).GetError().GetCode());
    ASSERT_EQ(S_OK, fx.Release(fx.Handle2, 0, 100));
    ASSERT_EQ(linksBefore + 3, links.size());

    // The next change should still extend the chain.
    ASSERT_EQ(S_OK, fx.Release(fx.Handle1, 0, 100));
    ASSERT_EQ(linksBefore + 4, links.size());
    ASSERT_EQ(links[links.size() - 2].Lsn, links.back().PrevLsn);
}

TEST(HashTableIndexShardLocksTest, DropsLockIfLogRecordIsNotWritten)
{
    TShardFixture fx;

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    ASSERT_EQ(E_REJECTED, fx.Acquire(fx.Handle1, 0, 100, E_EXCLUSIVE));
    ASSERT_EQ(0U, fx.LockCount());

    ASSERT_EQ(S_OK, fx.Acquire(fx.Handle2, 0, 100, E_EXCLUSIVE));

    // An unlock which is not written should keep the lock.
    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    ASSERT_EQ(E_REJECTED, fx.Release(fx.Handle2, 0, 100));

    ASSERT_EQ(E_FS_WOULDBLOCK, fx.Acquire(fx.Handle1, 0, 100, E_SHARED));
}
