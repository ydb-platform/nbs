#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/util/logger.h>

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
constexpr ui64 PageClusterPageCount = 8;
constexpr ui64 PageClusterSize = PageClusterPageCount * PageSize;

////////////////////////////////////////////////////////////////////////////////

struct TShardFixture
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    std::shared_ptr<TInMemoryStorageGroup> Group =
        std::make_shared<TInMemoryStorageGroup>(PageSize, PageCount);
    IFileSystemShardPtr Shard;
    ui64 Generation = 0;

    TShardFixture()
    {
        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetSessionsPerGroup(SessionsPerGroup);
        Config.SetExpectedGroupCapacity(PageCount * PageSize);
        Config.SetPageSize(PageSize);
    }

    ~TShardFixture()
    {
        if (Shard) {
            Shard->TearDown().Wait();
        }
    }

    NCloud::NProto::TError Start()
    {
        Shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            ++Generation,
            Group,
            Config);
        return Shard->Init().GetValueSync();
    }

    NCloud::NProto::TError Restart()
    {
        Shard->TearDown().Wait();
        Shard.reset();

        if (!Group->WriteLinks.empty()) {
            Group->LastLsn = Group->WriteLinks.back().Lsn;
        }

        return Start();
    }

    NCloud::NProto::TError CreateSession(
        const TString& clientId,
        const TString& sessionId)
    {
        TCreateSessionInternalRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        return Shard->CreateSessionInternal(request).GetValueSync().GetError();
    }

    NCloud::NProto::TError DestroySession(
        const TString& clientId,
        const TString& sessionId)
    {
        TDestroySessionInternalRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        return Shard->DestroySessionInternal(request).GetValueSync().GetError();
    }

    NCloud::NProto::TError CreateNode(const TString& name)
    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.MutableFile()->SetMode(0644);
        return Shard->CreateNode(request).GetValueSync().GetError();
    }

    TCreateHandleResponse CreateHandle(
        const TString& clientId,
        const TString& sessionId,
        const TString& name,
        ui64 requestId = 0)
    {
        TCreateHandleRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        request.MutableHeaders()->SetRequestId(requestId);
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.SetMode(0644);
        request.SetFlags(
            ProtoFlag(TCreateHandleRequest::E_CREATE) |
            ProtoFlag(TCreateHandleRequest::E_WRITE));
        return Shard->CreateHandle(request).GetValueSync();
    }

    NCloud::NProto::TError DestroyHandle(
        const TString& clientId,
        const TString& sessionId,
        ui64 handle)
    {
        TDestroyHandleRequest request;
        request.MutableHeaders()->SetClientId(clientId);
        request.MutableHeaders()->SetSessionId(sessionId);
        request.SetHandle(handle);
        return Shard->DestroyHandle(request).GetValueSync().GetError();
    }

    NCloud::NProto::TError WriteData(ui64 handle, ui64 offset, ui64 size)
    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(offset);
        *request.MutableBuffer() = TString(size, 'x');
        return Shard->WriteData(request).GetValueSync().GetError();
    }

    NCloud::NProto::TError Truncate(ui64 nodeId, ui64 size)
    {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE));
        request.MutableUpdate()->SetSize(size);
        return Shard->SetNodeAttr(request).GetValueSync().GetError();
    }

    NCloud::NProto::TError UnlinkNode(const TString& name)
    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        return Shard->UnlinkNode(request).GetValueSync().GetError();
    }

    TFileSystemShardStats Stats()
    {
        TFileSystemShardStats stats;
        auto error = Shard->CollectStats(&stats).GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats;
    }

    TFileSystemShardStats BasicStats()
    {
        TFileSystemShardStats stats;
        auto error = Shard->CollectBasicStats(&stats).GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats;
    }
};

////////////////////////////////////////////////////////////////////////////////

void ExpectEqual(
    const TFileSystemShardStats& expected,
    const TFileSystemShardStats& actual)
{
    EXPECT_EQ(expected.UsedNodeCount, actual.UsedNodeCount);
    EXPECT_EQ(expected.TotalNodeCount, actual.TotalNodeCount);
    EXPECT_EQ(expected.UsedNameCount, actual.UsedNameCount);
    EXPECT_EQ(expected.TotalNameCount, actual.TotalNameCount);
    EXPECT_EQ(expected.UsedHandleCount, actual.UsedHandleCount);
    EXPECT_EQ(expected.TotalHandleCount, actual.TotalHandleCount);
    EXPECT_EQ(expected.UsedPageCount, actual.UsedPageCount);
    EXPECT_EQ(expected.TotalPageCount, actual.TotalPageCount);
    EXPECT_EQ(expected.LastNodeId, actual.LastNodeId);
    EXPECT_EQ(expected.LastHandleId, actual.LastHandleId);
    EXPECT_EQ(expected.LastSessionKey, actual.LastSessionKey);
    EXPECT_EQ(expected.UsedSessionCount, actual.UsedSessionCount);
    EXPECT_EQ(expected.TotalSessionCount, actual.TotalSessionCount);
    EXPECT_EQ(expected.UsedLockCount, actual.UsedLockCount);
    EXPECT_EQ(expected.TotalLockCount, actual.TotalLockCount);
    EXPECT_EQ(expected.UsedDupCacheEntryCount, actual.UsedDupCacheEntryCount);
    EXPECT_EQ(
        expected.TotalDupCacheEntryCount,
        actual.TotalDupCacheEntryCount);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardStatsTest, BasicStatsMatchFullScan)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ExpectEqual(fx.Stats(), fx.BasicStats());

    //
    // Sessions: create two, replace the session id of one of them, destroy
    // the other one.
    //

    error = fx.CreateSession("client1", "session1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.CreateSession("client2", "session2");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.CreateSession("client1", "session1-new");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.DestroySession("client2", "session2");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // Nodes, names and handles: file1 is created by CreateNode and opened,
    // file2 is created by CreateHandle.
    //

    error = fx.CreateNode("file1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto response = fx.CreateHandle("client1", "session1-new", "file1");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    const ui64 handle1 = response.GetHandle();

    response = fx.CreateHandle("client1", "session1-new", "file2");
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    const ui64 handle2 = response.GetHandle();
    const ui64 nodeId2 = response.GetNodeAttr().GetId();

    //
    // Page clusters: file2 gets three, file1 gets one at a sparse offset.
    // Then file2 is truncated to two of them.
    //

    error = fx.WriteData(handle2, 0 /* offset */, 3 * PageClusterSize);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.WriteData(handle1, 2 * PageClusterSize, PageSize);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.Truncate(nodeId2, 2 * PageClusterSize);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // file1 is unlinked while open, so the node outlives its name until the
    // handle is destroyed.
    //

    error = fx.UnlinkNode("file1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    auto basic = fx.BasicStats();
    EXPECT_EQ(2U, basic.UsedNodeCount);
    EXPECT_EQ(1U, basic.UsedNameCount);
    ExpectEqual(fx.Stats(), basic);

    error = fx.DestroyHandle("client1", "session1-new", handle1);
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    //
    // A failed log record write leaves the counters intact.
    //

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    error = fx.CreateNode("file3");
    ASSERT_EQ(E_REJECTED, error.GetCode()) << FormatError(error);

    basic = fx.BasicStats();
    EXPECT_EQ(1U, basic.UsedNodeCount);
    EXPECT_EQ(1U, basic.UsedNameCount);
    EXPECT_EQ(1U, basic.UsedHandleCount);
    EXPECT_EQ(2 * PageClusterPageCount, basic.UsedPageCount);
    EXPECT_EQ(1U, basic.UsedSessionCount);
    ExpectEqual(fx.Stats(), basic);

    //
    // The counters are persistent.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    ExpectEqual(basic, fx.BasicStats());
    ExpectEqual(fx.Stats(), fx.BasicStats());
}

TEST(HashTableIndexShardStatsTest, BasicDupCacheStatsMatchFullScan)
{
    TShardFixture fx;
    auto error = fx.Start();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = fx.CreateSession("client1", "session1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    error = fx.CreateSession("client2", "session2");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const auto expectUsedCount = [&](ui64 count)
    {
        const auto basic = fx.BasicStats();
        EXPECT_EQ(count, basic.UsedDupCacheEntryCount);
        ExpectEqual(fx.Stats(), basic);
    };

    const auto createHandle = [&](
        const TString& clientId,
        const TString& sessionId,
        const TString& name,
        ui64 requestId)
    {
        return fx.CreateHandle(clientId, sessionId, name, requestId)
            .GetError()
            .GetCode();
    };

    expectUsedCount(0);

    ASSERT_EQ(S_OK, createHandle("client1", "session1", "file1", 1));
    ASSERT_EQ(S_OK, createHandle("client1", "session1", "file2", 2));
    ASSERT_EQ(S_OK, createHandle("client2", "session2", "file3", 1));
    expectUsedCount(3);

    //
    // A replayed request adds no entry, neither does a failed one.
    //

    ASSERT_EQ(S_OK, createHandle("client1", "session1", "file1", 1));
    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    ASSERT_EQ(E_REJECTED, createHandle("client1", "session1", "file4", 3));
    expectUsedCount(3);

    //
    // The entries of a replaced or destroyed session are deleted.
    //

    error = fx.CreateSession("client1", "session1-new");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    expectUsedCount(1);

    ASSERT_EQ(S_OK, createHandle("client1", "session1-new", "file5", 4));
    error = fx.DestroySession("client2", "session2");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    expectUsedCount(1);

    //
    // The count is rebuilt upon restart.
    //

    error = fx.Restart();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);
    expectUsedCount(1);
}
