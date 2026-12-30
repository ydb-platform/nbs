#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>
#include <cloud/fastshard/libs/filesystem/impl/model/dup_cache_table.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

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
        Config.SetExpectedGroupCapacity(64_MB);
        Config.SetPageSize(PageSize);

        Start();
        InitSession(*Shard);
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

    TCreateHandleResponse CreateHandle(const TString& name, ui64 requestId)
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.MutableHeaders()->SetRequestId(requestId);
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.SetMode(0644);
        request.SetFlags(ProtoFlag(TCreateHandleRequest::E_CREATE));
        return Shard->CreateHandle(request).GetValueSync();
    }

    ui64 CreateHandleOk(const TString& name, ui64 requestId)
    {
        auto response = CreateHandle(name, requestId);
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        return response.GetHandle();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardDupCacheTest, ReplaysCreateHandle)
{
    TShardFixture fx;

    const ui64 handle = fx.CreateHandleOk("file", 1 /* requestId */);
    EXPECT_EQ(handle, fx.CreateHandleOk("file", 1 /* requestId */));
    EXPECT_NE(handle, fx.CreateHandleOk("file", 2 /* requestId */));

    fx.Restart();
    EXPECT_EQ(handle, fx.CreateHandleOk("file", 1 /* requestId */));
}

TEST(HashTableIndexShardDupCacheTest, CollectsStats)
{
    TShardFixture fx;

    const auto stats = [&]
    {
        TFileSystemShardStats stats;
        auto error = fx.Shard->CollectStats(&stats).GetValueSync();
        Y_ABORT_UNLESS(!HasError(error), "%s", FormatError(error).c_str());
        return stats;
    };

    EXPECT_EQ(0U, stats().UsedDupCacheEntryCount);
    const ui64 totalCount = stats().TotalDupCacheEntryCount;
    EXPECT_LT(0U, totalCount);

    fx.CreateHandleOk("file1", 1 /* requestId */);
    fx.CreateHandleOk("file2", 2 /* requestId */);
    fx.CreateHandleOk("file1", 1 /* requestId */);
    EXPECT_EQ(2U, stats().UsedDupCacheEntryCount);

    fx.Restart();
    EXPECT_EQ(2U, stats().UsedDupCacheEntryCount);
    EXPECT_EQ(totalCount, stats().TotalDupCacheEntryCount);
}

TEST(HashTableIndexShardDupCacheTest, DoesNotReplayClosedHandle)
{
    TShardFixture fx;

    const ui64 handle = fx.CreateHandleOk("file", 1 /* requestId */);

    TDestroyHandleRequest request;
    SetSession(*request.MutableHeaders());
    request.SetHandle(handle);
    auto response = fx.Shard->DestroyHandle(request).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    EXPECT_NE(handle, fx.CreateHandleOk("file", 1 /* requestId */));
}

TEST(HashTableIndexShardDupCacheTest, DoesNotReplayAfterResetSession)
{
    TShardFixture fx;

    const ui64 handle = fx.CreateHandleOk("file", 1 /* requestId */);

    TResetSessionRequest request;
    SetSession(*request.MutableHeaders());
    auto response = fx.Shard->ResetSession(request).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    EXPECT_NE(handle, fx.CreateHandleOk("file", 1 /* requestId */));
}

TEST(HashTableIndexShardDupCacheTest, EvictsOldestEntry)
{
    TShardFixture fx;

    TVector<ui64> handles;
    for (ui64 requestId = 1; requestId <= DupCacheEntriesPerSession + 1;
            ++requestId)
    {
        handles.push_back(fx.CreateHandleOk("file", requestId));
    }

    EXPECT_EQ(handles.back(), fx.CreateHandleOk("file", handles.size()));
    EXPECT_NE(handles.front(), fx.CreateHandleOk("file", 1 /* requestId */));
}

TEST(HashTableIndexShardDupCacheTest, DropsEntryUponFailedWrite)
{
    TShardFixture fx;

    fx.Group->WriteError.Set(MakeError(E_REJECTED), 1 /* ttl */);
    auto response = fx.CreateHandle("file", 1 /* requestId */);
    ASSERT_EQ(E_REJECTED, response.GetError().GetCode())
        << FormatError(response.GetError());

    fx.CreateHandleOk("file", 1 /* requestId */);
}
