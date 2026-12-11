#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/util/logger.h>

#include <library/cpp/json/json_reader.h>

#include <util/datetime/base.h>

#include <gtest/gtest.h>

#include <atomic>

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

////////////////////////////////////////////////////////////////////////////////

struct TTempError
{
    NCloud::NProto::TError E;
    ui64 Ttl = 0;

    void Set(NCloud::NProto::TError e, ui64 ttl)
    {
        E = std::move(e);
        Ttl = ttl;
    }

    auto Get()
    {
        if (!Ttl) {
            return MakeError(S_OK);
        }

        --Ttl;
        return E;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestStorageGroup: IStorageGroup
{
    //
    // Deliberately not brace-initialized: TBuffer(size_t) is implicit, so
    // {PageCount} would create a single buffer instead of PageCount empty
    // pages.
    //

    TVector<TBuffer> Pages = TVector<TBuffer>(PageCount);
    TTempError ReadError;
    TTempError WriteError;
    // Once the given number of writes succeeds, the rest are rejected.
    std::atomic<ui64> WritesBeforeRejection = Max<ui64>();
    ui64 LastLsn = 0;
    TVector<TLsnLink> WriteLinks;

    TResultOrError<ui64> Init(ui64 generation) override
    {
        Y_UNUSED(generation);

        return LastLsn;
    }

    void TearDown() override
    {}

    NCloud::NProto::TError WriteLogRecord(
        NCloud::NProto::TDeviceRequestHeaders headers,
        TVector<TPageGroup> pageGroups,
        TLsnLink link) override
    {
        Y_UNUSED(headers);

        auto e = WriteError.Get();
        if (HasError(e)) {
            return e;
        }

        if (WritesBeforeRejection == 0) {
            return MakeError(E_REJECTED, "write rejected");
        }

        if (WritesBeforeRejection != Max<ui64>()) {
            --WritesBeforeRejection;
        }

        WriteLinks.push_back(link);
        for (auto& pg: pageGroups) {
            for (ui64 i = 0; i < pg.Content.size(); ++i) {
                Pages[pg.FirstPageNo + i] = std::move(pg.Content[i]);
            }
        }

        return {};
    }

    NCloud::NProto::TError ReadPages(
        NCloud::NProto::TDeviceRequestHeaders headers,
        const TVector<TPageGroupRef>& pageGroupRefs,
        TVector<TPageGroup>* pageGroups) override
    {
        Y_UNUSED(headers);

        auto e = ReadError.Get();
        if (HasError(e)) {
            return e;
        }

        for (const auto& pgr: pageGroupRefs) {
            auto& pg = pageGroups->emplace_back();
            pg.FirstPageNo = pgr.FirstPageNo;
            for (ui64 i = 0; i < pgr.PageCount; ++i) {
                pg.Content.push_back(Pages[pgr.FirstPageNo + i]);
                if (pg.Content.back().Empty()) {
                    pg.Content.back().Fill(0, PageSize);
                }
            }
        }

        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TStorageFixture
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    std::shared_ptr<TTestStorageGroup> Group =
        std::make_shared<TTestStorageGroup>();

    TStorageFixture()
    {
        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetExpectedGroupCapacity(64_MB);
        Config.SetPageSize(PageSize);
    }
};

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 PageClusterSize = 8 * PageSize;

IFileSystemShardPtr CreateShard(TStorageFixture& fx)
{
    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        fx.Group,
        fx.Config);
    auto e = shard->Init().GetValueSync();
    EXPECT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    return shard;
}

// Creates a file of the given size, returns its handle.
ui64 CreateFile(IFileSystemShard& shard, const TString& name, ui64 size)
{
    TCreateHandleRequest request;
    request.SetNodeId(NFileSystem::RootNodeId);
    request.SetName(name);
    request.SetMode(0644);
    request.SetFlags(
        ProtoFlag(TCreateHandleRequest::E_CREATE) |
        ProtoFlag(TCreateHandleRequest::E_WRITE));
    auto response = shard.CreateHandle(request).GetValueSync();
    EXPECT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    const ui64 handle = response.GetHandle();

    const TString data(1_MB, 'a');
    for (ui64 offset = 0; offset < size; offset += data.size()) {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(offset);
        *request.MutableBuffer() = data;
        auto response = shard.WriteData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    return handle;
}

ui32 DestroyHandle(IFileSystemShard& shard, ui64 handle)
{
    TDestroyHandleRequest request;
    request.SetHandle(handle);
    return shard.DestroyHandle(request).GetValueSync().GetError().GetCode();
}

ui32 UnlinkNode(IFileSystemShard& shard, const TString& name)
{
    TUnlinkNodeRequest request;
    request.SetNodeId(NFileSystem::RootNodeId);
    request.SetName(name);
    return shard.UnlinkNode(request).GetValueSync().GetError().GetCode();
}

TFileSystemShardStats CollectStats(IFileSystemShard& shard)
{
    TFileSystemShardStats stats;
    auto e = shard.CollectStats(&stats).GetValueSync();
    EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
    return stats;
}

// Waits until the shard holds the given number of nodes and data pages.
bool WaitForUsage(IFileSystemShard& shard, ui64 nodeCount, ui64 pageCount)
{
    const TInstant deadline = TInstant::Now() + TDuration::Seconds(30);
    for (;;) {
        const auto stats = CollectStats(shard);
        if (stats.UsedNodeCount == nodeCount &&
            stats.UsedPageCount == pageCount)
        {
            return true;
        }

        if (TInstant::Now() >= deadline) {
            return false;
        }

        Sleep(TDuration::MilliSeconds(10));
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardErrorTest, CreatesHandles)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        fx.Group,
        fx.Config);
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui32 expectedMode = S_IFREG | 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 create = ProtoFlag(TCreateHandleRequest::E_CREATE);
    const ui32 createExcl =
        create | ProtoFlag(TCreateHandleRequest::E_EXCLUSIVE);

    fx.Group->ReadError.Set(MakeError(E_REJECTED), 1 /* ttl */);

    {
        TCreateHandleRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        request.SetFlags(createExcl);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(E_REJECTED, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    ui64 nodeId = 0;
    ui64 handle1 = 0;
    {
        TCreateHandleRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        request.SetFlags(createExcl);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(uid, response.GetNodeAttr().GetUid());
        EXPECT_EQ(gid, response.GetNodeAttr().GetGid());
        EXPECT_EQ(
            static_cast<ui32>(E_REGULAR_NODE),
            response.GetNodeAttr().GetType());
        EXPECT_EQ(expectedMode, response.GetNodeAttr().GetMode());
        nodeId = response.GetNodeAttr().GetId();
        handle1 = response.GetHandle();
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto f = shard->GetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(nodeId, response.GetNode().GetId());
        EXPECT_EQ(uid, response.GetNode().GetUid());
        EXPECT_EQ(gid, response.GetNode().GetGid());
        EXPECT_EQ(
            static_cast<ui32>(E_REGULAR_NODE),
            response.GetNode().GetType());
        EXPECT_EQ(expectedMode, response.GetNode().GetMode());
    }

    ui64 handle2 = 0;
    {
        TCreateHandleRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        request.SetFlags(create);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(nodeId, response.GetNodeAttr().GetId());
        EXPECT_EQ(uid, response.GetNodeAttr().GetUid());
        EXPECT_EQ(gid, response.GetNodeAttr().GetGid());
        EXPECT_EQ(
            static_cast<ui32>(E_REGULAR_NODE),
            response.GetNodeAttr().GetType());
        EXPECT_EQ(expectedMode, response.GetNodeAttr().GetMode());
        handle2 = response.GetHandle();
        EXPECT_NE(handle2, handle1);
    }

    {
        TDestroyHandleRequest request;
        request.SetHandle(handle1);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TDestroyHandleRequest request;
        request.SetHandle(handle1);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(NCloud::E_FS_BADHANDLE, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TDestroyHandleRequest request;
        request.SetHandle(handle2);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardErrorTest, NumbersRecordsAboveTheStorageGroupLsn)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;
    fx.Group->LastLsn = 41;

    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        fx.Group,
        fx.Config);
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    TCreateHandleRequest request;
    request.SetNodeId(NFileSystem::RootNodeId);
    request.SetName("file1");
    request.SetMode(0644);
    request.SetFlags(ProtoFlag(TCreateHandleRequest::E_CREATE));
    auto response = shard->CreateHandle(request).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());

    const auto& links = fx.Group->WriteLinks;
    ASSERT_FALSE(links.empty());
    EXPECT_EQ(42U, links.front().Lsn);
    EXPECT_EQ(41U, links.front().PrevLsn);
}

TEST(HashTableIndexShardErrorTest, LinksPastTheLsnOfAnOperationThatWroteNothing)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = CreateHashTableIndexFileSystemShard(
        "fs0",
        ShardNo,
        1 /* generation */,
        fx.Group,
        fx.Config);
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    auto create = [&](const TString& name)
    {
        TCreateHandleRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.SetMode(0644);
        request.SetFlags(
            ProtoFlag(TCreateHandleRequest::E_CREATE)
            | ProtoFlag(TCreateHandleRequest::E_EXCLUSIVE));
        return shard->CreateHandle(request).GetValueSync().GetError();
    };

    auto error = create("file1");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    // The same name again: the op takes an lsn and writes nothing with it.
    error = create("file1");
    ASSERT_TRUE(HasError(error));

    error = create("file2");
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    const auto& links = fx.Group->WriteLinks;
    ASSERT_EQ(3U, links.size());
    // The chain is unbroken, and the lsn nobody wrote is not in it.
    EXPECT_EQ(links[0].Lsn, links[1].PrevLsn);
    EXPECT_EQ(links[1].Lsn, links[2].PrevLsn);
    EXPECT_EQ(links[1].Lsn, links[0].Lsn + 1);
    EXPECT_GT(links[2].Lsn, links[1].Lsn + 1);
}

TEST(HashTableIndexShardErrorTest, EntersErrorStateUponBrokenFormatPage)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    TStringStream json;

    //
    // Fetching component layouts.
    //

    {
        auto shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            1 /* generation */,
            fx.Group,
            fx.Config);
        {
            auto e = shard->Init().GetValueSync();
            ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
        }

        shard->DumpLayoutJson(json);
        shard->TearDown();
    }

    NJson::TJsonValue parsed;
    ASSERT_TRUE(NJson::ReadJsonTree(json.Str(), &parsed)) << json.Str();
    const auto& components = parsed["components"].GetArray();

    //
    // Checking corruption detection and Format().
    //

    for (const auto& c: components) {
        if (c["name"].GetStringSafe() == "DataPages") {
            //
            // DataPages section doesn't have a separate format guard.
            //

            continue;
        }

        const ui64 off = c["offsetBytes"].GetUIntegerSafe();
        const ui64 pageNo = off / PageSize;

        //
        // Corrupting the format page.
        //

        TVector<TPageGroup> pageGroups;
        TBuffer page;
        page.Resize(PageSize);
        memset(page.Data(), 1, PageSize);
        pageGroups.push_back(
            TPageGroup{.FirstPageNo = pageNo, .Content = {page}});
        auto e = fx.Group->WriteLogRecord(
            {} /* headers */,
            std::move(pageGroups),
            TLsnLink{});
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();

        //
        // Shard initialization should fail.
        //

        auto shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            1 /* generation */,
            fx.Group,
            fx.Config);
        e = shard->Init().GetValueSync();
        ASSERT_EQ(S_FALSE, e.GetCode()) << e.GetMessage();

        //
        // Requests should return an error.
        //

        const TString file1 = "file1";
        const ui32 mode = 0644;
        const ui64 uid = 111;
        const ui64 gid = 222;

        const ui32 create = ProtoFlag(TCreateHandleRequest::E_CREATE);
        const ui32 createExcl =
            create | ProtoFlag(TCreateHandleRequest::E_EXCLUSIVE);

        {
            TCreateHandleRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName(file1);
            request.SetMode(mode);
            request.SetUid(uid);
            request.SetGid(gid);
            request.SetFlags(createExcl);
            auto f = shard->CreateHandle(request);
            auto response = f.GetValueSync();
            EXPECT_EQ(E_INVALID_STATE, response.GetError().GetCode())
                << FormatError(response.GetError());
        }

        //
        // Format should work.
        //

        e = shard->Format().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();

        //
        // Requests should work after formatting.
        //

        {
            TCreateHandleRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName(file1);
            request.SetMode(mode);
            request.SetUid(uid);
            request.SetGid(gid);
            request.SetFlags(createExcl);
            auto f = shard->CreateHandle(request);
            auto response = f.GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
        }

        shard->TearDown();
    }
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfLargeUnlinkedFileInBackground)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    //
    // More page clusters than a single log record releases.
    //

    const ui64 fileSize = 40_MB;
    const ui64 pageCount = fileSize / PageSize;

    ui64 handle = CreateFile(*shard, "file1", fileSize);
    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    ASSERT_EQ(S_OK, UnlinkNode(*shard, "file1"));
    ASSERT_TRUE(WaitForUsage(*shard, 0, 0));

    //
    // The same upon the destruction of the last handle of an unlinked file.
    //

    handle = CreateFile(*shard, "file1", fileSize);
    ASSERT_EQ(S_OK, UnlinkNode(*shard, "file1"));
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));
    ASSERT_TRUE(WaitForUsage(*shard, 0, 0));

    shard->TearDown();
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfOrphanNodeAfterRestart)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 40_MB;
    const ui64 pageCount = fileSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    //
    // UnlinkNode succeeds and releases a part of the file, the background
    // cleanup of the rest is rejected.
    //

    fx.Group->WritesBeforeRejection = 1;
    ASSERT_EQ(S_OK, UnlinkNode(*shard, "file1"));

    const auto stats = CollectStats(*shard);
    ASSERT_EQ(1U, stats.UsedNodeCount);
    ASSERT_EQ(0U, stats.UsedNameCount);
    ASSERT_LT(0U, stats.UsedPageCount);
    ASSERT_GT(pageCount, stats.UsedPageCount);
    ASSERT_EQ(0U, stats.UsedPageCount % (PageClusterSize / PageSize));

    shard->TearDown();
    shard.reset();

    //
    // The next generation of the shard finds the orphan node and finishes
    // the cleanup.
    //

    fx.Group->WritesBeforeRejection = Max<ui64>();
    shard = CreateShard(fx);
    ASSERT_TRUE(WaitForUsage(*shard, 0, 0));

    shard->TearDown();
}
