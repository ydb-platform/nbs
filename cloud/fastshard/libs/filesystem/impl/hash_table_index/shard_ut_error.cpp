#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/util/logger.h>

#include <library/cpp/json/json_reader.h>

#include <util/datetime/base.h>

#include <gtest/gtest.h>

#include <functional>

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

struct TStorageFixture
{
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    std::shared_ptr<TInMemoryStorageGroup> Group =
        std::make_shared<TInMemoryStorageGroup>(PageSize, PageCount);

    TStorageFixture()
    {
        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetSessionsPerGroup(SessionsPerGroup);
        Config.SetExpectedGroupCapacity(PageCount * PageSize);
        Config.SetPageSize(PageSize);
    }
};

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 PageClusterSize = 8 * PageSize;
constexpr ui64 OldTime = 1;

constexpr ui32 CreateFlag = ProtoFlag(TCreateHandleRequest::E_CREATE);
constexpr ui32 ExclusiveFlag = ProtoFlag(TCreateHandleRequest::E_EXCLUSIVE);
constexpr ui32 WriteFlag = ProtoFlag(TCreateHandleRequest::E_WRITE);
constexpr ui32 TruncateFlag = ProtoFlag(TCreateHandleRequest::E_TRUNCATE);
constexpr ui32 PunchHoleFlags =
    ProtoFlag(TAllocateDataRequest::F_PUNCH_HOLE) |
    ProtoFlag(TAllocateDataRequest::F_KEEP_SIZE);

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
    InitSession(*shard);
    return shard;
}

// Creates a file of the given size, returns its handle.
ui64 CreateFile(IFileSystemShard& shard, const TString& name, ui64 size)
{
    TCreateHandleRequest request;
    SetSession(*request.MutableHeaders());
    request.SetNodeId(NFileSystem::RootNodeId);
    request.SetName(name);
    request.SetMode(0644);
    request.SetFlags(
        ProtoFlag(TCreateHandleRequest::E_CREATE) |
        ProtoFlag(TCreateHandleRequest::E_READ) |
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
    SetSession(*request.MutableHeaders());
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

TNodeAttr GetNodeAttr(IFileSystemShard& shard, const TString& name)
{
    TGetNodeAttrRequest request;
    request.SetNodeId(NFileSystem::RootNodeId);
    request.SetName(name);
    auto response = shard.GetNodeAttr(request).GetValueSync();
    EXPECT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    return response.GetNode();
}

TString ReadData(
    IFileSystemShard& shard,
    ui64 handle,
    ui64 offset,
    ui64 length)
{
    TReadDataRequest request;
    request.SetHandle(handle);
    request.SetOffset(offset);
    request.SetLength(length);
    auto response = shard.ReadData(request).GetValueSync();
    EXPECT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    return response.GetBuffer();
}

ui32 Truncate(IFileSystemShard& shard, ui64 nodeId, ui64 size)
{
    TSetNodeAttrRequest request;
    request.SetNodeId(nodeId);
    request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE));
    request.MutableUpdate()->SetSize(size);
    return shard.SetNodeAttr(request).GetValueSync().GetError().GetCode();
}

ui32 AllocateData(
    IFileSystemShard& shard,
    ui64 handle,
    ui64 offset,
    ui64 length,
    ui32 flags)
{
    TAllocateDataRequest request;
    request.SetHandle(handle);
    request.SetOffset(offset);
    request.SetLength(length);
    request.SetFlags(flags);
    return shard.AllocateData(request).GetValueSync().GetError().GetCode();
}

TCreateHandleResponse OpenNode(
    IFileSystemShard& shard,
    ui64 nodeId,
    const TString& name,
    ui32 flags)
{
    TCreateHandleRequest request;
    SetSession(*request.MutableHeaders());
    request.SetNodeId(nodeId);
    request.SetName(name);
    request.SetMode(0644);
    request.SetFlags(flags);
    return shard.CreateHandle(request).GetValueSync();
}

// Sets mtime and ctime to a value which is never equal to the current time.
void SetOldTime(IFileSystemShard& shard, ui64 nodeId)
{
    TSetNodeAttrRequest request;
    request.SetNodeId(nodeId);
    request.SetFlags(
        ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_MTIME) |
        ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_CTIME));
    request.MutableUpdate()->SetMTime(OldTime);
    request.MutableUpdate()->SetCTime(OldTime);
    auto response = shard.SetNodeAttr(request).GetValueSync();
    EXPECT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
}

TFileSystemShardStats CollectStats(IFileSystemShard& shard)
{
    TFileSystemShardStats stats;
    auto e = shard.CollectStats(&stats).GetValueSync();
    EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
    return stats;
}

// Waits for the condition for less time than a hung write waits for TearDown.
bool WaitUntil(const std::function<bool()>& condition)
{
    const TInstant deadline = TInstant::Now() + TDuration::Seconds(10);
    while (!condition()) {
        if (TInstant::Now() >= deadline) {
            return false;
        }

        Sleep(TDuration::MilliSeconds(10));
    }

    return true;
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

    InitSession(*shard);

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
        SetSession(*request.MutableHeaders());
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
        SetSession(*request.MutableHeaders());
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
        SetSession(*request.MutableHeaders());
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
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle1);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle1);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_FALSE, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle2);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    shard->TearDown().Wait();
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

    InitSession(*shard);

    TCreateHandleRequest request;
    SetSession(*request.MutableHeaders());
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

    shard->TearDown().Wait();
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

    InitSession(*shard);

    auto create = [&](const TString& name)
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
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
    ASSERT_EQ(4U, links.size());
    // The chain is unbroken, and the lsn nobody wrote is not in it.
    EXPECT_EQ(links[0].Lsn, links[1].PrevLsn);
    EXPECT_EQ(links[1].Lsn, links[2].PrevLsn);
    EXPECT_EQ(links[2].Lsn, links[3].PrevLsn);
    EXPECT_EQ(links[1].Lsn, links[0].Lsn + 1);
    EXPECT_EQ(links[2].Lsn, links[1].Lsn + 1);
    EXPECT_GT(links[3].Lsn, links[2].Lsn + 1);

    shard->TearDown().Wait();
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
        shard->TearDown().Wait();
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

        {
            auto error = TryInitSession(*shard);
            EXPECT_EQ(E_INVALID_STATE, error.GetCode()) << FormatError(error);
        }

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
            SetSession(*request.MutableHeaders());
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

        InitSession(*shard);

        {
            TCreateHandleRequest request;
            SetSession(*request.MutableHeaders());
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

        shard->TearDown().Wait();
    }
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfLargeUnlinkedFileInBackground)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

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

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfOrphanNodeAfterRestart)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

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

    shard->TearDown().Wait();
    shard.reset();

    //
    // The next generation of the shard finds the orphan node and finishes
    // the cleanup.
    //

    fx.Group->WritesBeforeRejection = Max<ui64>();
    shard = CreateShard(fx);
    ASSERT_TRUE(WaitForUsage(*shard, 0, 0));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, TearsDownStorageWhenCleanupWriteHangs)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 40_MB;
    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));

    //
    // UnlinkNode succeeds and releases a part of the file, the background
    // cleanup of the rest hangs.
    //

    fx.Group->WritesBeforeHang = 1;
    ASSERT_EQ(S_OK, UnlinkNode(*shard, "file1"));
    ASSERT_TRUE(WaitUntil([&] { return fx.Group->HasHungWrite.load(); }));

    //
    // TearDown should reach the storage while the write still hangs: only the
    // storage can cancel the write and release the devices.
    //

    shard->TearDown().Wait();
    ASSERT_TRUE(WaitUntil([&] { return fx.Group->TornDown.isSet(); }));
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfBigTruncatedFileInBackground)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;
    auto shard = CreateShard(fx);

    //
    // More page clusters than a single log record releases.
    //

    const ui64 fileSize = 40_MB;
    const ui64 pageCount = fileSize / PageSize;
    const ui64 pagesPerCluster = PageClusterSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    //
    // The new size is seen at once, the pages are released later.
    //

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, PageClusterSize));
    ASSERT_EQ(PageClusterSize, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_TRUE(WaitForUsage(*shard, 1, pagesPerCluster));

    //
    // The file can grow again.
    //

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, fileSize));
    ASSERT_EQ(TString(PageSize, 0), ReadData(*shard, handle, 1_MB, PageSize));

    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));
    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfTruncatedFileAfterRestart)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 40_MB;
    const ui64 pageCount = fileSize / PageSize;
    const ui64 pagesPerCluster = PageClusterSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    //
    // SetNodeAttr succeeds and releases a part of the tail, the background
    // release of the rest is rejected.
    //

    fx.Group->WritesBeforeRejection = 1;
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, PageClusterSize));
    ASSERT_EQ(PageClusterSize, GetNodeAttr(*shard, "file1").GetSize());

    const auto stats = CollectStats(*shard);
    ASSERT_LT(pagesPerCluster, stats.UsedPageCount);
    ASSERT_GT(pageCount, stats.UsedPageCount);

    //
    // The data which is not released yet is not seen, and the file cannot
    // grow over it. Another error code is injected to tell that the shard
    // rejects the request before it gets to the storage.
    //

    fx.Group->WriteError.Set(MakeError(E_IO), Max<ui64>());

    ASSERT_EQ(
        TString(PageSize, 0),
        ReadData(*shard, handle, PageClusterSize, PageSize));
    ASSERT_EQ(E_REJECTED, Truncate(*shard, nodeId, 2 * PageClusterSize));
    ASSERT_EQ(E_IO, Truncate(*shard, nodeId, PageClusterSize));

    shard->TearDown().Wait();
    shard.reset();

    //
    // The next generation of the shard finds the truncated node and
    // finishes the release.
    //

    fx.Group->WriteError.Set({}, 0);
    fx.Group->WritesBeforeRejection = Max<ui64>();
    shard = CreateShard(fx);
    ASSERT_TRUE(WaitForUsage(*shard, 1, pagesPerCluster));

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, 2 * PageClusterSize));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesOfUnlinkedTruncatedFile)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 40_MB;
    const ui64 pageCount = fileSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    //
    // The file is destroyed while it has pages to release past its size.
    //

    fx.Group->WritesBeforeRejection = 1;
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, PageClusterSize));

    fx.Group->WritesBeforeRejection = Max<ui64>();
    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));
    ASSERT_EQ(S_OK, UnlinkNode(*shard, "file1"));
    ASSERT_TRUE(WaitForUsage(*shard, 0, 0));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, PunchesLargeHoleWithSeveralLogRecords)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    //
    // More page clusters than a single log record releases.
    //

    const ui64 fileSize = 40_MB;
    const ui64 pageCount = fileSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    //
    // The first log record is written, the second one is rejected. Only the
    // start of the range is zeroed.
    //

    fx.Group->WritesBeforeRejection = 1;
    ASSERT_EQ(
        E_REJECTED,
        AllocateData(*shard, handle, 0, fileSize, PunchHoleFlags));

    const auto stats = CollectStats(*shard);
    ASSERT_LT(0ULL, stats.UsedPageCount);
    ASSERT_GT(pageCount, stats.UsedPageCount);
    ASSERT_EQ(TString(PageSize, 0), ReadData(*shard, handle, 0, PageSize));
    ASSERT_EQ(
        TString(PageSize, 'a'),
        ReadData(*shard, handle, fileSize - PageSize, PageSize));

    //
    // The repeated request zeroes the rest.
    //

    fx.Group->WritesBeforeRejection = Max<ui64>();
    ASSERT_EQ(S_OK, AllocateData(*shard, handle, 0, fileSize, PunchHoleFlags));
    ASSERT_EQ(0ULL, CollectStats(*shard).UsedPageCount);
    ASSERT_EQ(fileSize, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(TString(fileSize, 0), ReadData(*shard, handle, 0, fileSize));

    //
    // The released pages can be used again: both files do not fit the shard.
    //

    CreateFile(*shard, "file2", fileSize);
    ASSERT_EQ(pageCount, CollectStats(*shard).UsedPageCount);

    shard->TearDown().Wait();
    shard.reset();

    //
    // The next generation of the shard sees the same state.
    //

    shard = CreateShard(fx);
    ASSERT_EQ(pageCount, CollectStats(*shard).UsedPageCount);
    ASSERT_EQ(fileSize, GetNodeAttr(*shard, "file1").GetSize());

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, PunchesHoleInFileOfSizeCloseToMax)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 1_MB;
    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, Max<ui64>()));

    //
    // Nothing was written past fileSize, so there is nothing to look through.
    //

    ASSERT_EQ(
        S_OK,
        AllocateData(*shard, handle, 0, Max<ui64>(), PunchHoleFlags));
    ASSERT_EQ(0ULL, CollectStats(*shard).UsedPageCount);
    ASSERT_EQ(Max<ui64>(), GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(TString(fileSize, 0), ReadData(*shard, handle, 0, fileSize));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, DoesNotGrowFileOverUnreleasedData)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    //
    // More page clusters than two log records release: the changes of the
    // frozen cleanup attempt are visible and must not release the rest.
    //

    const ui64 fileSize = 72_MB;
    const ui64 pagesPerCluster = PageClusterSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();

    //
    // Truncate releases a part of the tail, the background release of the
    // rest is frozen at its first log record.
    //

    TGate gate;
    ui64 writeCount = 0;
    fx.Group->OnWriteLogRecord = [&](const TLsnLink&) {
        if (writeCount++) {
            gate.Pass();
        }
    };

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, PageClusterSize));
    gate.WaitEntered();

    ASSERT_EQ(E_REJECTED, AllocateData(*shard, handle, 0, fileSize, 0));
    ASSERT_EQ(PageClusterSize, GetNodeAttr(*shard, "file1").GetSize());

    //
    // The file can grow once the tail is released.
    //

    gate.Release();
    ASSERT_TRUE(WaitForUsage(*shard, 1, pagesPerCluster));

    ASSERT_EQ(S_OK, AllocateData(*shard, handle, 0, fileSize, 0));
    ASSERT_EQ(fileSize, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(
        TString(PageSize, 0),
        ReadData(*shard, handle, PageClusterSize, PageSize));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, KeepsDataUponResizeToSizeCloseToMax)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 1_MB;
    const ui64 pageCount = fileSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));

    //
    // Neither of these sizes can be rounded up to PageSize without an
    // overflow.
    //

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, Max<ui64>()));
    ASSERT_EQ(Max<ui64>(), GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(pageCount, CollectStats(*shard).UsedPageCount);

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, Max<ui64>() - 1));
    ASSERT_EQ(Max<ui64>() - 1, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(pageCount, CollectStats(*shard).UsedPageCount);

    //
    // Nothing was written past fileSize, so there is nothing to look
    // through and to release.
    //

    const ui64 writeCount = fx.Group->WriteLinks.size();
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, fileSize));
    ASSERT_EQ(fileSize, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(pageCount, CollectStats(*shard).UsedPageCount);
    ASSERT_EQ(writeCount + 1, fx.Group->WriteLinks.size());

    //
    // The same upon the destruction.
    //

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, Max<ui64>()));
    ASSERT_EQ(S_OK, DestroyHandle(*shard, handle));
    ASSERT_EQ(S_OK, UnlinkNode(*shard, "file1"));
    ASSERT_EQ(writeCount + 4, fx.Group->WriteLinks.size());
    ASSERT_TRUE(WaitForUsage(*shard, 0, 0));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, ZeroesTailUponTruncateFromSizeCloseToMax)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 1_MB;
    const ui64 newSize = 100;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, fileSize / PageSize));

    const TString head = ReadData(*shard, handle, 0, newSize);
    ASSERT_NE(TString(newSize, 0), head);

    //
    // The page cluster which contains newSize stays allocated, its data past
    // newSize should not show up again when the file grows.
    //

    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, Max<ui64>()));
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, newSize));
    ASSERT_TRUE(WaitForUsage(*shard, 1, PageClusterSize / PageSize));
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, PageClusterSize));

    ASSERT_EQ(head, ReadData(*shard, handle, 0, newSize));
    ASSERT_EQ(
        TString(PageClusterSize - newSize, 0),
        ReadData(*shard, handle, newSize, PageClusterSize - newSize));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, TruncatesFileUponCreateHandle)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 1_MB;
    const ui64 pageCount = fileSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();

    //
    // The node is opened by id and by name. The last iteration truncates
    // an empty file.
    //

    struct TCase
    {
        ui64 NodeId;
        TString Name;
        ui32 Flags;
        ui64 Size;
    };

    const TVector<TCase> cases = {
        {nodeId, "", WriteFlag | TruncateFlag, fileSize},
        {NFileSystem::RootNodeId,
         "file1",
         CreateFlag | WriteFlag | TruncateFlag,
         fileSize},
        {nodeId, "", WriteFlag | TruncateFlag, 0},
    };

    for (const auto& c: cases) {
        if (c.Size) {
            TWriteDataRequest request;
            request.SetHandle(handle);
            *request.MutableBuffer() = TString(c.Size, 'a');
            auto response = shard->WriteData(request).GetValueSync();
            ASSERT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
            ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));
        }

        SetOldTime(*shard, nodeId);
        ASSERT_EQ(c.Size, GetNodeAttr(*shard, "file1").GetSize());

        auto response = OpenNode(*shard, c.NodeId, c.Name, c.Flags);
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());

        const auto attr = GetNodeAttr(*shard, "file1");
        for (const auto& a: {attr, response.GetNodeAttr()}) {
            ASSERT_EQ(nodeId, a.GetId());
            ASSERT_EQ(0u, a.GetSize());
            ASSERT_LT(OldTime, a.GetMTime());
            ASSERT_LT(OldTime, a.GetCTime());
        }

        ASSERT_TRUE(WaitForUsage(*shard, 1, 0));
        ASSERT_EQ(S_OK, DestroyHandle(*shard, response.GetHandle()));
    }

    //
    // The old data does not show up after a shorter write.
    //

    TWriteDataRequest request;
    request.SetHandle(handle);
    *request.MutableBuffer() = "bbb";
    auto response = shard->WriteData(request).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(3u, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_EQ(S_OK, Truncate(*shard, nodeId, PageSize));
    ASSERT_EQ(
        "bbb" + TString(PageSize - 3, 0),
        ReadData(*shard, handle, 0, PageSize));

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, KeepsDataUponFailedCreateHandleWithTruncate)
{
    TStorageFixture fx;
    auto shard = CreateShard(fx);

    const ui64 fileSize = 1_MB;
    const ui64 pageCount = fileSize / PageSize;

    const ui64 handle = CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, pageCount));
    SetOldTime(*shard, nodeId);
    const ui64 handleCount = CollectStats(*shard).UsedHandleCount;

    auto check = [&]
    {
        const auto attr = GetNodeAttr(*shard, "file1");
        ASSERT_EQ(fileSize, attr.GetSize());
        ASSERT_EQ(OldTime, attr.GetMTime());
        ASSERT_EQ(OldTime, attr.GetCTime());

        const auto stats = CollectStats(*shard);
        ASSERT_EQ(pageCount, stats.UsedPageCount);
        ASSERT_EQ(handleCount, stats.UsedHandleCount);

        ASSERT_EQ(
            TString(fileSize, 'a'),
            ReadData(*shard, handle, 0, fileSize));
    };

    //
    // No write access.
    //

    ASSERT_EQ(
        E_FS_INVAL,
        OpenNode(*shard, nodeId, "", TruncateFlag).GetError().GetCode());
    ASSERT_NO_FATAL_FAILURE(check());

    //
    // The file exists.
    //

    ASSERT_EQ(
        E_FS_EXIST,
        OpenNode(
            *shard,
            NFileSystem::RootNodeId,
            "file1",
            CreateFlag | ExclusiveFlag | WriteFlag | TruncateFlag)
            .GetError()
            .GetCode());
    ASSERT_NO_FATAL_FAILURE(check());

    //
    // The log record is not written.
    //

    fx.Group->WriteError.Set(MakeError(E_IO), Max<ui64>());
    ASSERT_EQ(
        E_IO,
        OpenNode(*shard, nodeId, "", WriteFlag | TruncateFlag)
            .GetError()
            .GetCode());
    ASSERT_NO_FATAL_FAILURE(check());
    fx.Group->WriteError.Set({}, 0);

    shard->TearDown().Wait();
}

TEST(HashTableIndexShardErrorTest, ReleasesPagesInBackgroundUponCreateHandle)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;
    auto shard = CreateShard(fx);

    //
    // More page clusters than a single log record releases.
    //

    const ui64 fileSize = 40_MB;

    CreateFile(*shard, "file1", fileSize);
    const ui64 nodeId = GetNodeAttr(*shard, "file1").GetId();
    ASSERT_TRUE(WaitForUsage(*shard, 1, fileSize / PageSize));

    auto response = OpenNode(*shard, nodeId, "", WriteFlag | TruncateFlag);
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_EQ(0u, GetNodeAttr(*shard, "file1").GetSize());
    ASSERT_TRUE(WaitForUsage(*shard, 1, 0));

    shard->TearDown().Wait();
}
