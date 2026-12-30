#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/factory/group_factory.h>
#include <cloud/fastshard/libs/filesystem/impl/factory/shard_factory.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard.h>
#include <cloud/fastshard/libs/filesystem/impl/hash_table_index/shard_ut_helpers.h>

#include <cloud/fastshard/libs/fiber/testlib/silk_env.h>
#include <cloud/fastshard/libs/sn/impl/storage_node.h>
#include <cloud/fastshard/libs/sn/server/server.h>
#include <cloud/fastshard/libs/sn/testlib/fake_storage_node.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/util/logger.h>

#include <library/cpp/testing/common/network.h>

#include <util/system/tempfile.h>

#include <gtest/gtest.h>

using namespace NCloud;
using namespace NFileStore;
using namespace NFileStore::NProto;
using namespace NCloud::NFastShard;
using silk::FiberScheduler;

////////////////////////////////////////////////////////////////////////////////
// This is deliberately not a unit test now. This test deliberately bootstraps
// the whole stack:
// * several storage nodes on top of files
// * storage node server
// * storage node clients
// * storage group
// * shard implementation on top of this group
//
// This could've been an integration pytest but that would require adding a
// storage node daemon as well and also it's less convenient to debug pytests
// than to debug gtests.

namespace {

////////////////////////////////////////////////////////////////////////////////

[[maybe_unused]] auto* const gEnv =
    ::testing::AddGlobalTestEnvironment(MakeSilkTestEnv());

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ShardNo = 1;
constexpr size_t PageSize = 4_KB;
constexpr size_t PageCount = 128_MB / PageSize;
constexpr size_t FileSize = PageSize * PageCount;
constexpr size_t NodesPerGroup = 64;
constexpr size_t SessionsPerGroup = 256;

////////////////////////////////////////////////////////////////////////////////
// Test fixture:
// * allocates a file
// * allocates a port
// * runs a storage node on top of that file
// * and a storage node server on top of that node

struct TStorageNodeFixture
{
    TTempFileHandle File;
    NTesting::TPortHolder Port;
    IStorageNodePtr Node;
    IServerPtr Server;

    TStorageNodeFixture()
        : File(TTempFileHandle::InCurrentDir("impl-hash_table_index-ut"))
        , Port(NTesting::GetFreePort())
    {
        File.Resize(FileSize);
        File.Close();
        Node = CreateNaiveFileStorageNode(File.Name());
        Server = CreateServer(Port, Node);
        Server->Start();
    }

    ~TStorageNodeFixture()
    {
        Server->Stop();
    }
};

////////////////////////////////////////////////////////////////////////////////
// Test fixture:
// * creates N storage node fixtures
// * sets up shard config using the endpoints of those storage nodes
// * creates the shard and tears it down at the end

struct TStorageFixture
{
    static constexpr ui32 NodeCount = 1;
    TVector<TStorageNodeFixture> Nodes;
    NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    IFileSystemShardPtr Shard;

    TStorageFixture()
        : Nodes(NodeCount)
    {
        auto* sg = Config.AddStorageGroups();
        for (auto& node: Nodes) {
            auto* d = sg->AddDevices();
            d->SetHost("localhost");
            d->SetPort(node.Port);
            d->SetDeviceId("doesn't-matter");
        }

        Config.SetNodesPerGroup(NodesPerGroup);
        Config.SetSessionsPerGroup(SessionsPerGroup);
        Config.SetExpectedGroupCapacity(FileSize);
        Config.SetPageSize(PageSize);

        Shard = CreateHashTableIndexFileSystemShard(
            "fs0",
            ShardNo,
            1 /* generation */,
            CreateStorageGroup("fs0", Config).ExtractResult(),
            Config);
    }

    ~TStorageFixture()
    {
        Shard->TearDown().Wait();
    }
};

////////////////////////////////////////////////////////////////////////////////

TString GenerateValidateData(ui32 size, ui32 seed = 0)
{
    TString data(size, 0);
    for (ui32 i = 0; i < size; ++i) {
        data[i] = 'A' + ((i + seed) % ('Z' - 'A' + 1));
    }
    return data;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(HashTableIndexShardTest, CreatesFiles)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui32 expectedMode = S_IFREG | 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    ui64 nodeId = 0;
    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetUid(uid);
        request.SetGid(gid);
        request.MutableFile()->SetMode(mode);
        auto f = shard->CreateNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        nodeId = response.GetNode().GetId();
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

    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        auto f = shard->UnlinkNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto f = shard->GetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(NCloud::E_FS_NOENT, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, CreatesLinks)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui32 expectedMode = S_IFREG | 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    ui64 nodeId = 0;
    ui64 ctime = 0;
    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetUid(uid);
        request.SetGid(gid);
        request.MutableFile()->SetMode(mode);
        auto f = shard->CreateNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        nodeId = response.GetNode().GetId();
        ctime = response.GetNode().GetCTime();
    }

    const TString link1 = "link1";

    ui64 ctime2 = 0;
    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(link1);
        request.MutableLink()->SetTargetNode(nodeId);
        auto f = shard->CreateNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(nodeId, response.GetNode().GetId());
        ctime2 = response.GetNode().GetCTime();
        EXPECT_GT(ctime2, ctime);
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(link1);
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
        EXPECT_EQ(2U, response.GetNode().GetLinks());
        EXPECT_EQ(ctime2, response.GetNode().GetCTime());
    }

    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        auto f = shard->UnlinkNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(link1);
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
        EXPECT_EQ(1U, response.GetNode().GetLinks());
    }

    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(link1);
        auto f = shard->UnlinkNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto f = shard->GetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(NCloud::E_FS_NOENT, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, ValidatesRequests)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    const ui32 mode = 0644;
    const ui32 expectedMode = S_IFREG | 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("a-very-very-very-very-long-name-for-this-impl");
        request.SetUid(uid);
        request.SetGid(gid);
        request.MutableFile()->SetMode(mode);
        auto f = shard->CreateNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(NCloud::E_FS_NAMETOOLONG, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    ui64 nodeId = 0;
    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("a-normal-name");
        request.SetUid(uid);
        request.SetGid(gid);
        request.MutableFile()->SetMode(mode);
        auto f = shard->CreateNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        nodeId = response.GetNode().GetId();
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("a-normal-name");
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

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(NFileSystem::RootNodeId + 1);
        request.SetName("a-normal-name");
        auto f = shard->GetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(NCloud::E_FS_NOENT, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, CreatesHandles)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui32 expectedMode = S_IFREG | 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 create = ProtoFlag(TCreateHandleRequest::E_CREATE);
    const ui32 createExcl =
        create | ProtoFlag(TCreateHandleRequest::E_EXCLUSIVE);

    {
        TCreateHandleRequest request;
        request.MutableHeaders()->SetClientId("no-such-client");
        request.MutableHeaders()->SetSessionId("no-such-session");
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        request.SetFlags(createExcl);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(E_FS_INVALID_SESSION, response.GetError().GetCode())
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
        EXPECT_EQ(1U, response.GetNodeAttr().GetLinks());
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
        EXPECT_EQ(1U, response.GetNode().GetLinks());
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

        //
        // Links still equal to 1, handles are tracked separately.
        //

        EXPECT_EQ(1U, response.GetNodeAttr().GetLinks());
        handle2 = response.GetHandle();
        EXPECT_NE(handle2, handle1);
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

        //
        // Links still equal to 1, handles are tracked separately.
        //

        EXPECT_EQ(1U, response.GetNode().GetLinks());
    }

    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        auto f = shard->UnlinkNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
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

        //
        // Links equal to 0, the node is alive because there're open handles.
        //

        EXPECT_EQ(0U, response.GetNode().GetLinks());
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

        //
        // Links equal to 0, the node is alive because there're open handles.
        //

        EXPECT_EQ(0U, response.GetNode().GetLinks());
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

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto f = shard->GetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(NCloud::E_FS_NOENT, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, Formats)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    //
    // Populate the shard: a node, a handle and some data pages.
    //

    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetMode(0644);
        request.SetFlags(createHandleFlags);
        auto response = shard->CreateHandle(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
    }

    const auto data = GenerateValidateData(64_KB);
    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = data;
        auto response = shard->WriteData(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TFileSystemShardStats stats;
        auto e = shard->CollectStats(&stats).GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(1ULL, stats.UsedNodeCount);
        EXPECT_EQ(1ULL, stats.UsedNameCount);
        EXPECT_EQ(1ULL, stats.UsedHandleCount);
        EXPECT_LT(0ULL, stats.UsedPageCount);
    }

    {
        auto e = shard->Format().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << FormatError(e);
    }

    //
    // Everything is gone: stats are zero, the node is not findable, the
    // handle is dead.
    //

    InitSession(*fx.Shard);

    {
        TFileSystemShardStats stats;
        auto e = shard->CollectStats(&stats).GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(0ULL, stats.UsedNodeCount);
        EXPECT_EQ(0ULL, stats.UsedNameCount);
        EXPECT_EQ(0ULL, stats.UsedHandleCount);
        EXPECT_EQ(0ULL, stats.UsedPageCount);
    }

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        auto response = shard->GetNodeAttr(request).GetValueSync();
        EXPECT_EQ(NCloud::E_FS_NOENT, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(4_KB);
        auto response = shard->ReadData(request).GetValueSync();
        EXPECT_TRUE(HasError(response.GetError()))
            << FormatError(response.GetError());
    }

    //
    // The shard stays usable: the same flow works again from scratch.
    //

    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetMode(0644);
        request.SetFlags(createHandleFlags);
        auto response = shard->CreateHandle(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = data;
        auto response = shard->WriteData(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(data.size());
        auto response = shard->ReadData(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(data, response.GetBuffer());
    }
}

TEST(HashTableIndexShardTest, WritesAndReadsFiles)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 mode = 0644;

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(0ULL, stats.UsedNodeCount);
        EXPECT_EQ(84ULL, stats.TotalNodeCount);
        EXPECT_EQ(0ULL, stats.UsedNameCount);
        EXPECT_EQ(85ULL, stats.TotalNameCount);
        EXPECT_EQ(0ULL, stats.UsedHandleCount);
        EXPECT_EQ(918ULL, stats.TotalHandleCount);
        EXPECT_EQ(0ULL, stats.UsedPageCount);
        EXPECT_EQ(30592ULL, stats.TotalPageCount);
    }

    ui64 nodeId = 0;
    {
        TCreateNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.MutableFile()->SetMode(mode);
        auto f = shard->CreateNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        nodeId = response.GetNode().GetId();
    }

    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(nodeId);
        request.SetFlags(createHandleFlags);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        EXPECT_TRUE(handle != 0);
    }

    const auto expectedData = GenerateValidateData(4_KB);
    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(4_KB);
        auto f = shard->ReadData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(expectedData, response.GetBuffer());
    }

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(1ULL, stats.UsedNodeCount);
        EXPECT_EQ(84ULL, stats.TotalNodeCount);
        EXPECT_EQ(1ULL, stats.UsedNameCount);
        EXPECT_EQ(85ULL, stats.TotalNameCount);
        EXPECT_EQ(1ULL, stats.UsedHandleCount);
        EXPECT_EQ(918ULL, stats.TotalHandleCount);
        EXPECT_EQ(8ULL, stats.UsedPageCount);
        EXPECT_EQ(30592ULL, stats.TotalPageCount);
    }

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(1ULL, stats.UsedNodeCount);
        EXPECT_EQ(84ULL, stats.TotalNodeCount);
        EXPECT_EQ(1ULL, stats.UsedNameCount);
        EXPECT_EQ(85ULL, stats.TotalNameCount);
        EXPECT_EQ(0ULL, stats.UsedHandleCount);
        EXPECT_EQ(918ULL, stats.TotalHandleCount);
        EXPECT_EQ(8ULL, stats.UsedPageCount);
        EXPECT_EQ(30592ULL, stats.TotalPageCount);
    }
}

TEST(HashTableIndexShardTest, WritesAndReadsLongUnalignedRangesWithHoles)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui32 expectedMode = S_IFREG | 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetFlags(createHandleFlags);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        EXPECT_TRUE(handle != 0);
        nodeId = response.GetNodeAttr().GetId();
        EXPECT_TRUE(nodeId != 0);

        //
        // A little bit of node validation - because why not.
        //

        EXPECT_EQ(uid, response.GetNodeAttr().GetUid());
        EXPECT_EQ(gid, response.GetNodeAttr().GetGid());
        EXPECT_EQ(
            static_cast<ui32>(E_REGULAR_NODE),
            response.GetNodeAttr().GetType());
        EXPECT_EQ(expectedMode, response.GetNodeAttr().GetMode());
        EXPECT_EQ(0ULL, response.GetNodeAttr().GetSize());
    }

    // page cluster 0
    const auto dataChunk1 = GenerateValidateData(11_KB, 1 /* seed */);
    const ui64 offset1 = 3_KB;
    // page cluster 2
    const auto dataChunk2 = GenerateValidateData(7_KB, 2 /* seed */);
    const ui64 offset2 = 66_KB;

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(offset1);
        *request.MutableBuffer() = dataChunk1;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(offset2);
        *request.MutableBuffer() = dataChunk2;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    //
    // Making a large cross-cluster read.
    //

    {
        // covers 4 page clusters
        const ui64 readOffset = 1_KB;
        const ui64 readLength = 96_KB;

        TString expectedData(readLength, 0);

        memcpy(
            expectedData.begin() + (offset1 - readOffset),
            dataChunk1.data(),
            dataChunk1.size());

        memcpy(
            expectedData.begin() + (offset2 - readOffset),
            dataChunk2.data(),
            dataChunk2.size());

        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(readOffset);
        request.SetLength(readLength);
        auto f = shard->ReadData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(expectedData, response.GetBuffer());
    }

    //
    // A read which starts at a non-allocated cluster.
    //

    {
        // covers 4 page clusters
        const ui64 readOffset = 48_KB;   // mid-cluster
        const ui64 readLength = 32_KB;   // cross-cluster read

        TString expectedData(readLength, 0);

        memcpy(
            expectedData.begin() + (offset2 - readOffset),
            dataChunk2.data(),
            dataChunk2.size());

        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(readOffset);
        request.SetLength(readLength);
        auto f = shard->ReadData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(expectedData, response.GetBuffer());
    }

    //
    // A write and a read beginning at non-cluster-aligned offsets.
    //

    {
        auto page1 = GenerateValidateData(PageSize, 3 /* seed */);
        auto page2 = GenerateValidateData(PageSize, 4 /* seed */);

        {
            TWriteDataRequest request;
            request.SetHandle(handle);
            request.SetOffset(0);
            *request.MutableBuffer() = page1;
            auto f = shard->WriteData(request);
            auto response = f.GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
        }

        {
            TWriteDataRequest request;
            request.SetHandle(handle);
            request.SetOffset(page1.size());
            *request.MutableBuffer() = page2;
            auto f = shard->WriteData(request);
            auto response = f.GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
        }

        {
            TReadDataRequest request;
            request.SetHandle(handle);
            request.SetOffset(0);
            request.SetLength(page1.size());
            auto f = shard->ReadData(request);
            auto response = f.GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
            EXPECT_EQ(page1, response.GetBuffer());
        }

        {
            TReadDataRequest request;
            request.SetHandle(handle);
            request.SetOffset(page1.size());
            request.SetLength(page2.size());
            auto f = shard->ReadData(request);
            auto response = f.GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
            EXPECT_EQ(page2, response.GetBuffer());
        }
    }

    //
    // Checking that file size is correct.
    //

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
        EXPECT_EQ(73_KB, response.GetNode().GetSize());
    }

    //
    // Cleanup.
    //

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, UnalignedAppend)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetFlags(createHandleFlags);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        EXPECT_TRUE(handle != 0);
        nodeId = response.GetNodeAttr().GetId();
        EXPECT_TRUE(nodeId != 0);
    }

    // the request should span 2 clusters but be smaller than 1 cluster
    const auto data = GenerateValidateData(24_KB, 1 /* seed */);
    const ui64 offset = 16_KB;

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(offset);
        *request.MutableBuffer() = data;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        const ui64 readOffset = 0;
        const ui64 readLength = 64_KB;

        TString expectedData(readLength, 0);

        memcpy(expectedData.begin() + offset, data.data(), data.size());

        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(readOffset);
        request.SetLength(readLength);
        auto f = shard->ReadData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(expectedData, response.GetBuffer());
    }

    //
    // Checking that file size is correct.
    //

    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto f = shard->GetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(nodeId, response.GetNode().GetId());
        EXPECT_EQ(40_KB, response.GetNode().GetSize());
    }

    //
    // Cleanup.
    //

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, UpdatesTimes)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetFlags(createHandleFlags);
        request.SetMode(0644);
        auto response = shard->CreateHandle(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        nodeId = response.GetNodeAttr().GetId();
    }

    //
    // The tests below set the times to this old value and then check which
    // of them an operation changes. This doesn't depend on the clock.
    //

    constexpr ui64 OldTime = 1;

    auto resetTimes = [&]()
    {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        request.SetFlags(
            ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_ATIME) |
            ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_MTIME) |
            ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_CTIME));
        auto* update = request.MutableUpdate();
        update->SetATime(OldTime);
        update->SetMTime(OldTime);
        update->SetCTime(OldTime);
        auto response = shard->SetNodeAttr(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());

        //
        // The times from the request have priority over the current time.
        //

        EXPECT_EQ(OldTime, response.GetNode().GetATime());
        EXPECT_EQ(OldTime, response.GetNode().GetMTime());
        EXPECT_EQ(OldTime, response.GetNode().GetCTime());
    };

    auto getAttr = [&]()
    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto response = shard->GetNodeAttr(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        return response.GetNode();
    };

    auto write = [&]()
    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = GenerateValidateData(4_KB);
        auto response = shard->WriteData(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    };

    //
    // A write which grows the file changes mtime and ctime.
    //

    resetTimes();
    write();
    {
        const auto attr = getAttr();
        EXPECT_EQ(4_KB, attr.GetSize());
        EXPECT_EQ(OldTime, attr.GetATime());
        EXPECT_NE(OldTime, attr.GetMTime());
        EXPECT_NE(OldTime, attr.GetCTime());
    }

    //
    // A write which keeps the size changes mtime and ctime too.
    //

    resetTimes();
    write();
    {
        const auto attr = getAttr();
        EXPECT_EQ(4_KB, attr.GetSize());
        EXPECT_EQ(OldTime, attr.GetATime());
        EXPECT_NE(OldTime, attr.GetMTime());
        EXPECT_NE(OldTime, attr.GetCTime());
    }

    //
    // A change of the mode changes only ctime.
    //

    resetTimes();
    {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_MODE));
        request.MutableUpdate()->SetMode(S_IFREG | 0600);
        auto response = shard->SetNodeAttr(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(OldTime, response.GetNode().GetMTime());
        EXPECT_NE(OldTime, response.GetNode().GetCTime());
    }
    {
        const auto attr = getAttr();
        EXPECT_EQ(OldTime, attr.GetATime());
        EXPECT_EQ(OldTime, attr.GetMTime());
        EXPECT_NE(OldTime, attr.GetCTime());
    }

    //
    // A truncate changes mtime and ctime.
    //

    resetTimes();
    {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE));
        request.MutableUpdate()->SetSize(0);
        auto response = shard->SetNodeAttr(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
    {
        const auto attr = getAttr();
        EXPECT_EQ(0ULL, attr.GetSize());
        EXPECT_EQ(OldTime, attr.GetATime());
        EXPECT_NE(OldTime, attr.GetMTime());
        EXPECT_NE(OldTime, attr.GetCTime());
    }

    //
    // An unlink of a node with an open handle keeps the node and changes
    // only ctime.
    //

    resetTimes();
    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        auto response = shard->UnlinkNode(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
    {
        const auto attr = getAttr();
        EXPECT_EQ(0U, attr.GetLinks());
        EXPECT_EQ(OldTime, attr.GetATime());
        EXPECT_EQ(OldTime, attr.GetMTime());
        EXPECT_NE(OldTime, attr.GetCTime());
    }

    //
    // Cleanup.
    //

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle);
        auto response = shard->DestroyHandle(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, AllocatesData)
{
    silk::Logger::setLevel(silk::LogLevel::DEBUG);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    const ui32 keepSize = ProtoFlag(TAllocateDataRequest::F_KEEP_SIZE);
    const ui32 punchHole = ProtoFlag(TAllocateDataRequest::F_PUNCH_HOLE);
    const ui32 zeroRange = ProtoFlag(TAllocateDataRequest::F_ZERO_RANGE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetFlags(createHandleFlags);
        request.SetMode(0644);
        auto response = shard->CreateHandle(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        nodeId = response.GetNodeAttr().GetId();
    }

    auto allocate = [&](ui64 h, ui64 offset, ui64 length, ui32 flags)
    {
        TAllocateDataRequest request;
        request.SetHandle(h);
        request.SetOffset(offset);
        request.SetLength(length);
        request.SetFlags(flags);
        return shard->AllocateData(request).GetValueSync().GetError();
    };

    auto getSize = [&]()
    {
        TGetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        auto response = shard->GetNodeAttr(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        return response.GetNode().GetSize();
    };

    auto read = [&](ui64 length)
    {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(length);
        auto response = shard->ReadData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        return response.GetBuffer();
    };

    auto getUsedPageCount = [&]()
    {
        TFileSystemShardStats stats;
        auto e = shard->CollectStats(&stats).GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        return stats.UsedPageCount;
    };

    //
    // The file takes 3 page clusters of 32KiB.
    //

    TString expectedData = GenerateValidateData(96_KB);
    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = expectedData;
        auto response = shard->WriteData(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    EXPECT_EQ(24ULL, getUsedPageCount());

    //
    // Bad requests are rejected and change nothing.
    //

    EXPECT_EQ(E_FS_INVAL, allocate(handle, 0, 0, 0).GetCode());
    EXPECT_EQ(E_FS_FBIG, allocate(handle, Max<ui64>(), 1, 0).GetCode());
    EXPECT_EQ(E_FS_INVAL, allocate(handle, 0, 4_KB, punchHole).GetCode());
    EXPECT_EQ(
        E_FS_NOTSUPP,
        allocate(
            handle,
            0,
            4_KB,
            ProtoFlag(TAllocateDataRequest::F_COLLAPSE_RANGE)).GetCode());
    EXPECT_EQ(
        E_FS_NOTSUPP,
        allocate(
            handle,
            0,
            4_KB,
            ProtoFlag(TAllocateDataRequest::F_INSERT_RANGE)).GetCode());
    EXPECT_EQ(E_FS_BADHANDLE, allocate(handle + 1, 0, 4_KB, 0).GetCode());

    EXPECT_EQ(96_KB, getSize());
    EXPECT_EQ(expectedData, read(96_KB));

    //
    // A request with the keep size flag doesn't grow the file.
    //

    {
        const auto e = allocate(handle, 0, 128_KB, keepSize);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
    }

    EXPECT_EQ(96_KB, getSize());

    //
    // A request without flags grows the file. The new part reads as zeroes
    // and takes no pages.
    //

    {
        const auto e = allocate(handle, 64_KB, 64_KB, 0);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
    }

    expectedData.resize(128_KB, 0);

    EXPECT_EQ(128_KB, getSize());
    EXPECT_EQ(expectedData, read(128_KB));
    EXPECT_EQ(24ULL, getUsedPageCount());

    //
    // A request which doesn't reach the end of the file changes nothing.
    //

    {
        const auto e = allocate(handle, 0, 4_KB, 0);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
    }

    EXPECT_EQ(128_KB, getSize());
    EXPECT_EQ(expectedData, read(128_KB));

    //
    // An unaligned zero range which covers parts of 2 page clusters. Both
    // page clusters stay allocated.
    //

    {
        const ui64 offset = 4_KB + 100;
        const ui64 length = 40_KB - offset;
        const auto e = allocate(handle, offset, length, zeroRange | keepSize);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        memset(expectedData.begin() + offset, 0, length);
    }

    EXPECT_EQ(128_KB, getSize());
    EXPECT_EQ(expectedData, read(128_KB));
    EXPECT_EQ(24ULL, getUsedPageCount());

    //
    // A hole which covers a whole page cluster and a part of the next one.
    // The first page cluster is released.
    //

    {
        const ui64 offset = 32_KB;
        const ui64 length = 36_KB;
        const auto e = allocate(handle, offset, length, punchHole | keepSize);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        memset(expectedData.begin() + offset, 0, length);
    }

    EXPECT_EQ(128_KB, getSize());
    EXPECT_EQ(expectedData, read(128_KB));
    EXPECT_EQ(16ULL, getUsedPageCount());

    //
    // A zero range which goes over the end of the file zeroes the data and
    // grows the file.
    //

    {
        const ui64 offset = 80_KB;
        const ui64 length = 80_KB;
        const auto e = allocate(handle, offset, length, zeroRange);
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);

        expectedData.resize(160_KB, 0);
        memset(expectedData.begin() + offset, 0, length);
    }

    EXPECT_EQ(160_KB, getSize());
    EXPECT_EQ(expectedData, read(160_KB));
    EXPECT_EQ(16ULL, getUsedPageCount());

    //
    // Cleanup.
    //

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle);
        auto response = shard->DestroyHandle(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }
}

TEST(HashTableIndexShardTest, DeallocatesPagesUponUnlink)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetFlags(createHandleFlags);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        EXPECT_TRUE(handle != 0);
        nodeId = response.GetNodeAttr().GetId();
        EXPECT_TRUE(nodeId != 0);
    }

    const auto expectedData = GenerateValidateData(4_KB);

    //
    // 4 pages, 3 clusters, 1 skipped cluster.
    // Actual page usage - 2 x 8 = 16.
    //

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(32_KB);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(40_KB);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(96_KB);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    //
    // Destroying the handle to let UnlinkNode release the pages.
    //

    {
        TDestroyHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetHandle(handle);
        auto f = shard->DestroyHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(1ULL, stats.UsedNodeCount);
        EXPECT_EQ(1ULL, stats.UsedNameCount);
        EXPECT_EQ(0ULL, stats.UsedHandleCount);
        EXPECT_EQ(24ULL, stats.UsedPageCount);
    }

    //
    // Unlinking the node and verifying that the pages get released.
    //

    {
        TUnlinkNodeRequest request;
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        auto f = shard->UnlinkNode(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(0ULL, stats.UsedNodeCount);
        EXPECT_EQ(0ULL, stats.UsedNameCount);
        EXPECT_EQ(0ULL, stats.UsedHandleCount);
        EXPECT_EQ(0ULL, stats.UsedPageCount);
    }
}

TEST(HashTableIndexShardTest, DeallocatesPagesUponTruncate)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const TString file1 = "file1";
    const ui32 mode = 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(file1);
        request.SetFlags(createHandleFlags);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        auto f = shard->CreateHandle(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        EXPECT_TRUE(handle != 0);
        nodeId = response.GetNodeAttr().GetId();
        EXPECT_TRUE(nodeId != 0);
    }

    const auto expectedData = GenerateValidateData(4_KB);

    //
    // 4 pages, 3 clusters, 1 skipped cluster.
    // Actual page usage - 2 x 8 = 16.
    //

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(32_KB);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(40_KB);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(96_KB);
        *request.MutableBuffer() = expectedData;
        auto f = shard->WriteData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    //
    // Truncating the file to 32KiB - only 1 allocated cluster should remain.
    //

    {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        const ui32 flags = ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        request.SetFlags(flags);
        auto* update = request.MutableUpdate();
        update->SetSize(32_KB);
        auto f = shard->SetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(1ULL, stats.UsedNodeCount);
        EXPECT_EQ(1ULL, stats.UsedNameCount);
        EXPECT_EQ(1ULL, stats.UsedHandleCount);
        EXPECT_EQ(8ULL, stats.UsedPageCount);
    }

    //
    // Resizing the node back to the original size and checking that we see
    // zeroes past the 32KiB offset now.
    //

    {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        const ui32 flags = ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        request.SetFlags(flags);
        auto* update = request.MutableUpdate();
        update->SetSize(100_KB);
        auto f = shard->SetNodeAttr(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    {
        TFileSystemShardStats stats;
        auto f = shard->CollectStats(&stats);
        auto e = f.GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        EXPECT_EQ(1ULL, stats.UsedNodeCount);
        EXPECT_EQ(1ULL, stats.UsedNameCount);
        EXPECT_EQ(1ULL, stats.UsedHandleCount);
        EXPECT_EQ(8ULL, stats.UsedPageCount);
    }

    {
        const ui64 readOffset = 0;
        const ui64 readLength = 100_KB;

        TString fullExpectedData(readLength, 0);

        // const auto expectedOffsets = {0UL, 32_KB, 40_KB, 96_KB};
        const auto expectedOffsets = {0UL};

        for (const ui64 offset: expectedOffsets) {
            memcpy(
                fullExpectedData.begin() + offset,
                expectedData.data(),
                expectedData.size());
        }

        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(readOffset);
        request.SetLength(readLength);
        auto f = shard->ReadData(request);
        auto response = f.GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(fullExpectedData, response.GetBuffer());
        // Cerr << "E: " << fullExpectedData << Endl;
        // Cerr << "A: " << response.GetBuffer() << Endl;
    }
}

TEST(HashTableIndexShardTest, ZeroesReusedPageClustersUponAllocation)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const ui32 mode = 0644;
    const ui64 uid = 111;
    const ui64 gid = 222;

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    auto createHandle = [&](const TString& name) {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName(name);
        request.SetFlags(createHandleFlags);
        request.SetMode(mode);
        request.SetUid(uid);
        request.SetGid(gid);
        auto response = shard->CreateHandle(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_TRUE(response.GetHandle() != 0);
        return response.GetHandle();
    };

    auto write = [&](ui64 handle, ui64 offset, const TString& data) {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(offset);
        *request.MutableBuffer() = data;
        auto response = shard->WriteData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    };

    auto usedPageCount = [&]() {
        TFileSystemShardStats stats;
        auto e = shard->CollectStats(&stats).GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        return stats.UsedPageCount;
    };

    const ui64 clusterSize = 32_KB;

    //
    // Filling 2 page clusters with data and releasing them. The released
    // pages keep their content.
    //

    {
        const TString file1 = "file1";
        const ui64 handle = createHandle(file1);
        write(handle, 0, GenerateValidateData(2 * clusterSize));
        EXPECT_EQ(16ULL, usedPageCount());

        {
            TDestroyHandleRequest request;
            SetSession(*request.MutableHeaders());
            request.SetHandle(handle);
            auto response = shard->DestroyHandle(request).GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
        }

        {
            TUnlinkNodeRequest request;
            request.SetNodeId(NFileSystem::RootNodeId);
            request.SetName(file1);
            auto response = shard->UnlinkNode(request).GetValueSync();
            EXPECT_EQ(S_OK, response.GetError().GetCode())
                << FormatError(response.GetError());
        }

        EXPECT_EQ(0ULL, usedPageCount());
    }

    //
    // Small unaligned writes into another file reuse the released page
    // clusters. Everything apart from the written ranges should be zeroed:
    // both the rest of the partially written pages and the untouched pages.
    //

    const ui64 handle = createHandle("file2");

    const ui64 offset1 = 5_KB;
    const auto data1 = GenerateValidateData(1_KB, 7);
    // crosses a page boundary, ends at the end of the page cluster
    const ui64 offset2 = clusterSize + 22_KB;
    const auto data2 = GenerateValidateData(10_KB, 13);

    write(handle, offset1, data1);
    write(handle, offset2, data2);
    EXPECT_EQ(16ULL, usedPageCount());

    TString expectedData(2 * clusterSize, 0);
    memcpy(expectedData.begin() + offset1, data1.data(), data1.size());
    memcpy(expectedData.begin() + offset2, data2.data(), data2.size());

    {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(expectedData.size());
        auto response = shard->ReadData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_TRUE(expectedData == response.GetBuffer());
    }

    //
    // Partial overwrites of the already allocated page clusters should keep
    // the existing data.
    //

    const ui64 offset3 = 9_KB;
    const auto data3 = GenerateValidateData(2_KB, 21);
    write(handle, offset3, data3);
    memcpy(expectedData.begin() + offset3, data3.data(), data3.size());
    EXPECT_EQ(16ULL, usedPageCount());

    {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(expectedData.size());
        auto response = shard->ReadData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_TRUE(expectedData == response.GetBuffer());
    }
}

TEST(HashTableIndexShardTest, TruncatesInTheMiddleOfPageCluster)
{
    silk::Logger::setLevel(silk::LogLevel::INFO);

    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    const ui32 createHandleFlags = ProtoFlag(TCreateHandleRequest::E_CREATE) |
                                   ProtoFlag(TCreateHandleRequest::E_READ) |
                                   ProtoFlag(TCreateHandleRequest::E_WRITE);

    ui64 nodeId = 0;
    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("file1");
        request.SetFlags(createHandleFlags);
        request.SetMode(0644);
        request.SetUid(111);
        request.SetGid(222);
        auto response = shard->CreateHandle(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
        EXPECT_TRUE(handle != 0);
        nodeId = response.GetNodeAttr().GetId();
        EXPECT_TRUE(nodeId != 0);
    }

    auto resize = [&](ui64 size) {
        TSetNodeAttrRequest request;
        request.SetNodeId(nodeId);
        request.SetFlags(ProtoFlag(TSetNodeAttrRequest::F_SET_ATTR_SIZE));
        request.MutableUpdate()->SetSize(size);
        auto response = shard->SetNodeAttr(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        EXPECT_EQ(size, response.GetNode().GetSize());
    };

    auto usedPageCount = [&]() {
        TFileSystemShardStats stats;
        auto e = shard->CollectStats(&stats).GetValueSync();
        EXPECT_EQ(S_OK, e.GetCode()) << FormatError(e);
        return stats.UsedPageCount;
    };

    const ui64 clusterSize = 32_KB;
    const ui64 fileSize = 3 * clusterSize;

    auto read = [&]() {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(fileSize);
        auto response = shard->ReadData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        return response.GetBuffer();
    };

    auto expectedData = GenerateValidateData(fileSize);

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = expectedData;
        auto response = shard->WriteData(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    EXPECT_EQ(24ULL, usedPageCount());

    auto truncateAndCheck = [&](ui64 size, ui64 expectedUsedPageCount) {
        resize(size);
        EXPECT_EQ(expectedUsedPageCount, usedPageCount());

        //
        // Growing the node back - the data before the truncation point
        // should be intact and the data past it should be zeroed.
        //

        resize(fileSize);
        EXPECT_EQ(expectedUsedPageCount, usedPageCount());

        memset(expectedData.begin() + size, 0, fileSize - size);
        EXPECT_TRUE(expectedData == read()) << "size=" << size;
    };

    // unaligned, the last page cluster is kept
    truncateAndCheck(2 * clusterSize + 5_KB + 123, 24);
    // page-aligned, in the middle of the 2nd page cluster
    truncateAndCheck(clusterSize + 12_KB, 16);
    // unaligned, in the first page of the 2nd page cluster
    truncateAndCheck(clusterSize + 1, 16);
    // in the last page of the 1st page cluster
    truncateAndCheck(clusterSize - 1, 8);
    truncateAndCheck(0, 0);
}

TEST(HashTableIndexShardTest, ChecksOpenFlagsOfHandleUponReadAndWrite)
{
    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    auto open = [&](ui32 flags) {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("file1");
        request.SetFlags(flags | ProtoFlag(TCreateHandleRequest::E_CREATE));
        request.SetMode(0644);
        auto response = shard->CreateHandle(request).GetValueSync();
        EXPECT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        return response.GetHandle();
    };

    auto write = [&](ui64 handle) {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = TString(4_KB, 'a');
        return shard->WriteData(request).GetValueSync().GetError().GetCode();
    };

    auto read = [&](ui64 handle) {
        TReadDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(4_KB);
        return shard->ReadData(request).GetValueSync().GetError().GetCode();
    };

    auto punchHole = [&](ui64 handle) {
        TAllocateDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        request.SetLength(4_KB);
        request.SetFlags(
            ProtoFlag(TAllocateDataRequest::F_PUNCH_HOLE) |
            ProtoFlag(TAllocateDataRequest::F_KEEP_SIZE));
        return shard->AllocateData(request)
            .GetValueSync()
            .GetError()
            .GetCode();
    };

    // The file is open three times: for reading, for writing and for both.
    const ui64 readHandle = open(ProtoFlag(TCreateHandleRequest::E_READ));
    const ui64 writeHandle = open(ProtoFlag(TCreateHandleRequest::E_WRITE));
    const ui64 readWriteHandle = open(
        ProtoFlag(TCreateHandleRequest::E_READ) |
        ProtoFlag(TCreateHandleRequest::E_WRITE));

    // A write should need a handle which is open for writing.
    ASSERT_EQ(E_FS_BADHANDLE, write(readHandle));
    ASSERT_EQ(S_OK, write(writeHandle));
    ASSERT_EQ(S_OK, write(readWriteHandle));

    ASSERT_EQ(E_FS_BADHANDLE, punchHole(readHandle));
    ASSERT_EQ(S_OK, punchHole(writeHandle));
    ASSERT_EQ(S_OK, punchHole(readWriteHandle));

    // A read should need a handle which is open for reading.
    ASSERT_EQ(E_FS_BADHANDLE, read(writeHandle));
    ASSERT_EQ(S_OK, read(readHandle));
    ASSERT_EQ(S_OK, read(readWriteHandle));
}

TEST(ShardFactoryTest, AcquiresDevicesWithClientId)
{
    // Fail the acquire: the test needs only the request.
    auto node = std::make_shared<TFakeStorageNode>();
    *node->AcquireResp.MutableError() = MakeError(E_ARGUMENT, "stop");

    auto port = NTesting::GetFreePort();
    auto server = CreateServer(port, node);
    server->Start();

    NCloud::NProto::NFastShard::TFastShardConfig config;
    auto& persistent = *config.MutablePersistentConfig();
    auto* device = persistent.AddStorageGroups()->AddDevices();
    device->SetHost("localhost");
    device->SetPort(port);
    device->SetDeviceId("device");
    persistent.SetNodesPerGroup(NodesPerGroup);
    persistent.SetExpectedGroupCapacity(FileSize);
    persistent.SetPageSize(PageSize);

    auto shard =
        CreateFileSystemShardFactory(true /* runtimeEnabled */)
            ->CreateShard("fs0", "fs0:100", config, ShardNo, 1 /* generation */)
            .ExtractResult();
    EXPECT_EQ(E_ARGUMENT, shard->Init().GetValueSync().GetCode());
    shard->TearDown().Wait();

    shard.reset();
    server->Stop();

    ASSERT_EQ(1U, node->AcquireCalls.size());
    const auto& request = node->AcquireCalls[0];
    EXPECT_EQ("fs0:100", request.GetFastshardId());
    EXPECT_EQ("fs0:100", request.GetHeaders().GetClientId());
}

TEST(HashTableIndexShardTest, ReadsZeroBytesAtUnalignedOffset)
{
    TStorageFixture fx;

    auto shard = fx.Shard;
    {
        auto e = shard->Init().GetValueSync();
        ASSERT_EQ(S_OK, e.GetCode()) << e.GetMessage();
    }

    InitSession(*fx.Shard);

    ui64 handle = 0;
    {
        TCreateHandleRequest request;
        SetSession(*request.MutableHeaders());
        request.SetNodeId(NFileSystem::RootNodeId);
        request.SetName("file1");
        request.SetFlags(
            ProtoFlag(TCreateHandleRequest::E_CREATE) |
            ProtoFlag(TCreateHandleRequest::E_READ) |
            ProtoFlag(TCreateHandleRequest::E_WRITE));
        request.SetMode(0644);
        auto response = shard->CreateHandle(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
        handle = response.GetHandle();
    }

    {
        TWriteDataRequest request;
        request.SetHandle(handle);
        request.SetOffset(0);
        *request.MutableBuffer() = GenerateValidateData(8_KB, 1 /* seed */);
        auto response = shard->WriteData(request).GetValueSync();
        ASSERT_EQ(S_OK, response.GetError().GetCode())
            << FormatError(response.GetError());
    }

    TReadDataRequest request;
    request.SetHandle(handle);
    request.SetOffset(3_KB);
    request.SetLength(0);
    auto response = shard->ReadData(request).GetValueSync();
    ASSERT_EQ(S_OK, response.GetError().GetCode())
        << FormatError(response.GetError());
    ASSERT_TRUE(response.GetBuffer().empty());
}
