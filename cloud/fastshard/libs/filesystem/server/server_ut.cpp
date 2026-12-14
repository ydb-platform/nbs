#include <cloud/filestore/public/api/protos/node.pb.h>

#include <cloud/fastshard/libs/fiber/testlib/silk_env.h>
#include <cloud/fastshard/libs/filesystem/client/async_client.h>
#include <cloud/fastshard/libs/filesystem/client/client.h>
#include <cloud/fastshard/libs/filesystem/impl/mem/memshard.h>
#include <cloud/fastshard/libs/filesystem/server/protos/fastshard.pb.h>
#include <cloud/fastshard/libs/filesystem/server/server.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/fiber.h>

#include <library/cpp/testing/common/network.h>

#include <gtest/gtest.h>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace NCloud::NFastShard;
using namespace NCloud::NProto::NFastShard::NFileSystem;
using silk::FiberScheduler;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration WaitTimeout = TDuration::Seconds(5);

[[maybe_unused]] auto* const gEnv =
    ::testing::AddGlobalTestEnvironment(MakeSilkTestEnv());

////////////////////////////////////////////////////////////////////////////////

bool Ipv6LoopbackAvailable()
{
    int fd = ::socket(AF_INET6, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }

    sockaddr_in6 addr{};
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_loopback;

    const bool bound =
        ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
    ::close(fd);
    return bound;
}

////////////////////////////////////////////////////////////////////////////////
// Test fixture that owns the server and its port.

struct TServerFixture
{
    NTesting::TPortHolder Port;
    IFileSystemServerPtr Server;

    TServerFixture()
        : Port(NTesting::GetFreePort())
        , Server(CreateFileSystemServer(Port))
    {}

    void StartServer(IFileSystemShardPtr shard)
    {
        Server->RegisterShard("test-fs", std::move(shard), 1);
        Server->Start();
    }

    void StopServer()
    {
        Server->Stop();
    }
};

////////////////////////////////////////////////////////////////////////////////
// Connects to the server via the given loopback address and performs one
// request round trip. Shared by the IPv4/IPv6 listener tests.

struct THostParam
{
    const char* Host;
};

static_assert(sizeof(THostParam) <= silk::FIBER_PARAMETERS_SIZE);

int LoopbackConnectFiber(THostParam* p) noexcept
{
    NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
    cfg.SetCreateNodeUponAccess(true);
    auto shard = CreateMemFileSystemShard(1, cfg);

    TServerFixture fixture;
    fixture.StartServer(shard);

    TFileSystemClient client;
    auto endpoint = client.Connect(p->Host, fixture.Port);
    EXPECT_NE(endpoint, nullptr) << "connect to " << p->Host;

    if (endpoint) {
        TRequest req;
        req.SetFileSystemId("test-fs");
        auto* body = req.MutableCreateNode();
        body->SetNodeId(1);
        body->MutableFile()->SetMode(0644);
        body->SetName("loopback.txt");
        auto resp = endpoint->Send(req);
        EXPECT_TRUE(resp.HasCreateNode());
    }

    fixture.StopServer();
    return 0;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(ServerTest, CreateNodeAndGetAttr)
{
    int result = FiberScheduler::run(
        +[](int*) noexcept -> int
        {
            NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
            cfg.SetCreateNodeUponAccess(true);
            auto shard = CreateMemFileSystemShard(1, cfg);

            TServerFixture fixture;
            fixture.StartServer(shard);

            TFileSystemClient client;
            auto endpoint = client.Connect("localhost", fixture.Port);

            // CreateNode
            {
                TRequest req;
                req.SetFileSystemId("test-fs");
                auto* body = req.MutableCreateNode();
                body->SetNodeId(1);
                body->MutableFile()->SetMode(0644);
                body->SetName("hello.txt");
                auto resp = endpoint->Send(req);
                EXPECT_TRUE(resp.HasCreateNode());
            }

            // GetNodeAttr
            {
                TRequest req;
                req.SetFileSystemId("test-fs");
                auto* body = req.MutableGetNodeAttr();
                body->SetNodeId(1);
                body->SetName("hello.txt");
                auto resp = endpoint->Send(req);
                EXPECT_TRUE(resp.HasGetNodeAttr());
            }

            fixture.StopServer();
            return 0;
        },
        0);

    EXPECT_EQ(result, 0);
}

TEST(ServerTest, ClientReportsErrorWhenConnectionBreaks)
{
    int result = FiberScheduler::run(
        +[](int*) noexcept -> int
        {
            NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
            cfg.SetCreateNodeUponAccess(true);
            auto shard = CreateMemFileSystemShard(1, cfg);

            TServerFixture fixture;
            fixture.StartServer(shard);

            TFileSystemClient client;
            auto endpoint = client.Connect("localhost", fixture.Port);
            EXPECT_NE(endpoint, nullptr);

            {
                TRequest req;
                req.SetFileSystemId("test-fs");
                auto* body = req.MutableCreateNode();
                body->SetNodeId(1);
                body->MutableFile()->SetMode(0644);
                body->SetName("hello.txt");
                auto resp = endpoint->Send(req);
                EXPECT_TRUE(resp.HasCreateNode());
            }

            fixture.StopServer();

            //
            // The connection is dead - Send must report E_UNAVAILABLE instead
            // of aborting the process, and every subsequent Send on this
            // endpoint must fail fast with the same code.
            //

            for (ui32 i = 0; i < 2; ++i) {
                TRequest req;
                req.SetFileSystemId("test-fs");
                auto* body = req.MutableGetNodeAttr();
                body->SetNodeId(1);
                body->SetName("hello.txt");
                auto resp = endpoint->Send(req);
                EXPECT_TRUE(resp.HasError());
                EXPECT_EQ(NCloud::E_UNAVAILABLE, resp.GetError().GetCode());
            }

            return 0;
        },
        0);

    EXPECT_EQ(result, 0);
}

TEST(ServerTest, UnknownShardReturnsEmptyResponse)
{
    int result = FiberScheduler::run(
        +[](int*) noexcept -> int
        {
            NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
            auto shard = CreateMemFileSystemShard(1, cfg);

            TServerFixture fixture;
            fixture.StartServer(shard);

            TFileSystemClient client;
            auto endpoint = client.Connect("localhost", fixture.Port);

            TRequest req;
            req.SetFileSystemId("nonexistent-fs");
            auto* body = req.MutableGetNodeAttr();
            body->SetNodeId(1);
            body->SetName("x");
            auto resp = endpoint->Send(req);
            EXPECT_TRUE(resp.HasError());
            EXPECT_EQ(
                resp.GetError().GetCode(),
                static_cast<ui32>(NCloud::E_NOT_FOUND));

            fixture.StopServer();
            return 0;
        },
        0);

    EXPECT_EQ(result, 0);
}

TEST(ServerTest, ListensOnIpv4Loopback)
{
    int result = FiberScheduler::run(
        LoopbackConnectFiber,
        THostParam{"127.0.0.1"});
    EXPECT_EQ(result, 0);
}

TEST(ServerTest, ListensOnIpv6Loopback)
{
    if (!Ipv6LoopbackAvailable()) {
        GTEST_SKIP() << "IPv6 loopback is not available on this host";
    }

    int result = FiberScheduler::run(
        LoopbackConnectFiber,
        THostParam{"::1"});
    EXPECT_EQ(result, 0);
}

TEST(ServerTest, AsyncClientCreateNodeAndGetAttr)
{
    NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
    cfg.SetCreateNodeUponAccess(true);
    auto shard = CreateMemFileSystemShard(1, cfg);

    TServerFixture fixture;
    fixture.StartServer(shard);

    TFileSystemAsyncClient client;
    auto endpoint =
        client.Connect("localhost", fixture.Port).ExtractValue(WaitTimeout);
    EXPECT_NE(endpoint, nullptr);

    // CreateNode
    {
        TRequest req;
        req.SetFileSystemId("test-fs");
        req.MutableCreateNode()->SetNodeId(1);
        req.MutableCreateNode()->MutableFile()->SetMode(0644);
        req.MutableCreateNode()->SetName("async.txt");
        auto resp = endpoint->Send(std::move(req)).ExtractValue(WaitTimeout);
        EXPECT_TRUE(resp.HasCreateNode());
    }

    // GetNodeAttr
    {
        TRequest req;
        req.SetFileSystemId("test-fs");
        req.MutableGetNodeAttr()->SetNodeId(1);
        req.MutableGetNodeAttr()->SetName("async.txt");
        auto resp = endpoint->Send(std::move(req)).ExtractValue(WaitTimeout);
        EXPECT_TRUE(resp.HasGetNodeAttr());
    }

    fixture.StopServer();
}

TEST(ServerTest, AsyncClientUnknownShardReturnsError)
{
    NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
    auto shard = CreateMemFileSystemShard(1, cfg);

    TServerFixture fixture;
    fixture.StartServer(shard);

    TFileSystemAsyncClient client;
    auto endpoint =
        client.Connect("localhost", fixture.Port).ExtractValue(WaitTimeout);
    EXPECT_NE(endpoint, nullptr);

    TRequest req;
    req.SetFileSystemId("nonexistent-fs");
    req.MutableGetNodeAttr()->SetNodeId(1);
    req.MutableGetNodeAttr()->SetName("x");
    auto resp = endpoint->Send(std::move(req)).ExtractValue(WaitTimeout);
    EXPECT_TRUE(resp.HasError());
    EXPECT_EQ(
        resp.GetError().GetCode(),
        static_cast<ui32>(NCloud::E_NOT_FOUND));

    fixture.StopServer();
}

TEST(ServerTest, StaleGenerationDoesNotReplaceOrUnregisterShard)
{
    NCloud::NProto::NFastShard::TMemFastShardConfig cfg;
    auto oldShard = CreateMemFileSystemShard(1, cfg);

    // the old tablet is registered with generation 1
    TServerFixture fixture;
    fixture.StartServer(oldShard);

    TFileSystemAsyncClient client;
    auto endpoint =
        client.Connect("localhost", fixture.Port).ExtractValue(WaitTimeout);
    ASSERT_NE(endpoint, nullptr);

    // the restarted tablet registers generation 2, the node exists only there
    fixture.Server->RegisterShard(
        "test-fs",
        CreateMemFileSystemShard(1, cfg),
        2);
    {
        TRequest req;
        req.SetFileSystemId("test-fs");
        req.MutableCreateNode()->SetNodeId(1);
        req.MutableCreateNode()->MutableFile()->SetMode(0644);
        req.MutableCreateNode()->SetName("file.txt");
        auto resp = endpoint->Send(std::move(req)).ExtractValue(WaitTimeout);
        ASSERT_TRUE(resp.HasCreateNode());
        ASSERT_FALSE(NCloud::HasError(resp.GetCreateNode()));
    }

    TRequest getAttr;
    getAttr.SetFileSystemId("test-fs");
    getAttr.MutableGetNodeAttr()->SetNodeId(1);
    getAttr.MutableGetNodeAttr()->SetName("file.txt");

    // the old tablet registers late and dies: generation 2 still serves
    fixture.Server->RegisterShard("test-fs", oldShard, 1);
    fixture.Server->UnregisterShard("test-fs", 1);
    {
        auto resp = endpoint->Send(getAttr).ExtractValue(WaitTimeout);
        ASSERT_TRUE(resp.HasGetNodeAttr());
        ASSERT_FALSE(NCloud::HasError(resp.GetGetNodeAttr()));
    }

    // generation 2 unregisters: the filesystem is gone
    fixture.Server->UnregisterShard("test-fs", 2);
    {
        auto resp = endpoint->Send(getAttr).ExtractValue(WaitTimeout);
        ASSERT_EQ(
            resp.GetError().GetCode(),
            static_cast<ui32>(NCloud::E_NOT_FOUND));
    }

    fixture.StopServer();
}
