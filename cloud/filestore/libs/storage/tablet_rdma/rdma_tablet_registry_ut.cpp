#include "rdma_tablet_registry.h"

#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <contrib/ydb/core/base/tablet_pipe.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

TActorId MakeActorId(ui64 localId)
{
    return TActorId(1, 0, localId, 0);
}

TActorId FindTablet(
    const TRdmaTabletRegistry& registry,
    const TActorId& pipeServerId)
{
    auto pipe = registry.FindPipe(pipeServerId);
    return pipe ? pipe->TabletActorId : TActorId();
}

////////////////////////////////////////////////////////////////////////////////

NProto::TStorageConfig RdmaEnabledConfig()
{
    NProto::TStorageConfig config;
    config.SetTabletDirectRdmaEnabled(true);
    return config;
}

////////////////////////////////////////////////////////////////////////////////

struct TTabletEnv
{
    using TEvServerConnected = TEvTabletPipe::TEvServerConnected;

    TTestEnv Env;
    const ui32 NodeIdx;
    const ui64 TabletId;
    const TRdmaTabletRegistryPtr Registry;

    // Pipe server -> tablet actor, as the pipe servers announce themselves.
    THashMap<TActorId, TActorId> PipeServers;
    TTestActorRuntime::TEventObserverHolder PipeObserver;

    TTabletEnv()
        : TTabletEnv(RdmaEnabledConfig())
    {}

    explicit TTabletEnv(NProto::TStorageConfig storageConfig)
        : Env({}, std::move(storageConfig))
        , NodeIdx(Env.AddDynamicNode())
        , TabletId(Env.BootIndexTablet(NodeIdx))
        , Registry(Env.GetRdmaTabletRegistry(GetRuntime().GetNodeId(NodeIdx)))
    {
        PipeObserver = GetRuntime().AddObserver<TEvServerConnected>(
            [this](TEvServerConnected::TPtr& ev)
            {
                if (ev->Get()->TabletId == TabletId) {
                    PipeServers[ev->Get()->ServerId] =
                        ev->GetRecipientRewrite();
                }
            });
    }

    TTestActorRuntime& GetRuntime()
    {
        return Env.GetRuntime();
    }

    std::pair<TActorId, TActorId> GetPipeServer() const
    {
        UNIT_ASSERT_VALUES_EQUAL(1, PipeServers.size());
        return *PipeServers.begin();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRdmaTabletRegistryTest)
{
    Y_UNIT_TEST(ShouldFindTabletOfRegisteredPipe)
    {
        TRdmaTabletRegistry registry({}, TDuration::Zero());
        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(2), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(3), MakeActorId(20), MakeActorId(21));

        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(10),
            FindTablet(registry, MakeActorId(1)));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(10),
            FindTablet(registry, MakeActorId(2)));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(20),
            FindTablet(registry, MakeActorId(3)));
        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(registry, MakeActorId(4)));
    }

    Y_UNIT_TEST(ShouldUnregisterPipe)
    {
        TRdmaTabletRegistry registry({}, TDuration::Zero());
        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(2), MakeActorId(10), MakeActorId(11));

        registry.UnregisterPipe(MakeActorId(1));
        registry.UnregisterPipe(MakeActorId(3));

        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(registry, MakeActorId(1)));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(10),
            FindTablet(registry, MakeActorId(2)));

        registry.UnregisterPipe(MakeActorId(2));

        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(registry, MakeActorId(2)));
    }

    Y_UNIT_TEST(ShouldMovePipeRegisteredForAnotherTablet)
    {
        TRdmaTabletRegistry registry({}, TDuration::Zero());
        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(1), MakeActorId(20), MakeActorId(21));

        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(20),
            FindTablet(registry, MakeActorId(1)));

        registry.UnregisterTablet(MakeActorId(10));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(20),
            FindTablet(registry, MakeActorId(1)));

        registry.UnregisterTablet(MakeActorId(20));
        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(registry, MakeActorId(1)));
    }

    Y_UNIT_TEST(ShouldUnregisterOnlyPipesOfTablet)
    {
        TRdmaTabletRegistry registry({}, TDuration::Zero());
        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(2), MakeActorId(10), MakeActorId(11));
        // e.g. the next generation of the tablet
        registry.RegisterPipe(MakeActorId(3), MakeActorId(20), MakeActorId(21));

        registry.UnregisterTablet(MakeActorId(10));

        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(registry, MakeActorId(1)));
        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(registry, MakeActorId(2)));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(20),
            FindTablet(registry, MakeActorId(3)));

        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeActorId(10),
            FindTablet(registry, MakeActorId(1)));
    }

    Y_UNIT_TEST(ShouldMarkPipeThatLeftRegistry)
    {
        TRdmaTabletRegistry registry({}, TDuration::Zero());
        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(2), MakeActorId(10), MakeActorId(11));
        registry.RegisterPipe(MakeActorId(3), MakeActorId(20), MakeActorId(21));

        auto pipe1 = registry.FindPipe(MakeActorId(1));
        auto pipe2 = registry.FindPipe(MakeActorId(2));
        auto pipe3 = registry.FindPipe(MakeActorId(3));
        UNIT_ASSERT_VALUES_EQUAL(MakeActorId(1), pipe1->PipeServerId);
        UNIT_ASSERT_VALUES_EQUAL(MakeActorId(10), pipe1->TabletActorId);
        UNIT_ASSERT_VALUES_EQUAL(MakeActorId(11), pipe1->ForwarderId);
        UNIT_ASSERT(!pipe1->Gone);

        registry.RegisterPipe(MakeActorId(1), MakeActorId(10), MakeActorId(11));
        UNIT_ASSERT_EQUAL(pipe1, registry.FindPipe(MakeActorId(1)));
        UNIT_ASSERT(!pipe1->Gone);

        registry.UnregisterPipe(MakeActorId(1));
        UNIT_ASSERT(pipe1->Gone);
        UNIT_ASSERT(!pipe2->Gone);

        registry.UnregisterTablet(MakeActorId(10));
        UNIT_ASSERT(pipe2->Gone);
        UNIT_ASSERT(!pipe3->Gone);

        registry.RegisterPipe(MakeActorId(3), MakeActorId(30), MakeActorId(31));
        UNIT_ASSERT(pipe3->Gone);
        UNIT_ASSERT(!registry.FindPipe(MakeActorId(3))->Gone);
    }

    Y_UNIT_TEST(ShouldRegisterPipeUntilClientDisconnects)
    {
        TTabletEnv env;
        TIndexTabletClient tablet(env.GetRuntime(), env.NodeIdx, env.TabletId);

        const auto [pipeServerId, tabletActorId] = env.GetPipeServer();
        UNIT_ASSERT(tabletActorId);
        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(*env.Registry, pipeServerId));

        tablet.RegisterRdmaPipeClient();
        UNIT_ASSERT_VALUES_EQUAL(
            tabletActorId,
            FindTablet(*env.Registry, pipeServerId));

        tablet.DisconnectPipe();

        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            [&](IEventHandle& ev)
            {
                return ev.GetTypeRewrite() ==
                           TEvTabletPipe::EvServerDisconnected &&
                       ev.Get<TEvTabletPipe::TEvServerDisconnected>()
                               ->ServerId == pipeServerId;
            });
        env.GetRuntime().DispatchEvents(options);

        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(*env.Registry, pipeServerId));
    }

    Y_UNIT_TEST(ShouldReturnEndpointOfNodeToRegisteredClient)
    {
        TTabletEnv env;
        TIndexTabletClient tablet(env.GetRuntime(), env.NodeIdx, env.TabletId);

        const auto& expected = env.Registry->GetEndpoint();
        UNIT_ASSERT(expected.GetHost());
        UNIT_ASSERT(expected.GetPort());

        const auto response = tablet.RegisterRdmaPipeClient();
        const auto& endpoint = response->Record.GetEndpoint();
        UNIT_ASSERT_VALUES_EQUAL(expected.GetHost(), endpoint.GetHost());
        UNIT_ASSERT_VALUES_EQUAL(expected.GetPort(), endpoint.GetPort());
    }

    Y_UNIT_TEST(ShouldRegisterPipesOnlyWhenRdmaIsEnabledForFileSystem)
    {
        TTabletEnv env{NProto::TStorageConfig()};
        TIndexTabletClient tablet(env.GetRuntime(), env.NodeIdx, env.TabletId);
        tablet.WaitReady();

        const auto [pipeServerId, tabletActorId] = env.GetPipeServer();
        UNIT_ASSERT(tabletActorId);

        auto response = tablet.AssertRegisterRdmaPipeClientFailed();
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_PRECONDITION_FAILED),
            response->GetStatus());
        UNIT_ASSERT(!response->Record.HasEndpoint());
        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(*env.Registry, pipeServerId));

        NProto::TStorageConfig patch;
        patch.SetTabletDirectRdmaEnabled(true);
        tablet.ChangeStorageConfig(patch);

        env.PipeServers.clear();
        tablet.RebootTablet();
        tablet.WaitReady();

        tablet.RegisterRdmaPipeClient();

        const auto [nextPipeServerId, nextTabletActorId] = env.GetPipeServer();
        UNIT_ASSERT_VALUES_EQUAL(
            nextTabletActorId,
            FindTablet(*env.Registry, nextPipeServerId));
    }

    Y_UNIT_TEST(ShouldNotRegisterPipeForRequestSentWithoutPipe)
    {
        using TEvResponse = TEvIndexTablet::TEvRegisterRdmaPipeClientResponse;

        TTabletEnv env;
        auto& runtime = env.GetRuntime();
        TIndexTabletClient tablet(runtime, env.NodeIdx, env.TabletId);

        const auto tabletActorId = env.GetPipeServer().second;
        const auto sender = runtime.AllocateEdgeActor(env.NodeIdx);
        runtime.Send(
            new IEventHandle(
                tabletActorId,
                sender,
                tablet.CreateRegisterRdmaPipeClientRequest().release()),
            env.NodeIdx);

        auto response = runtime.GrabEdgeEvent<TEvResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_ARGUMENT),
            response->Get()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(*env.Registry, tabletActorId));
    }

    Y_UNIT_TEST(ShouldUnregisterPipesWhenTabletDies)
    {
        using TEvServerDisconnected = TEvTabletPipe::TEvServerDisconnected;

        TTabletEnv env;
        TIndexTabletClient tablet(env.GetRuntime(), env.NodeIdx, env.TabletId);
        tablet.RegisterRdmaPipeClient();

        const auto [pipeServerId, tabletActorId] = env.GetPipeServer();
        UNIT_ASSERT_VALUES_EQUAL(
            tabletActorId,
            FindTablet(*env.Registry, pipeServerId));

        // only the tablet's death may unregister the pipe
        auto& runtime = env.GetRuntime();
        auto dropDisconnect = runtime.AddObserver<TEvServerDisconnected>(
            [&](TEvServerDisconnected::TPtr& ev)
            {
                if (ev->Get()->ServerId == pipeServerId) {
                    ev.Reset();
                }
            });

        env.PipeServers.clear();
        tablet.RebootTablet();
        tablet.WaitReady();

        UNIT_ASSERT_VALUES_EQUAL(
            TActorId(),
            FindTablet(*env.Registry, pipeServerId));

        tablet.RegisterRdmaPipeClient();

        const auto [nextPipeServerId, nextTabletActorId] = env.GetPipeServer();
        UNIT_ASSERT_VALUES_UNEQUAL(tabletActorId, nextTabletActorId);
        UNIT_ASSERT_VALUES_EQUAL(
            nextTabletActorId,
            FindTablet(*env.Registry, nextPipeServerId));
    }

    Y_UNIT_TEST(ShouldRegisterPipesWithForwarderOfTablet)
    {
        TTabletEnv env;
        TIndexTabletClient tablet(env.GetRuntime(), env.NodeIdx, env.TabletId);
        tablet.RegisterRdmaPipeClient();

        const auto pipeServerId = env.GetPipeServer().first;
        const auto forwarderId =
            env.Registry->FindPipe(pipeServerId)->ForwarderId;
        UNIT_ASSERT(forwarderId);

        TIndexTabletClient other(env.GetRuntime(), env.NodeIdx, env.TabletId);
        other.RegisterRdmaPipeClient();

        UNIT_ASSERT_VALUES_EQUAL(2, env.PipeServers.size());
        for (const auto& [serverId, tabletActorId]: env.PipeServers) {
            UNIT_ASSERT_VALUES_EQUAL(
                forwarderId,
                env.Registry->FindPipe(serverId)->ForwarderId);
        }

        env.PipeServers.clear();
        tablet.RebootTablet();
        tablet.WaitReady();
        tablet.RegisterRdmaPipeClient();

        const auto nextForwarderId =
            env.Registry->FindPipe(env.GetPipeServer().first)->ForwarderId;
        UNIT_ASSERT(nextForwarderId);
        UNIT_ASSERT_VALUES_UNEQUAL(forwarderId, nextForwarderId);
    }
}

}   // namespace NCloud::NFileStore::NStorage
