#include "tablet_proxy.h"

#include <cloud/filestore/libs/rdma/protocol.h>
#include <cloud/filestore/libs/storage/tablet_rdma/rdma_tablet_registry.h>
#include <cloud/filestore/libs/storage/testlib/ss_proxy_client.h>
#include <cloud/filestore/libs/storage/testlib/tablet_proxy_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/rdma/iface/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <unordered_set>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

namespace NRdma = NCloud::NStorage::NRdma;

struct TTestRdmaEndpoint final
    : public NRdma::IClientEndpoint
{
    const TString Host;
    const ui32 Port;
    const IClientConnectionHandlerPtr Handler;
    const TBuffer ExternalData;

    bool Stopped = false;

    TTestRdmaEndpoint(
            TString host,
            ui32 port,
            IClientConnectionHandlerPtr handler,
            TBuffer externalData)
        : Host(std::move(host))
        , Port(port)
        , Handler(std::move(handler))
        , ExternalData(std::move(externalData))
    {}

    TResultOrError<NRdma::TClientRequestPtr> AllocateRequest(
        NRdma::IClientRequestHandlerPtr handler,
        std::unique_ptr<NRdma::TNullContext> context,
        size_t requestBytes,
        size_t responseBytes) override
    {
        Y_UNUSED(handler, context, requestBytes, responseBytes);
        return MakeError(E_NOT_IMPLEMENTED);
    }

    ui64 SendRequest(
        NRdma::TClientRequestPtr req,
        TCallContextBasePtr callContext) override
    {
        Y_UNUSED(req, callContext);
        return 0;
    }

    void CancelRequest(ui64 clientRequestId) override
    {
        Y_UNUSED(clientRequestId);
    }

    NThreading::TFuture<void> Stop() override
    {
        Stopped = true;
        return NThreading::MakeFuture();
    }

    void TryForceReconnect() override
    {}

    size_t GetMaxBufferSize() const override
    {
        return Max<size_t>();
    }

    TActorId GetPipeServerId() const
    {
        auto pipeServerId = TTabletRdmaProtocol::ParsePipeServerId(
            TStringBuf(ExternalData.Data(), ExternalData.Size()));
        UNIT_ASSERT_C(
            !HasError(pipeServerId),
            FormatError(pipeServerId.GetError()));
        return pipeServerId.GetResult();
    }
};

struct TTestRdmaClient final
    : public NRdma::IClient
{
    TVector<std::shared_ptr<TTestRdmaEndpoint>> Endpoints;

    void Start() override
    {}

    void Stop() override
    {}

    NThreading::TFuture<NRdma::IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        TBuffer externalData) override
    {
        Y_UNUSED(host, port, externalData);
        return NThreading::MakeFuture<NRdma::IClientEndpointPtr>(nullptr);
    }

    TResultOrError<NRdma::IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        IClientConnectionHandlerPtr handler,
        TBuffer externalData) override
    {
        UNIT_ASSERT(handler);

        Endpoints.push_back(std::make_shared<TTestRdmaEndpoint>(
            std::move(host),
            port,
            std::move(handler),
            std::move(externalData)));
        return NRdma::IClientEndpointPtr(Endpoints.back());
    }

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }

    bool IsAlignedDataEnabled() const override
    {
        return false;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TRdmaEnv
{
    using TRegisterRequest = TEvIndexTablet::TEvRegisterRdmaPipeClientRequest;
    using TRegisterResponse = TEvIndexTablet::TEvRegisterRdmaPipeClientResponse;

    const TString FileSystemId = "test";

    std::shared_ptr<TTestRdmaClient> Client =
        std::make_shared<TTestRdmaClient>();

    TTestEnv Env;
    TTestActorRuntime& Runtime;
    const ui32 NodeIdx;
    TIndexTabletProxyClient TabletProxy;

    ui32 Requests = 0;
    ui32 Responses = 0;
    bool EndpointReturned = true;   // false: a tablet that doesn't know it

    bool ResponsesHeld = false;
    TVector<IEventHandlePtr> HeldResponses;

    // what the storage service gets from the proxy
    TVector<NCloud::NStorage::NRdma::IClientEndpointPtr> Connections;
    TVector<ui64> ConnectionSourceIds;

    TTestActorRuntime::TEventObserverHolder RequestObserver;
    TTestActorRuntime::TEventObserverHolder ResponseObserver;
    TTestActorRuntime::TEventObserverHolder ConnectionObserver;

    explicit TRdmaEnv(bool rdmaEnabledInTablet = true, bool withClient = true)
        : Env(MakeEnvConfig(withClient), MakeStorageConfig(rdmaEnabledInTablet))
        , Runtime(Env.GetRuntime())
        , NodeIdx(Env.AddDynamicNode())
        , TabletProxy(Runtime, NodeIdx)
    {
        TSSProxyClient ssProxy(Env.GetStorageConfig(), Runtime, NodeIdx);
        ssProxy.CreateFileStore(FileSystemId, 1000);

        RequestObserver = Runtime.AddObserver<TRegisterRequest>(
            [&] (TRegisterRequest::TPtr& ev) {
                Y_UNUSED(ev);
                ++Requests;
            });

        ResponseObserver = Runtime.AddObserver<TRegisterResponse>(
            [&] (TRegisterResponse::TPtr& ev) {
                if (ResponsesHeld) {
                    HeldResponses.emplace_back(ev.Release());
                    return;
                }

                ++Responses;

                if (!EndpointReturned) {
                    ev->Get()->Record.ClearEndpoint();
                }
            });

        using TUpdate = TEvService::TEvUpdateRdmaConnection;
        ConnectionObserver = Runtime.AddObserver<TUpdate>(
            [&] (TUpdate::TPtr& ev) {
                UNIT_ASSERT_VALUES_EQUAL(FileSystemId, ev->Get()->FileSystemId);
                Connections.push_back(ev->Get()->Endpoint);
                ConnectionSourceIds.push_back(
                    ev->Get()->FileSystemEventSourceId);
            });
    }

    TTestEnvConfig MakeEnvConfig(bool withClient) const
    {
        TTestEnvConfig config;
        if (withClient) {
            config.RdmaClient = Client;
        }
        return config;
    }

    static NProto::TStorageConfig MakeStorageConfig(bool rdmaEnabledInTablet)
    {
        NProto::TStorageConfig config;
        config.SetTabletDirectRdmaEnabled(rdmaEnabledInTablet);
        return config;
    }

    void EnableRdma()
    {
        TabletProxy.SendRequest(
            MakeIndexTabletProxyServiceId(),
            std::make_unique<TEvIndexTabletProxy::TEvEnableRdma>(
                FileSystemId));
    }

    void WaitFor(std::function<bool()> condition)
    {
        if (condition()) {
            return;
        }

        Runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = std::move(condition)});
    }

    void WaitForEndpoints(size_t count)
    {
        WaitFor([&, count] { return Client->Endpoints.size() == count; });
    }

    void WaitForResponses(ui32 count)
    {
        WaitFor([&, count] { return Responses == count; });
        Runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
    }

    ui64 GetTabletId()
    {
        TSSProxyClient ssProxy(Env.GetStorageConfig(), Runtime, NodeIdx);
        return ssProxy.DescribeFileStore(FileSystemId)
            ->PathDescription.GetFileStoreDescription()
            .GetIndexTabletId();
    }

    i64 GetCounter(const TString& name, bool derivative = false)
    {
        return Runtime.GetAppData(NodeIdx).Counters
            ->GetSubgroup("counters", "filestore")
            ->GetSubgroup("component", "tablet_proxy")
            ->GetCounter(name, derivative)
            ->Val();
    }

    // The pipe is registered by the tablet for RDMA, and the endpoint is the
    // one of the tablet's node.
    void CheckEndpoint(const TTestRdmaEndpoint& endpoint)
    {
        const auto pipeServerId = endpoint.GetPipeServerId();
        const auto registry =
            Env.GetRdmaTabletRegistry(pipeServerId.NodeId());

        UNIT_ASSERT(registry->FindPipe(pipeServerId));
        UNIT_ASSERT_VALUES_EQUAL(
            registry->GetEndpoint().GetHost(),
            endpoint.Host);
        UNIT_ASSERT_VALUES_EQUAL(
            registry->GetEndpoint().GetPort(),
            endpoint.Port);
        UNIT_ASSERT(!endpoint.Stopped);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIndexTabletProxyTest)
{
    Y_UNIT_TEST(ShouldHandleRequests)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TSSProxyClient ssProxy(env.GetStorageConfig(), env.GetRuntime(), nodeIdx);
        ssProxy.CreateFileStore("test", 1000);

        TIndexTabletProxyClient tabletProxy(env.GetRuntime(), nodeIdx);
        tabletProxy.WaitReady("test");
    }

    Y_UNIT_TEST(ShouldDetectRemoteTabletDeath)
    {
        TTestEnvConfig cfg {.StaticNodes = 1, .DynamicNodes = 2};
        TTestEnv env(cfg);

        auto& runtime = env.GetRuntime();
        ui32 nodeIdx1 = env.AddDynamicNode();

        TSSProxyClient ssProxy(env.GetStorageConfig(), runtime, nodeIdx1);
        ssProxy.CreateFileStore("test", 1000);

        auto response = ssProxy.DescribeFileStore("test");
        auto fsTabletId = response->
            PathDescription.
            GetFileStoreDescription().
            GetIndexTabletId();

        std::unordered_set<TActorId> connections;
        runtime.SetEventFilter([&] (auto& runtime, auto& event) {
            Y_UNUSED(runtime);
            switch (event->GetTypeRewrite()) {
                case TEvTabletPipe::EvClientConnected: {
                    auto* msg =
                        event->template Get<TEvTabletPipe::TEvClientConnected>();
                    if (msg->TabletId == fsTabletId) {
                        connections.emplace(event->Recipient);
                    }
                    break;
                }
                case TEvTabletPipe::EvClientDestroyed: {
                    auto* msg =
                        event->template Get<TEvTabletPipe::TEvClientDestroyed>();
                    if (msg->TabletId == fsTabletId) {
                        connections.erase(event->Recipient);
                    }
                    break;
                }
            }
            return false;
        });

        TIndexTabletProxyClient tabletProxy1(env.GetRuntime(), nodeIdx1);
        tabletProxy1.WaitReady("test");

        ui32 nodeIdx2 = env.AddDynamicNode();

        TIndexTabletProxyClient tabletProxy2(env.GetRuntime(), nodeIdx2);
        tabletProxy2.WaitReady("test");

        UNIT_ASSERT_LE(2, connections.size());

        RebootTablet(runtime, fsTabletId, tabletProxy1.GetSender(), nodeIdx1);
        runtime.DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&]()
            {
                return connections.empty();
            }});
    }

    Y_UNIT_TEST(ShouldNotDie)
    {
        TTestEnv env;

        ui32 nodeIdx = env.AddDynamicNode();

        TSSProxyClient ssProxy(
            env.GetStorageConfig(),
            env.GetRuntime(),
            nodeIdx);
        ssProxy.CreateFileStore("test", 1000);

        TIndexTabletProxyClient tabletProxy(env.GetRuntime(), nodeIdx);
        tabletProxy.WaitReady("test");
        tabletProxy.SendRequest(
            MakeIndexTabletProxyServiceId(),
            std::make_unique<TEvents::TEvPoisonPill>());
        env.GetRuntime().DispatchEvents({}, TDuration::MilliSeconds(100));
        tabletProxy.WaitReady("test");
    }

    Y_UNIT_TEST(ShouldForwardRequestsByAliases)
    {
        const TString originalFs = "test";
        const TString mirroredFs = "test-mirrored";

        NProto::TStorageConfig::TFilestoreAliasEntry entry;
        entry.SetAlias(mirroredFs);
        entry.SetFsId(originalFs);
        NProto::TStorageConfig::TFilestoreAliases aliases;
        aliases.MutableEntries()->Add(std::move(entry));
        NProto::TStorageConfig storageConfig;
        storageConfig.MutableFilestoreAliases()->Swap(&aliases);

        TTestEnvConfig cfg{.StaticNodes = 1, .DynamicNodes = 2};
        TTestEnv env(cfg, storageConfig);

        auto& runtime = env.GetRuntime();
        ui32 nodeIdx = env.AddDynamicNode();

        TSSProxyClient ssProxy(env.GetStorageConfig(), runtime, nodeIdx);
        ssProxy.CreateFileStore(originalFs, 1000);
        ssProxy.CreateFileStore(mirroredFs, 1000);

        TIndexTabletProxyClient tabletProxy(env.GetRuntime(), nodeIdx);

        TVector<TActorId> responseTabletIds;
        bool responseSent = false;

        env.GetRuntime().SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvService::EvListNodesResponse: {
                        if (!responseSent) {
                            responseTabletIds.push_back(event->Sender);
                            responseSent = true;
                        }
                        break;
                    }
                }

                return false;
            });

        tabletProxy.SendListNodesRequest(originalFs, RootNodeId);
        tabletProxy.RecvListNodesResponse();
        responseSent = false;
        tabletProxy.SendListNodesRequest(mirroredFs, RootNodeId);
        tabletProxy.RecvListNodesResponse();

        // Both responses should be sent by the same actor
        UNIT_ASSERT_EQUAL(responseTabletIds.size(), 2);
        UNIT_ASSERT_EQUAL(responseTabletIds[0], responseTabletIds[1]);
    }

    Y_UNIT_TEST(ShouldRegisterPipeForRdmaAndStartRdmaEndpoint)
    {
        TRdmaEnv env;

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForEndpoints(1);

        env.CheckEndpoint(*env.Client->Endpoints[0]);
        UNIT_ASSERT_VALUES_EQUAL(1, env.Requests);
    }

    Y_UNIT_TEST(ShouldRegisterPipeForRdmaOnlyAfterRdmaIsEnabledForFileSystem)
    {
        TRdmaEnv env;

        env.TabletProxy.WaitReady(env.FileSystemId);
        UNIT_ASSERT_VALUES_EQUAL(0, env.Requests);
        UNIT_ASSERT_VALUES_EQUAL(0, env.Client->Endpoints.size());

        env.EnableRdma();
        env.WaitForEndpoints(1);

        env.CheckEndpoint(*env.Client->Endpoints[0]);
        UNIT_ASSERT_VALUES_EQUAL(1, env.Requests);

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        UNIT_ASSERT_VALUES_EQUAL(1, env.Requests);
        UNIT_ASSERT_VALUES_EQUAL(1, env.Client->Endpoints.size());
    }

    Y_UNIT_TEST(ShouldNotRegisterPipeForRdmaWithoutRdmaClient)
    {
        TRdmaEnv env(
            true,    // rdmaEnabledInTablet
            false);  // withClient

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.Runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL(0, env.Requests);
    }

    Y_UNIT_TEST(ShouldNotStartRdmaEndpointIfTabletReturnsNoEndpoint)
    {
        TRdmaEnv env;
        env.EndpointReturned = false;

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForResponses(1);

        UNIT_ASSERT_VALUES_EQUAL(0, env.Client->Endpoints.size());
    }

    Y_UNIT_TEST(ShouldNotStartRdmaEndpointIfTabletRejectsRegistration)
    {
        TRdmaEnv env(
            false,   // rdmaEnabledInTablet
            true);   // withClient

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForResponses(1);

        UNIT_ASSERT_VALUES_EQUAL(0, env.Client->Endpoints.size());
    }

    Y_UNIT_TEST(ShouldCountRdmaConnections)
    {
        TRdmaEnv env;

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForEndpoints(1);

        const auto getDisconnects = [&] {
            return env.GetCounter("RdmaDisconnects", true /* derivative */);
        };

        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("RdmaConnectedEndpoints"));

        const auto endpoint = env.Client->Endpoints[0];
        endpoint->Handler->HandleConnected();
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("RdmaConnectedEndpoints"));

        // the endpoint reconnects by itself
        endpoint->Handler->HandleDisconnected();
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("RdmaConnectedEndpoints"));
        UNIT_ASSERT_VALUES_EQUAL(1, getDisconnects());

        endpoint->Handler->HandleUnavailable();
        endpoint->Handler->HandleConnected();
        UNIT_ASSERT_VALUES_EQUAL(1, env.GetCounter("RdmaConnectedEndpoints"));

        // the endpoint is stopped along with the pipe
        RebootTablet(
            env.Runtime,
            env.GetTabletId(),
            env.TabletProxy.GetSender(),
            env.NodeIdx);
        env.WaitFor([&] { return endpoint->Stopped; });

        endpoint->Handler->HandleDisconnected();
        UNIT_ASSERT_VALUES_EQUAL(0, env.GetCounter("RdmaConnectedEndpoints"));
        UNIT_ASSERT_VALUES_EQUAL(2, getDisconnects());
    }

    Y_UNIT_TEST(ShouldStopRdmaEndpointWhenPipeBreaksAndStartItForNewPipe)
    {
        TRdmaEnv env;

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForEndpoints(1);

        const auto endpoint1 = env.Client->Endpoints[0];

        RebootTablet(
            env.Runtime,
            env.GetTabletId(),
            env.TabletProxy.GetSender(),
            env.NodeIdx);
        env.WaitFor([&] { return endpoint1->Stopped; });

        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForEndpoints(2);

        const auto endpoint2 = env.Client->Endpoints[1];
        UNIT_ASSERT_VALUES_UNEQUAL(
            endpoint1->GetPipeServerId(),
            endpoint2->GetPipeServerId());
        env.CheckEndpoint(*endpoint2);
        UNIT_ASSERT_VALUES_EQUAL(2, env.Requests);
    }

    Y_UNIT_TEST(ShouldPassRdmaConnectionToStorageService)
    {
        TRdmaEnv env;

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitFor([&] { return env.Connections.size() == 1; });

        UNIT_ASSERT(env.Client->Endpoints[0] == env.Connections[0]);

        // the proxy sets the same id in the requests that it sends
        ui64 sourceId = 0;
        auto observer =
            env.Runtime.AddObserver<TEvService::TEvGetNodeAttrRequest>(
                [&] (TEvService::TEvGetNodeAttrRequest::TPtr& ev) {
                    const auto& headers = ev->Get()->Record.GetHeaders();
                    if (headers.GetFileSystemEventSourceId()) {
                        sourceId = headers.GetFileSystemEventSourceId();
                    }
                });

        auto request = std::make_unique<TEvService::TEvGetNodeAttrRequest>();
        request->Record.SetFileSystemId(env.FileSystemId);
        env.TabletProxy.SendRequest(
            MakeIndexTabletProxyServiceId(),
            std::move(request));
        env.WaitFor([&] { return sourceId != 0; });

        UNIT_ASSERT_VALUES_EQUAL(sourceId, env.ConnectionSourceIds[0]);

        RebootTablet(
            env.Runtime,
            env.GetTabletId(),
            env.TabletProxy.GetSender(),
            env.NodeIdx);
        env.WaitFor([&] { return env.Connections.size() == 2; });

        UNIT_ASSERT(!env.Connections[1]);

        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitFor([&] { return env.Connections.size() == 3; });

        UNIT_ASSERT(env.Client->Endpoints[1] == env.Connections[2]);
        UNIT_ASSERT_VALUES_EQUAL(sourceId, env.ConnectionSourceIds[2]);
    }

    Y_UNIT_TEST(ShouldIgnoreRdmaRegistrationOfBrokenPipe)
    {
        TRdmaEnv env;
        env.ResponsesHeld = true;

        env.EnableRdma();
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitFor([&] { return env.HeldResponses.size() == 1; });

        RebootTablet(
            env.Runtime,
            env.GetTabletId(),
            env.TabletProxy.GetSender(),
            env.NodeIdx);

        env.ResponsesHeld = false;
        env.TabletProxy.WaitReady(env.FileSystemId);
        env.WaitForEndpoints(1);

        env.Runtime.Send(env.HeldResponses[0].release(), env.NodeIdx);
        env.Runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL(1, env.Client->Endpoints.size());
        env.CheckEndpoint(*env.Client->Endpoints[0]);
    }
}

}   // namespace NCloud::NFileStore::NStorage
