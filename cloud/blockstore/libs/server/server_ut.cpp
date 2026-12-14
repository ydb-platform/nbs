#include "server.h"

#include "server_test.h"

#include <cloud/blockstore/libs/client/client.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/diagnostics/request_stats.h>
#include <cloud/blockstore/libs/diagnostics/server_stats_test.h>
#include <cloud/blockstore/libs/diagnostics/start_endpoint_test.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats_test.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/service/service_test.h>

#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_provider.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/env.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/folder/path.h>
#include <util/generic/guid.h>
#include <util/generic/scope.h>

#include <array>
#include <atomic>
#include <tuple>
#include <utility>

namespace NCloud::NBlockStore::NServer {

using namespace NThreading;

using namespace NCloud::NBlockStore::NClient;

namespace {

////////////////////////////////////////////////////////////////////////////////

void CheckDescribe(auto endpoint, TString cellId, ui32 errorCode)
{
    auto request = std::make_shared<NProto::TDescribeVolumeRequest>();
    if (cellId) {
        request->MutableHeaders()->SetCellId(cellId);
    }

    auto future = endpoint->DescribeVolume(
        MakeIntrusive<TCallContext>(),
        std::move(request));

    const auto& response = future.GetValue(TDuration::Seconds(5));
    UNIT_ASSERT_VALUES_EQUAL(errorCode, response.GetError().GetCode());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServerTest)
{
    Y_UNIT_TEST(ShouldPrepareRequestHeaders)
    {
        NProto::THeaders headers;

        NImpl::PrepareRequestHeaders(
            NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL,
            "ipv6:%5Bfe80::1%2542%5D:12345",
            "test-auth-token",
            headers);

        const auto& internal = headers.GetInternal();
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL),
            static_cast<ui32>(internal.GetRequestSource()));
        UNIT_ASSERT_VALUES_EQUAL(
            "ipv6:[fe80::1%42]:12345",
            internal.GetPeer());
        UNIT_ASSERT_VALUES_EQUAL("test-auth-token", internal.GetAuthToken());
    }

    Y_UNIT_TEST(ShouldHandleRequests)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TPingRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldHandleAuthRequests)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);
        ui16 secureEndpointPort = portManager.GetPort(9003);

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    "test",
                    request->GetHeaders().GetInternal().GetAuthToken()
                );
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetSecureEndpoint(
                secureEndpointPort,
                "certs/server.crt",
                "certs/server.crt",
                "certs/server.key")
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetSecureEndpoint(
                secureEndpointPort,
                "certs/server.crt",
                "test")
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TPingRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    // NBS-3132
    // Y_UNIT_TEST(ShouldHandleAuthRequestsWithCustomClientCertificate)
    // {
    //     TPortManager portManager;
    //     ui16 port = portManager.GetPort(9001);

    //     auto service = std::make_shared<TTestService>();
    //     service->PingHandler =
    //         [&] (std::shared_ptr<NProto::TPingRequest> request) {
    //             UNIT_ASSERT_VALUES_EQUAL(
    //                 "test",
    //                 request->GetHeaders().GetInternal().GetAuthToken()
    //             );
    //             return MakeFuture<NProto::TPingResponse>();
    //         };

    //     TTestFactory testFactory;

    //     auto server = testFactory.CreateServerBuilder()
    //         .SetSecureEndpoint(
    //             port,
    //             "certs/server.crt",
    //             "certs/server.crt",
    //             "certs/server.key")
    //         .BuildServer(service);

    //     auto client = testFactory.CreateClientBuilder()
    //         .SetSecureEndpoint(
    //             port,
    //             "certs/server.crt",
    //             "test")
    //         .SetCertificate(
    //             "certs/server.crt",
    //             "certs/server.key")
    //         .BuildClient();

    //     server->Start();
    //     client->Start();
    //     Y_DEFER {
    //         client->Stop();
    //         server->Stop();
    //     };

    //     auto endpoint = client->CreateEndpoint();
    //     endpoint = testFactory.CreateDurableClient(std::move(endpoint));

    //     endpoint->Start();
    //     Y_DEFER {
    //         endpoint->Stop();
    //     };

    //     auto future = endpoint->Ping(
    //         MakeIntrusive<TCallContext>(),
    //         std::make_shared<NProto::TPingRequest>()
    //     );

    //     const auto& response = future.GetValue(TDuration::Seconds(5));
    //     UNIT_ASSERT_C(!HasError(response), response.GetError());
    // }

    Y_UNIT_TEST(ShouldHandleAuthRequestsWithMultipleCertificates)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);
        ui16 secureEndpointPort = portManager.GetPort(9003);

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    "test",
                    request->GetHeaders().GetInternal().GetAuthToken()
                );
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetSecureEndpoint(
                secureEndpointPort,
                "certs/server.crt",
                {},
                {})
            .AddCert(
                "certs/server_fallback.crt",
                "certs/server.key")
            .AddCert(
                "certs/server.crt",
                "certs/server.key")
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetSecureEndpoint(
                secureEndpointPort,
                "certs/server.crt",
                "test")
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TPingRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldHandleSecureAndInsecureClientsSimultaneously)
    {
        TPortManager portManager;
        ui16 securePort = portManager.GetPort(9001);
        ui16 insecurePort = portManager.GetPort(9002);
        ui16 dataPort = portManager.GetPort(9003);

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(insecurePort)
            .SetSecureEndpoint(
                securePort,
                "certs/server.crt",
                "certs/server.crt",
                "certs/server.key")
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto secureClient = testFactory.CreateClientBuilder()
            .SetSecureEndpoint(
                securePort,
                "certs/server.crt",
                "test")
            .SetDataPort(dataPort)
            .BuildClient();

        auto insecureClient = testFactory.CreateClientBuilder()
            .SetPort(insecurePort)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        secureClient->Start();
        insecureClient->Start();
        Y_DEFER {
            insecureClient->Stop();
            secureClient->Stop();
            server->Stop();
        };

        auto secureEndpoint = secureClient->CreateEndpoint();
        auto insecureEndpoint = insecureClient->CreateEndpoint();

        secureEndpoint->Start();
        insecureEndpoint->Start();
        Y_DEFER {
            insecureEndpoint->Stop();
            secureEndpoint->Stop();
        };

        auto futureFromSecure = secureEndpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TPingRequest>()
        );

        auto futureFromInsecure = insecureEndpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TPingRequest>()
        );

        const auto& responseFromSecure =
            futureFromSecure.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(responseFromSecure), responseFromSecure.GetError());

        const auto& responseFromInsecure =
            futureFromInsecure.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(responseFromInsecure), responseFromInsecure.GetError());
    }

    Y_UNIT_TEST(ShouldFailRequestWithNonEmptyInternalHeaders)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    "",
                    request->GetHeaders().GetInternal().GetAuthToken()
                );
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto request = std::make_shared<NProto::TPingRequest>();
        request->MutableHeaders()->MutableInternal()->SetAuthToken("test");
        auto future = endpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::move(request)
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldPropagateClientId)
    {
        TString clientId = "testClientId";
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                UNIT_ASSERT(request->HasHeaders());
                UNIT_ASSERT_VALUES_EQUAL(clientId, request->GetHeaders().GetClientId());
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetClientId(clientId)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->Ping(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TPingRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldFailRequestsToWrongServiceFromControlClient)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->WriteBlocksHandler =
            [&] (std::shared_ptr<NProto::TWriteBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TWriteBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        // mismatched Client/DataClient
        auto client = testFactory.CreateClientBuilder()
            .SetPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->WriteBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TWriteBlocksRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(
            E_GRPC_UNIMPLEMENTED,
            response.GetError().GetCode()
        );
    }

    Y_UNIT_TEST(ShouldFailRequestsToWrongServiceFromDataClient)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->WriteBlocksHandler =
            [&] (std::shared_ptr<NProto::TWriteBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TWriteBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        // mismatched Client/DataClient
        auto client = testFactory.CreateClientBuilder()
            .SetDataPort(port)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateDataEndpoint();
        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->WriteBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TWriteBlocksRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(
            E_GRPC_UNIMPLEMENTED,
            response.GetError().GetCode()
        );
    }

    Y_UNIT_TEST(ShouldCancelRequestsOnServerShutdown)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto writePromise = NewPromise<NProto::TWriteBlocksResponse>();
        auto writeRequestReceivedPromise = NewPromise<void>();

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TPingResponse>();
            };
        service->WriteBlocksHandler =
            [&] (std::shared_ptr<NProto::TWriteBlocksRequest> request) {
                Y_UNUSED(request);
                writeRequestReceivedPromise.SetValue();
                return writePromise;   // will hang until value is set
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->WriteBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TWriteBlocksRequest>()
        );

        // wait until server receive write request
        writeRequestReceivedPromise.GetFuture().GetValue(TDuration::Seconds(5));

        server->Stop();

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL_C(
            EDiagnosticsErrorKind::ErrorRetriable,
            GetDiagnosticsErrorKind(response.GetError()),
            response.GetError());
        UNIT_ASSERT_VALUES_EQUAL_C(
            EErrorKind::ErrorRetriable,
            GetErrorKind(response.GetError()),
            response.GetError()
        );

        writePromise.SetValue(NProto::TWriteBlocksResponse());
    }

    Y_UNIT_TEST(ShouldCancelRequestsOnClientShutdown)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto writePromise = NewPromise<NProto::TWriteBlocksResponse>();

        auto service = std::make_shared<TTestService>();
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TPingResponse>();
            };
        service->WriteBlocksHandler =
            [&] (std::shared_ptr<NProto::TWriteBlocksRequest> request) {
                Y_UNUSED(request);
                return writePromise;   // will hang until value is set
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->WriteBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TWriteBlocksRequest>()
        );

        // control request to ensure client and server completely started
        {
            auto future = endpoint->Ping(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TPingRequest>()
            );
            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }

        endpoint->Stop();
        client->Stop();

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(
            E_GRPC_CANCELLED,
            response.GetError().GetCode()
        );

        writePromise.SetValue(NProto::TWriteBlocksResponse());
    }

    Y_UNIT_TEST(ShouldIdentifyInsecureControlChannelSource)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    int(NProto::SOURCE_INSECURE_CONTROL_CHANNEL),
                    int(request->GetHeaders().GetInternal().GetRequestSource())
                );
                return MakeFuture<NProto::TReadBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->ReadBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldIdentifySecureControlChannelSource)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);
        ui16 securePort = portManager.GetPort(9003);

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    int(NProto::SOURCE_SECURE_CONTROL_CHANNEL),
                    int(request->GetHeaders().GetInternal().GetRequestSource())
                );
                return MakeFuture<NProto::TReadBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetSecureEndpoint(
                securePort,
                "certs/server.crt",
                "certs/server.crt",
                "certs/server.key")
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetSecureEndpoint(
                securePort,
                "certs/server.crt",
                "test")
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->ReadBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldIdentifyTcpDataChannelSource)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->UploadClientMetricsHandler =
            [&] (std::shared_ptr<NProto::TUploadClientMetricsRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    int(NProto::SOURCE_TCP_DATA_CHANNEL),
                    int(request->GetHeaders().GetInternal().GetRequestSource())
                );
                return MakeFuture<NProto::TUploadClientMetricsResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateDataEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->UploadClientMetrics(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TUploadClientMetricsRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldIdentifyFdControlChannelSource)
    {
        TFsPath unixSocket(CreateGuidAsString() + ".sock");
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    int(NProto::SOURCE_FD_CONTROL_CHANNEL),
                    int(request->GetHeaders().GetInternal().GetRequestSource())
                );
                return MakeFuture<NProto::TReadBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetUnixSocketPath(unixSocket.GetPath())
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(nullptr, service);

        auto client = testFactory.CreateClientBuilder()
            .SetUnixSocketPath(unixSocket.GetPath())
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->ReadBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldHandleRequestsWithUnixSocket)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);
        TFsPath unixSocket(CreateGuidAsString() + ".sock");

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    int(NProto::SOURCE_FD_CONTROL_CHANNEL),
                    int(request->GetHeaders().GetInternal().GetRequestSource())
                );
                return MakeFuture<NProto::TReadBlocksResponse>();
            };
        service->ListEndpointsHandler =
            [&] (std::shared_ptr<NProto::TListEndpointsRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    int(NProto::SOURCE_FD_CONTROL_CHANNEL),
                    int(request->GetHeaders().GetInternal().GetRequestSource())
                );
                UNIT_ASSERT(!request->GetHeaders().GetInternal().GetPeer().empty());
                return MakeFuture<NProto::TListEndpointsResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetUnixSocketPath(unixSocket.GetPath())
            .BuildServer(nullptr, service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetUnixSocketPath(unixSocket.GetPath())
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        {
            auto future = endpoint->ReadBlocks(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TReadBlocksRequest>()
            );

            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }

        {
            auto future = endpoint->ListEndpoints(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TListEndpointsRequest>()
            );

            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }
    }

    Y_UNIT_TEST(ShouldThrowCriticalEventIfFailedToStartUnixSocketEndpoint)
    {
        NMonitoring::TDynamicCountersPtr counters = new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        auto errorCounter =
            counters->GetCounter("AppCriticalEvents/EndpointStartingError", true);

        TFsPath unixSocket("./invalid/path/test_socket");

        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TReadBlocksResponse>();
            };

        TTestFactory testFactory;
        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetUnixSocketPath(unixSocket.GetPath())
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        UNIT_ASSERT_VALUES_EQUAL(0, static_cast<int>(*errorCounter));
        server->Start();
        UNIT_ASSERT_VALUES_EQUAL(1, static_cast<int>(*errorCounter));

        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto future = endpoint->ReadBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksRequest>()
        );

        const auto& response = future.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
    }

    Y_UNIT_TEST(ShouldCleanVolumeStatsWhileUnmountVolume)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);
        TString diskId = "testDiskId";

        auto service = std::make_shared<TTestService>();
        service->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                NProto::TMountVolumeResponse response;
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                return MakeFuture(response);
            };
        service->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TUnmountVolumeResponse>();
            };

        auto serverVolumeStats = std::make_shared<TTestVolumeStats<>>();
        auto clientVolumeStats = std::make_shared<TTestVolumeStats<>>();

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetVolumeStats(serverVolumeStats)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetVolumeStats(clientVolumeStats)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        {
            auto request = std::make_shared<NProto::TMountVolumeRequest>();
            request->SetDiskId(diskId);

            auto future = endpoint->MountVolume(
                MakeIntrusive<TCallContext>(),
                std::move(request));

            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{diskId},
            serverVolumeStats->DiskIds
        );
        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>{diskId},
            clientVolumeStats->DiskIds
        );

        {
            auto request = std::make_shared<NProto::TUnmountVolumeRequest>();
            request->SetDiskId(diskId);

            auto future = endpoint->UnmountVolume(
                MakeIntrusive<TCallContext>(),
                std::move(request));

            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>(),
            serverVolumeStats->DiskIds
        );
        UNIT_ASSERT_VALUES_EQUAL(
            TSet<TString>(),
            clientVolumeStats->DiskIds
        );
    }

    Y_UNIT_TEST(ShouldHandleRequestsWithUnixSocketAfterRestart)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);
        TFsPath unixSocket(CreateGuidAsString() + ".sock");

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TReadBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetUnixSocketPath(unixSocket.GetPath())
            .BuildServer(nullptr, service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetUnixSocketPath(unixSocket.GetPath())
            .BuildClient();

        server->Start();

        client->Start();

        auto endpoint = client->CreateEndpoint();
        endpoint->Start();

        {
            server->Stop();
            server = testFactory.CreateServerBuilder()
                .SetPort(port)
                .SetDataPort(dataPort)
                .SetUnixSocketPath(unixSocket.GetPath())
                .BuildServer(nullptr, service);
            server->Start();
        }

        bool success = false;
        for (int i = 0; i < 3; ++i) {
            auto future = endpoint->ReadBlocks(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TReadBlocksRequest>()
            );

            const auto& response = future.GetValue(TDuration::Seconds(5));
            if (!HasError(response)) {
                success = true;
                break;
            }
        }

        UNIT_ASSERT(success);

        endpoint->Stop();
        client->Stop();
        server->Stop();
    }

    Y_UNIT_TEST(ShouldHandleLocalIORequestsWithOverheadBuffer)
    {
        ui32 blocksCount = 42;
        ui32 blockSize = 512;
        ui32 overheadSize = 1234;
        char content = 'x';

        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(blocksCount, request->GetBlocksCount());

                NProto::TReadBlocksResponse response;
                auto& buffers = *response.MutableBlocks()->MutableBuffers();
                for (size_t i = 0; i < blocksCount; ++i) {
                    auto* buf = buffers.Add();
                    buf->ReserveAndResize(blockSize);
                    memset(
                        const_cast<char*>(buf->data()),
                        content,
                        buf->size());
                }

                return MakeFuture(std::move(response));
            };
        service->WriteBlocksHandler =
            [&] (std::shared_ptr<NProto::TWriteBlocksRequest> request) {
                UNIT_ASSERT_VALUES_EQUAL(
                    blocksCount,
                    request->GetBlocks().GetBuffers().size());

                for (const auto& block: request->GetBlocks().GetBuffers()) {
                    UNIT_ASSERT_VALUES_EQUAL(block.size(), blockSize);
                    UNIT_ASSERT_VALUES_EQUAL(
                        TString(blockSize, content),
                        block.data());
                }

                return MakeFuture<NProto::TWriteBlocksResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        {
            TString buffer(blocksCount * blockSize + overheadSize, 0);
            auto sglist = TSgList{{buffer.data(), buffer.size()}};

            auto request = std::make_shared<NProto::TReadBlocksLocalRequest>();
            request->SetBlocksCount(blocksCount);
            request->SetBlockSize(blockSize);
            request->Sglist = TGuardedSgList(sglist);

            auto future = endpoint->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::move(request));

            const auto& response = future.GetValue(TDuration::Seconds(5));

            for (size_t i = 0; i < buffer.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    i < blocksCount * blockSize ? content : 0,
                    buffer[i]);
            }
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }

        {
            TString buffer(blocksCount * blockSize + overheadSize, 0);
            memset(const_cast<char*>(buffer.data()), content, blocksCount * blockSize);

            auto request = std::make_shared<NProto::TWriteBlocksLocalRequest>();
            request->SetBlockSize(blockSize);
            request->BlocksCount = blocksCount;
            request->Sglist = TGuardedSgList({{buffer.data(), buffer.size()}});

            auto future = endpoint->WriteBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::move(request));

            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }
    }

    Y_UNIT_TEST(ShouldNotHandleIORequestsFromTcpDataChannelSource)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TReadBlocksResponse>();
            };
        service->WriteBlocksHandler =
            [&] (std::shared_ptr<NProto::TWriteBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TWriteBlocksResponse>();
            };
        service->ZeroBlocksHandler =
            [&] (std::shared_ptr<NProto::TZeroBlocksRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TZeroBlocksResponse>();
            };
        service->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TMountVolumeResponse>();
            };
        service->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TUnmountVolumeResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateDataEndpoint();
        endpoint = testFactory.CreateDurableClient(std::move(endpoint));

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        auto checkError = []<typename T>(T future) {
            const auto& response = future.GetValue(TDuration::Seconds(5));
            UNIT_ASSERT(HasError(response));
            auto error = response.GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(E_ARGUMENT, error.GetCode(), error);
        };

        checkError(endpoint->ReadBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksRequest>()));
        checkError(endpoint->WriteBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TWriteBlocksRequest>()));
        checkError(endpoint->ZeroBlocks(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TZeroBlocksRequest>()));
        checkError(endpoint->MountVolume(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TMountVolumeRequest>()));
        checkError(endpoint->UnmountVolume(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TUnmountVolumeRequest>()));
    }

    Y_UNIT_TEST(ShouldCheckCellIdInDescribeVolumeRequestIfCellsAreOn)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TDescribeVolumeResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .SetCellId("abc")  // turn on cell id check in DescribeVolume
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        CheckDescribe(endpoint, "xyz", E_REJECTED);
        CheckDescribe(endpoint, "", S_OK);
    }

    Y_UNIT_TEST(ShouldCheckCellIdInDescribeVolumeRequestIfCellsAreOff)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TDescribeVolumeResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();

        endpoint->Start();
        Y_DEFER {
            endpoint->Stop();
        };

        CheckDescribe(endpoint, "xyz", E_REJECTED);
        CheckDescribe(endpoint, "", S_OK);
    }

    Y_UNIT_TEST(ShouldServeIOEndpointOnControlPort)
    {
        TPortManager portManager;
        ui16 port = portManager.GetPort(9001);
        ui16 dataPort = portManager.GetPort(9002);

        auto service = std::make_shared<TTestService>();
        TString ioPeer;
        service->ZeroBlocksHandler =
            [&] (std::shared_ptr<NProto::TZeroBlocksRequest> request) {
                ioPeer = request->GetHeaders().GetInternal().GetPeer();
                return MakeFuture<NProto::TZeroBlocksResponse>();
            };
        TString controlPeer;
        service->PingHandler =
            [&] (std::shared_ptr<NProto::TPingRequest> request) {
                controlPeer = request->GetHeaders().GetInternal().GetPeer();
                return MakeFuture<NProto::TPingResponse>();
            };

        TTestFactory testFactory;

        auto server = testFactory.CreateServerBuilder()
            .SetPort(port)
            .SetDataPort(dataPort)
            .BuildServer(service);

        auto client = testFactory.CreateClientBuilder().BuildEndpointFactory();
        // a data client pointed at the control port
        auto dataClient =
            testFactory.CreateClientBuilder().SetDataPort(port).BuildClient();

        server->Start();
        client->Start();
        dataClient->Start();
        Y_DEFER {
            dataClient->Stop();
            client->Stop();
            server->Stop();
        };

        auto zeroBlocks = [] (const IBlockStorePtr& endpoint) {
            auto future = endpoint->ZeroBlocks(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TZeroBlocksRequest>());
            return future.GetValue(TDuration::Seconds(5)).GetError();
        };

        // the data service is refused on a control port
        auto error = zeroBlocks(dataClient->CreateDataEndpoint());
        UNIT_ASSERT_VALUES_EQUAL_C(E_GRPC_UNIMPLEMENTED, error.GetCode(), error);

        auto ioEndpoint = client->CreateIOEndpoint("localhost", port, false);
        error = zeroBlocks(ioEndpoint);
        UNIT_ASSERT_C(!HasError(error), error);

        // the I/O endpoint is on a TCP connection of its own
        auto controlEndpoint = client->CreateEndpoint("localhost", port, false);
        auto ping = controlEndpoint
                        ->Ping(
                            MakeIntrusive<TCallContext>(),
                            std::make_shared<NProto::TPingRequest>())
                        .GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(ping), ping.GetError());
        UNIT_ASSERT(controlPeer);
        UNIT_ASSERT(ioPeer);
        UNIT_ASSERT_VALUES_UNEQUAL(controlPeer, ioPeer);
    }

    Y_UNIT_TEST(ShouldTrackStartEndpointMountAndAccessModes)
    {
        const auto& modes = StartEndpointModes;

        const size_t requestCount = modes.size() * 2;
        TVector<TPromise<void>> receivedPromises;
        TVector<TPromise<NProto::TStartEndpointResponse>> responsePromises;
        for (size_t i = 0; i < requestCount; ++i) {
            receivedPromises.push_back(NewPromise<void>());
            responsePromises.push_back(
                NewPromise<NProto::TStartEndpointResponse>());
        }

        auto service = std::make_shared<TTestService>();
        service->StartEndpointHandler =
            [&](std::shared_ptr<NProto::TStartEndpointRequest> request)
        {
            const auto index = request->GetHeaders().GetRequestId() - 1;
            receivedPromises.at(index).SetValue();
            return responsePromises.at(index).GetFuture();
        };

        TTestFactory testFactory;
        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        testFactory.RequestStats = CreateServerRequestStats(
            counters,
            testFactory.Timer,
            EHistogramCounterOption::ReportMultipleCounters,
            {});

        TPortManager portManager;
        const ui16 port = portManager.GetPort(9001);
        const ui16 dataPort = portManager.GetPort(9002);
        auto server = testFactory.CreateServerBuilder()
                          .SetPort(port)
                          .SetDataPort(dataPort)
                          .BuildServer(service);

        // Only server requests contribute to the counters under test.
        testFactory.RequestStats = CreateRequestStatsStub();
        auto client = testFactory.CreateClientBuilder()
                          .SetPort(port)
                          .SetDataPort(dataPort)
                          .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER
        {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER
        {
            endpoint->Stop();
        };

        TVector<NMonitoring::TDynamicCountersPtr> modeCounters;
        for (const auto& mode: modes) {
            auto mountCounters =
                counters->FindSubgroup("mount_mode", mode.MountLabel);
            UNIT_ASSERT(mountCounters);
            auto accessCounters =
                mountCounters->FindSubgroup("access_mode", mode.AccessLabel);
            UNIT_ASSERT(accessCounters);
            auto requestCounters =
                accessCounters->FindSubgroup("request", "StartEndpoint");
            UNIT_ASSERT(requestCounters);
            modeCounters.push_back(std::move(requestCounters));
        }

        auto totalCounters = counters->FindSubgroup("request", "StartEndpoint");
        UNIT_ASSERT(totalCounters);

        TVector<TFuture<NProto::TStartEndpointResponse>> futures;
        for (size_t i = 0; i < requestCount; ++i) {
            const auto& mode = modes[i / 2];
            auto request = std::make_shared<NProto::TStartEndpointRequest>();
            request->MutableHeaders()->SetRequestId(i + 1);
            request->SetVolumeMountMode(mode.MountMode);
            request->SetVolumeAccessMode(mode.AccessMode);

            futures.push_back(endpoint->StartEndpoint(
                MakeIntrusive<TCallContext>(),
                std::move(request)));
            receivedPromises[i].GetFuture().GetValue(TDuration::Seconds(5));

            for (size_t j = 0; j < modes.size(); ++j) {
                const ui64 expectedInProgress =
                    j < i / 2 ? 2 : (j == i / 2 ? i % 2 + 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    expectedInProgress,
                    modeCounters[j]->GetCounter("InProgress")->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    modeCounters[j]->GetCounter("Count")->Val());
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    modeCounters[j]->GetCounter("Errors")->Val());
            }
            UNIT_ASSERT_VALUES_EQUAL(
                i + 1,
                totalCounters->GetCounter("InProgress")->Val());
        }

        TVector<ui32> collected(requestCount, 0);
        server->CollectRequests(
            [&](TCallContext& callContext,
                const TMetricRequest& metricRequest,
                TRequestTime)
            {
                UNIT_ASSERT_EQUAL(
                    EBlockStoreRequest::StartEndpoint,
                    metricRequest.RequestType);
                const auto index = callContext.RequestId - 1;
                UNIT_ASSERT(index < requestCount);
                const auto& mode = modes[index / 2];
                UNIT_ASSERT_EQUAL(mode.AccessMode, metricRequest.AccessMode);
                UNIT_ASSERT_EQUAL(mode.MountMode, metricRequest.MountMode);
                ++collected[index];
            });
        for (const auto count: collected) {
            UNIT_ASSERT_VALUES_EQUAL(1, count);
        }

        for (size_t i = 0; i < requestCount; ++i) {
            NProto::TStartEndpointResponse response;
            if (i % 2) {
                response.MutableError()->SetCode(E_FAIL);
            }
            responsePromises[i].SetValue(std::move(response));
            UNIT_ASSERT_VALUES_EQUAL(
                i % 2 ? E_FAIL : S_OK,
                futures[i]
                    .GetValue(TDuration::Seconds(5))
                    .GetError()
                    .GetCode());
        }

        // Drain gRPC completion events before checking completed counters.
        server->Stop();

        for (const auto& requestCounters: modeCounters) {
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                requestCounters->GetCounter("InProgress")->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                requestCounters->GetCounter("Count")->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                requestCounters->GetCounter("Errors")->Val());
        }
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            totalCounters->GetCounter("InProgress")->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            modes.size(),
            totalCounters->GetCounter("Count")->Val());
        UNIT_ASSERT_VALUES_EQUAL(
            modes.size(),
            totalCounters->GetCounter("Errors")->Val());
    }

    Y_UNIT_TEST(ShouldMarkLowPriorityReadsInMetricRequests)
    {
        const TVector<bool> useLowPriorityBlobStorageIO = {true, false};
        const size_t requestCount = useLowPriorityBlobStorageIO.size();

        TVector<TPromise<void>> receivedPromises;
        TVector<TPromise<NProto::TReadBlocksResponse>> responsePromises;
        for (size_t i = 0; i < requestCount; ++i) {
            receivedPromises.push_back(NewPromise<void>());
            responsePromises.push_back(
                NewPromise<NProto::TReadBlocksResponse>());
        }

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler =
            [&](std::shared_ptr<NProto::TReadBlocksRequest> request)
        {
            const auto index = request->GetHeaders().GetRequestId() - 1;
            receivedPromises.at(index).SetValue();
            return responsePromises.at(index).GetFuture();
        };

        TPortManager portManager;
        const ui16 port = portManager.GetPort(9001);
        const ui16 dataPort = portManager.GetPort(9002);

        TTestFactory testFactory;
        auto server = testFactory.CreateServerBuilder()
                          .SetPort(port)
                          .SetDataPort(dataPort)
                          .BuildServer(service);
        auto client = testFactory.CreateClientBuilder()
                          .SetPort(port)
                          .SetDataPort(dataPort)
                          .BuildClient();

        server->Start();
        client->Start();
        Y_DEFER
        {
            client->Stop();
            server->Stop();
        };

        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER
        {
            endpoint->Stop();
        };

        TVector<TFuture<NProto::TReadBlocksResponse>> futures;
        for (size_t i = 0; i < requestCount; ++i) {
            auto request = std::make_shared<NProto::TReadBlocksRequest>();
            request->MutableHeaders()->SetRequestId(i + 1);
            request->MutableHeaders()->SetUseLowPriorityBlobStorageIO(
                useLowPriorityBlobStorageIO[i]);

            futures.push_back(endpoint->ReadBlocks(
                MakeIntrusive<TCallContext>(),
                std::move(request)));
            receivedPromises[i].GetFuture().GetValue(TDuration::Seconds(5));
        }

        TVector<ui32> collected(requestCount, 0);
        server->CollectRequests(
            [&](TCallContext& callContext,
                const TMetricRequest& metricRequest,
                TRequestTime)
            {
                UNIT_ASSERT_EQUAL(
                    EBlockStoreRequest::ReadBlocks,
                    metricRequest.RequestType);
                const auto index = callContext.RequestId - 1;
                UNIT_ASSERT(index < requestCount);
                UNIT_ASSERT_VALUES_EQUAL(
                    useLowPriorityBlobStorageIO[index],
                    metricRequest.LowPriorityBlobStorageIO);
                ++collected[index];
            });
        for (const auto count: collected) {
            UNIT_ASSERT_VALUES_EQUAL(1, count);
        }

        for (size_t i = 0; i < requestCount; ++i) {
            responsePromises[i].SetValue(NProto::TReadBlocksResponse());
            const auto& response = futures[i].GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
        }
    }

    Y_UNIT_TEST(ShouldRoundTripFollowerLinkUpdatesOverGrpc)
    {
        NProto::TUpdateLinkOnFollowerRequest record;
        record.SetDiskId("follower");
        record.SetLeaderDiskId("source");
        record.SetLeaderCellId("cell-a");
        record.SetFollowerCellId("cell-b");
        record.SetLinkUUID("test-link");
        auto* headers = record.MutableHeaders();
        headers->SetCellId("cell-b");
        headers->SetExactDiskIdMatch(true);
        headers->SetRequestId(123);
        auto error =
            MakeError(E_INVALID_STATE, "Follower rejected link removal");
        error.SetFlags(7);

        auto service = std::make_shared<TTestService>();
        service->UpdateLinkOnFollowerHandler = [record, error](auto request)
        {
            UNIT_ASSERT(
                request->GetAction() == NProto::LINK_ACTION_CREATE ||
                request->GetAction() == NProto::LINK_ACTION_DESTROY);
            auto expected = record;
            expected.SetAction(request->GetAction());
            expected.ClearHeaders();
            auto actual = *request;
            actual.ClearHeaders();
            UNIT_ASSERT_VALUES_EQUAL(
                expected.SerializeAsString(),
                actual.SerializeAsString());
            const auto& headers = request->GetHeaders();
            UNIT_ASSERT_VALUES_EQUAL("cell-b", headers.GetCellId());
            UNIT_ASSERT(headers.GetExactDiskIdMatch());
            UNIT_ASSERT_VALUES_EQUAL(123, headers.GetRequestId());
            UNIT_ASSERT_EQUAL(
                NProto::SOURCE_INSECURE_CONTROL_CHANNEL,
                headers.GetInternal().GetRequestSource());
            UNIT_ASSERT(!headers.GetInternal().GetPeer().empty());
            NProto::TUpdateLinkOnFollowerResponse response;
            if (request->GetAction() == NProto::LINK_ACTION_DESTROY) {
                *response.MutableError() = error;
            }
            return MakeFuture(std::move(response));
        };

        TPortManager portManager;
        const auto port = portManager.GetPort();
        const auto dataPort = portManager.GetPort();
        TTestFactory testFactory;
        auto server = testFactory.CreateServerBuilder()
                          .SetPort(port)
                          .SetDataPort(dataPort)
                          .SetCellId("cell-b")
                          .BuildServer(service);
        auto client = testFactory.CreateClientBuilder()
                          .SetPort(port)
                          .SetDataPort(dataPort)
                          .BuildClient();
        server->Start();
        client->Start();
        Y_DEFER
        {
            client->Stop();
            server->Stop();
        };
        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER
        {
            endpoint->Stop();
        };

        for (const auto action:
             {NProto::LINK_ACTION_CREATE, NProto::LINK_ACTION_DESTROY})
        {
            auto request =
                std::make_shared<NProto::TUpdateLinkOnFollowerRequest>(record);
            request->SetAction(action);
            auto future = endpoint->UpdateLinkOnFollower(
                MakeIntrusive<TCallContext>(ui64{123}),
                std::move(request));
            const auto& response = future.GetValue(TDuration::Seconds(5));
            const auto expected = action == NProto::LINK_ACTION_DESTROY
                                      ? error
                                      : NProto::TError();
            UNIT_ASSERT_VALUES_EQUAL(
                expected.SerializeAsString(),
                response.GetError().SerializeAsString());
        }
    }

    Y_UNIT_TEST(ShouldClassifyOnlyOriginalIoOverGrpc)
    {
        TPortManager portManager;
        const ui16 port = portManager.GetPort();
        const ui16 securePort = portManager.GetPort();
        TTestFactory factory;
        NProto::TLatencySliConfig proto;
        proto.SetEnabled(true);
        using TThreshold = NProto::TLatencySli;
        auto* media = proto.AddMedia();
        media->SetMediaKind(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
        for (const auto operation: {TThreshold::READ, TThreshold::WRITE}) {
            auto* thresholds = media->AddThresholds();
            thresholds->SetOperation(operation);
            auto* row = thresholds->AddRanges();
            row->SetStartBytes(1);
            row->SetEndBytes(8193);
            row->SetThresholdUs(10000000);
        }
        auto latencySli = std::make_shared<TLatencySliConfig>(std::move(proto));
        auto diagnostics = std::make_shared<TDiagnosticsConfig>();
        NProto::TServerAppConfig serverProto;
        serverProto.MutableServerConfig()->SetPort(port);
        serverProto.MutableServerConfig()->SetDataPort(0);
        serverProto.MutableServerConfig()->SetSecurePort(securePort);
        auto config = std::make_shared<TServerAppConfig>(serverProto);
        auto stats = CreateServerStats(
            config,
            diagnostics,
            latencySli,
            factory.Monitoring,
            factory.ProfileLog,
            factory.RequestStats,
            CreateVolumeStats(
                factory.Monitoring,
                diagnostics,
                latencySli,
                {},
                EVolumeStatsType::EServerStats,
                factory.Timer));
        NProto::TVolume volume;
        volume.SetDiskId("disk");
        volume.SetBlockSize(4096);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
        stats->MountVolume(volume, "client", "instance");

        // Observe the metric prepared by the real gRPC handler, then run the
        // real collector. Waiting for this callback avoids publication races.
        auto observed = std::make_shared<TTestServerStats>();
        observed->GetBlockSizeHandler =
            std::bind_front(&IServerStats::GetBlockSize, stats.get());
        observed->PrepareMetricRequestHandler =
            std::bind_front(&IServerStats::PrepareMetricRequest, stats.get());
        observed->RequestStartedHandler =
            std::bind_front(&IServerStats::RequestStarted, stats.get());
        observed->ResponseSentHandler =
            [&](TMetricRequest& metric, TCallContext& ctx)
        {
            if (metric.ForwardedRequest) {
                ctx.AddLatencyThrottleDelay(TDuration::MilliSeconds(5));
            }
            stats->ResponseSent(metric, ctx);
        };
        using TObservation = std::tuple<ui64, bool, bool, bool>;
        std::array<TPromise<TObservation>, 18> completed;
        std::atomic<size_t> completionIndex = 0;
        for (auto& promise: completed) {
            promise = NewPromise<TObservation>();
        }
        observed->RequestCompletedHandler = [&](
            TLog& log,
            TMetricRequest& metric,
            TCallContext& context,
            const NProto::TError& error)
        {
            stats->RequestCompleted(log, metric, context, error);
            const auto index = completionIndex.fetch_add(1);
            if (index < completed.size()) {
                completed[index].TrySetValue(
                    {context.RequestId,
                     metric.ForwardedRequest,
                     metric.CellRequest,
                     context.IsLatencyTimingEnabled()});
            }
        };

        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler = [](const auto& request) {
            NProto::TReadBlocksResponse response;
            if (request->GetHeaders().GetRetryNumber()) {
                *response.MutableError() = MakeError(E_REJECTED);
            } else {
                response.MutableBlocks()->AddBuffers(TString(4096, 'x'));
            }
            return MakeFuture(std::move(response));
        };
        service->WriteBlocksHandler = [](const auto& request) {
            NProto::TWriteBlocksResponse response;
            if (request->GetHeaders().GetRetryNumber()) {
                *response.MutableError() = MakeError(E_REJECTED);
            }
            return MakeFuture(std::move(response));
        };
        const auto certs =
            TFsPath(ArcadiaSourceRoot()) / "cloud/blockstore/tests/certs";
        auto server = CreateServer(
            config,
            factory.Logging,
            observed,
            service,
            nullptr,
            {.CellId = "cell-1", .CellPeerNames = {"localhost"}},
            CreateStaticCertificateProvider(
                (certs / "server.crt").GetPath(),
                {{(certs / "server.key").GetPath(),
                  (certs / "server.crt").GetPath()}}));
        auto client =
            factory.CreateClientBuilder()
                .SetSecureEndpoint(securePort, "certs/server.crt", "test")
                .SetCertificate("certs/server.crt", "certs/server.key")
                .BuildEndpointFactory();
        auto ordinaryClient =
            factory.CreateClientBuilder()
                .SetSecureEndpoint(securePort, "certs/server.crt", "test")
                .BuildEndpointFactory();
        server->Start();
        client->Start();
        ordinaryClient->Start();
        Y_DEFER {
            ordinaryClient->Stop();
            client->Stop();
            server->Stop();
        };
        auto endpoint = client->CreateIOEndpoint("localhost", port, false);
        endpoint->Start();
        Y_DEFER { endpoint->Stop(); };
        auto secureEndpoint =
            client->CreateIOEndpoint("localhost", securePort, true);
        secureEndpoint->Start();
        Y_DEFER { secureEndpoint->Stop(); };
        auto ordinaryEndpoint =
            ordinaryClient->CreateIOEndpoint("localhost", securePort, true);
        ordinaryEndpoint->Start();
        Y_DEFER
        {
            ordinaryEndpoint->Stop();
        };
        for (size_t i = 0; i < completed.size(); ++i) {
            const bool forwarded = i < 4;
            const bool spoofedInternal = i == 12 || i == 13;
            const bool ordinaryTls = i >= 14;
            const bool requestTiming = (i < 8 || ordinaryTls) && i != 1;
            const bool failed = i % 4 >= 2 || spoofedInternal;
            auto io = i < 4 || (i >= 8 && i < 10) || spoofedInternal
                          ? secureEndpoint : endpoint;
            if (ordinaryTls) {
                io = ordinaryEndpoint;
            }
            auto prepare = [&](auto& request) {
                request.SetDiskId("disk");
                auto* headers = request.MutableHeaders();
                headers->SetClientId("client");
                headers->SetRequestId(i + 1);
                headers->SetRetryNumber(failed ? 1 : 0);
                if (i < 8 || spoofedInternal || ordinaryTls) {
                    headers->SetCellId("cell-1");
                }
                if (spoofedInternal) {
                    headers->MutableInternal()->SetRequestSource(
                        NProto::SOURCE_SECURE_CONTROL_CHANNEL);
                }
            };
            auto clientContext = MakeIntrusive<TCallContext>();
            if (requestTiming) {
                clientContext->EnableLatencyTiming();
            }
            if (i % 2) {
                auto request = std::make_shared<NProto::TWriteBlocksRequest>();
                prepare(*request);
                request->MutableBlocks()->AddBuffers(TString(4096, 'x'));
                const auto response = io->WriteBlocks(clientContext, request)
                                          .GetValue(TDuration::Seconds(5));
                UNIT_ASSERT_VALUES_EQUAL(failed, HasError(response));
            } else {
                auto request = std::make_shared<NProto::TReadBlocksRequest>();
                prepare(*request);
                request->SetBlocksCount(1);
                const auto response = io->ReadBlocks(clientContext, request)
                                          .GetValue(TDuration::Seconds(5));
                UNIT_ASSERT_VALUES_EQUAL(failed, HasError(response));
            }
            if (requestTiming) {
                const auto delay = clientContext->GetLatencyThrottleDelay();
                UNIT_ASSERT_VALUES_EQUAL(forwarded, delay.has_value());
                if (delay) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        TDuration::MilliSeconds(5),
                        *delay);
                }
            }
            const auto [requestId, forwardedFlag, cellFlag, serverTiming] =
                completed[i].GetFuture().GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(i + 1, requestId);
            UNIT_ASSERT_VALUES_EQUAL(forwarded, forwardedFlag);
            if (forwarded) {
                UNIT_ASSERT_VALUES_EQUAL(requestTiming, serverTiming);
            }
            UNIT_ASSERT(!cellFlag); // legacy error accounting stays enabled
        }
        UNIT_ASSERT_VALUES_EQUAL(completed.size(), completionIndex.load());

        stats->UpdateStats(false);
        auto group = factory.Monitoring->GetCounters()
            ->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "sli_volume")
            ->GetSubgroup("host", "cluster")
            ->GetSubgroup("volume", "disk")
            ->GetSubgroup("instance", "instance")
            ->GetSubgroup("cloud", "")
            ->GetSubgroup("folder", "")
            ->GetSubgroup("type", "network-ssd-nonreplicated");
        for (const auto* operation: {"ReadBlocks", "WriteBlocks"}) {
            auto counters = group->GetSubgroup("request", operation);
            UNIT_ASSERT_VALUES_EQUAL(
                3,
                counters->GetCounter("LatencyGoodOps", true)->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                3,
                counters->GetCounter("LatencyBadOps", true)->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                6,
                counters->GetCounter("LatencyTotalOps", true)->Val());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                counters->GetCounter("LatencyUnknownOps", true)->Val());
        }
    }

    Y_UNIT_TEST(ShouldReportFailedDeliveryAfterSuccessfulBackendCompletion)
    {
        TPortManager ports;
        const ui16 port = ports.GetPort();
        TTestFactory factory;
        auto completion = NewPromise<std::pair<ui32, bool>>();
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksHandler = [](const auto&)
        {
            NProto::TReadBlocksResponse response;
            response.MutableBlocks()->AddBuffers(TString(4096, 'x'));
            return MakeFuture(std::move(response));
        };
        auto stats = std::make_shared<TTestServerStats>();
        stats->RequestCompletedHandler =
            [completion](auto&, auto& metric, auto&, const auto& error) mutable
        {
            completion.TrySetValue(
                {error.GetCode(), metric.ResponseDeliveryUncertain});
        };
        NProto::TServerAppConfig proto;
        proto.MutableServerConfig()->SetPort(port);
        proto.MutableServerConfig()->SetDataPort(0);
        // The request fits this limit, but the successful backend response
        // exceeds it, making gRPC response delivery fail deterministically.
        proto.MutableServerConfig()->SetMaxMessageSize(1024);
        auto server = CreateServer(
            std::make_shared<TServerAppConfig>(proto),
            factory.Logging,
            stats,
            service,
            nullptr,
            {},
            nullptr);
        auto client = factory.CreateClientBuilder()
                          .SetPort(port)
                          .SetDataPort(0)
                          .BuildClient();
        server->Start();
        client->Start();
        Y_DEFER
        {
            client->Stop();
            server->Stop();
        };
        auto endpoint = client->CreateEndpoint();
        endpoint->Start();
        Y_DEFER
        {
            endpoint->Stop();
        };
        auto request = std::make_shared<NProto::TReadBlocksRequest>();
        request->SetBlocksCount(1);
        request->SetBlockSize(4096);
        auto result =
            endpoint->ReadBlocks(MakeIntrusive<TCallContext>(), request);
        UNIT_ASSERT_VALUES_EQUAL(
            E_GRPC_RESOURCE_EXHAUSTED,
            result.GetValue(TDuration::Seconds(5)).GetError().GetCode());
        const auto [backendError, deliveryUncertain] =
            completion.GetFuture().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, backendError);
        UNIT_ASSERT(deliveryUncertain);
    }
}

}   // namespace NCloud::NBlockStore::NServer
