#include "session_manager.h"

#include <cloud/blockstore/libs/cells/iface/cell_manager.h>
#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/client/session.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/dumpable.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/diagnostics/request_stats.h>
#include <cloud/blockstore/libs/diagnostics/server_stats_test.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/encryption/encryption_client.h>
#include <cloud/blockstore/libs/encryption/encryption_key.h>
#include <cloud/blockstore/libs/service/service_test.h>
#include <cloud/blockstore/libs/service/storage.h>
#include <cloud/blockstore/libs/service/storage_provider.h>
#include <cloud/blockstore/libs/storage/model/volume_label.h>

#include <cloud/storage/core/libs/common/media.h>
#include <cloud/storage/core/libs/common/scheduler_test.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/common/timer_test.h>
#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

#include <array>
#include <atomic>

namespace NCloud::NBlockStore::NServer {

using namespace NCells;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestDumpable
    : public IDumpable
{
    void Dump(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    };

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestCellConnection: public ICellConnection
{
    const IBlockStorePtr Service;
    const IStoragePtr Storage;

    TTestCellConnection(IBlockStorePtr service, IStoragePtr storage)
        : Service(std::move(service))
        , Storage(std::move(storage))
    {}

    TString GetHost() const override
    {
        return "cell-fqdn";
    }

    IBlockStorePtr GetService() override
    {
        return Service;
    }

    IStoragePtr GetStorage() override
    {
        return Storage;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestCellManager: public ICellManager
{
    using TCreateConnectionHandler =
        std::function<TResultOrError<ICellConnectionPtr>(const TString&)>;

    TCreateConnectionHandler CreateConnectionHandler;
    std::atomic<ui32> DirectedLookups = 0;
    std::function<TFuture<TVector<TCellDescribeResult>>(TString, TDuration)>
        SearchVolumeHandler;
    ICellConnectionObserverPtr LastObserver;
    const IBlockStorePtr LocalService;

    explicit TTestCellManager(IBlockStorePtr localService = nullptr)
        : ICellManager(nullptr)
        , LocalService(std::move(localService))
    {}

    TCellConnectionFuture CreateConnection(
        const TString& cellId,
        const TString& fqdn,
        ICellConnectionObserverPtr observer) override
    {
        Y_UNUSED(fqdn);
        LastObserver = std::move(observer);

        UNIT_ASSERT(CreateConnectionHandler);
        return MakeFuture(CreateConnectionHandler(cellId));
    }

    TDescribeVolumeFuture DescribeVolume(
        TCallContextPtr callContext,
        const TString& diskId,
        const NProto::THeaders& headers,
        const NProto::TClientConfig& clientConfig) override
    {
        Y_UNUSED(clientConfig);

        auto req = std::make_shared<NProto::TDescribeVolumeRequest>();
        req->MutableHeaders()->CopyFrom(headers);
        req->SetDiskId(diskId);

        return LocalService->DescribeVolume(
            std::move(callContext),
            std::move(req));
    }

    TDescribeVolumeFuture DescribeVolumeInCell(
        TCallContextPtr callContext,
        const TString& cellId,
        NProto::TDescribeVolumeRequest request) override
    {
        UNIT_ASSERT(cellId);
        ++DirectedLookups;
        request.MutableHeaders()->SetCellId(cellId);
        return LocalService->DescribeVolume(
            std::move(callContext),
            std::make_shared<NProto::TDescribeVolumeRequest>(
                std::move(request)));
    }

    std::shared_ptr<NCells::TCellInboundActivity> GetInboundActivity() override
    {
        return nullptr;
    }

    NCells::TCellsSnapshot GetSnapshot() override
    {
        return {};
    }

    NThreading::TFuture<TVector<NCells::TCellDescribeResult>> SearchVolume(
        TString diskId,
        TDuration timeout) override
    {
        if (SearchVolumeHandler) {
            return SearchVolumeHandler(std::move(diskId), timeout);
        }
        return NThreading::MakeFuture(TVector<NCells::TCellDescribeResult>());
    }

    NThreading::TFuture<NProto::TError> SwitchDataTransport(
        TString connectionId,
        NProto::ECellDataTransport transport) override
    {
        Y_UNUSED(connectionId);
        Y_UNUSED(transport);

        return NThreading::MakeFuture(MakeError(E_NOT_IMPLEMENTED));
    }

    void Start() override
    {}

    void Stop() override
    {}
};

////////////////////////////////////////////////////////////////////////////////

struct TBootstrap
{
    const ILoggingServicePtr Logging = CreateLoggingService("console");
    const TExecutorPtr Executor = TExecutor::Create("TestService");

    TBootstrap()
    {}

    ~TBootstrap()
    {
        Stop();
    }

    void Start()
    {
        if (Logging) {
            Logging->Start();
        }

        if (Executor) {
            Executor->Start();
        }
    }

    void Stop()
    {
        if (Executor) {
            Executor->Stop();
        }

        if (Logging) {
            Logging->Stop();
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TSessionManagerTest)
{
    void ServerStatsShouldMountVolumeWhenEndpointIsStarted(
        NProto::EClientIpcType ipcType)
    {
        TString socketPath = "testSocket";
        TString diskId = "testDiskId";
        ui32 serverStatsMountCounter = 0;

        auto scheduler = std::make_shared<TTestScheduler>();

        auto serverStats = std::make_shared<TTestServerStats>();
        serverStats->MountVolumeHandler = [&] (
                const NProto::TVolume& volume,
                const TString& clientId,
                const TString& instanceId)
            {
                Y_UNUSED(clientId);
                Y_UNUSED(instanceId);

                UNIT_ASSERT_VALUES_EQUAL(diskId, volume.GetDiskId());
                ++serverStatsMountCounter;
                return true;
            };
        serverStats->UnmountVolumeHandler = [&] (
                const TString& unmountDiskId,
                const TString& clientId)
            {
                Y_UNUSED(clientId);
                UNIT_ASSERT_VALUES_EQUAL(diskId, unmountDiskId);
            };

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                auto response = NProto::TDescribeVolumeResponse();
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                return MakeFuture(std::move(response));
            };
        service->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                NProto::TMountVolumeResponse response;
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetInactiveClientsTimeout(100);
                return MakeFuture(response);
            };
        service->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");

        auto encryptionClientFactory = CreateEncryptionClientFactory(
            logging,
            CreateDefaultEncryptionKeyProvider(),
            NProto::EZP_WRITE_ENCRYPTED_ZEROS);

        auto sessionManager = CreateSessionManager(
            CreateWallClockTimer(),
            scheduler,
            logging,
            CreateMonitoringServiceStub(),
            CreateRequestStatsStub(),
            CreateVolumeStatsStub(),
            serverStats,
            service,
            CreateCellManagerStub(service),
            CreateDefaultStorageProvider(service),
            encryptionClientFactory,
            executor,
            TSessionManagerOptions());

        executor->Start();
        Y_DEFER {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId("testClientId");
        request.SetIpcType(ipcType);

        {
            auto future = sessionManager->CreateSession(
                MakeIntrusive<TCallContext>(),
                request);

            auto sessionOrError = future.GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        }

        ui32 expectedCount = 1;
        UNIT_ASSERT_VALUES_EQUAL(expectedCount, serverStatsMountCounter);

        for (size_t i = 0; i < 10; ++i) {
            scheduler->RunAllScheduledTasks();
            ++expectedCount;
            UNIT_ASSERT_VALUES_EQUAL(expectedCount, serverStatsMountCounter);
        }

        {
            auto future = sessionManager->RemoveSession(
                MakeIntrusive<TCallContext>(),
                socketPath,
                request.GetHeaders());
            auto error = future.GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_C(!HasError(error), error);
        }

        for (size_t i = 0; i < 10; ++i) {
            scheduler->RunAllScheduledTasks();
            UNIT_ASSERT_VALUES_EQUAL(expectedCount, serverStatsMountCounter);
        }
    }

    Y_UNIT_TEST(ServerStatsShouldMountVolumeWhenEndpointIsStarted_grpc)
    {
        ServerStatsShouldMountVolumeWhenEndpointIsStarted(NProto::IPC_GRPC);
    }

    Y_UNIT_TEST(ServerStatsShouldMountVolumeWhenEndpointIsStarted_nbd)
    {
        ServerStatsShouldMountVolumeWhenEndpointIsStarted(NProto::IPC_NBD);
    }

    Y_UNIT_TEST(ServerStatsShouldMountVolumeWhenEndpointIsStarted_vhost)
    {
        ServerStatsShouldMountVolumeWhenEndpointIsStarted(NProto::IPC_VHOST);
    }

    void ShouldTransformFatalErrorsForTemporaryServer(bool temporaryServer)
    {
        TString socketPath = "testSocket";
        TString diskId = "testDiskId";

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                auto response = NProto::TDescribeVolumeResponse();
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                return MakeFuture(std::move(response));
            };
        service->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                NProto::TMountVolumeResponse response;
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetInactiveClientsTimeout(100);
                return MakeFuture(response);
            };
        service->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };
        service->ReadBlocksLocalHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksLocalRequest> request) {
                Y_UNUSED(request);

                return MakeFuture<NProto::TReadBlocksLocalResponse>(
                    TErrorResponse(E_ARGUMENT, "Test fatal error"));
            };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");

        TSessionManagerOptions options;
        options.TemporaryServer = temporaryServer;
        options.DisableDurableClient = true;

        auto encryptionClientFactory = CreateEncryptionClientFactory(
            logging,
            CreateDefaultEncryptionKeyProvider(),
            NProto::EZP_WRITE_ENCRYPTED_ZEROS);

        auto sessionManager = CreateSessionManager(
            CreateWallClockTimer(),
            CreateSchedulerStub(),
            logging,
            CreateMonitoringServiceStub(),
            CreateRequestStatsStub(),
            CreateVolumeStatsStub(),
            CreateServerStatsStub(),
            service,
            CreateCellManagerStub(service),
            CreateDefaultStorageProvider(service),
            encryptionClientFactory,
            executor,
            options);

        executor->Start();
        Y_DEFER {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId("testClientId");

        auto future = sessionManager->CreateSession(
            MakeIntrusive<TCallContext>(),
            request);

        auto sessionOrError = future.GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        auto session = sessionOrError.GetResult().Session;

        {
            auto future = session->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TReadBlocksLocalRequest>());

            auto response = future.GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_VALUES_EQUAL_C(
                temporaryServer ? E_REJECTED : E_ARGUMENT,
                response.GetError().GetCode(),
                response.GetError().GetMessage());
        }
    }

    Y_UNIT_TEST(ShouldTransformFatalErrorsForTemporaryServer)
    {
        ShouldTransformFatalErrorsForTemporaryServer(true);
    }

    Y_UNIT_TEST(ShouldNotTransformFatalErrorsForNotTemporaryServer)
    {
        ShouldTransformFatalErrorsForTemporaryServer(false);
    }

    void ShouldDisableClientThrottler(bool disableClientThrottler)
    {
        TString socketPath = "testSocket";
        TString diskId = "testDiskId";
        TString clientId = "testClientId";
        TString folderId = "testFolderId";
        TString cloudId = "testCloudId";

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&](std::shared_ptr<NProto::TDescribeVolumeRequest> request)
        {
            auto response = NProto::TDescribeVolumeResponse();
            response.MutableVolume()->SetDiskId(request->GetDiskId());
            return MakeFuture(std::move(response));
        };
        service->MountVolumeHandler =
            [&](std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            NProto::TMountVolumeResponse response;
            response.MutableVolume()->SetDiskId(request->GetDiskId());
            response.MutableVolume()->SetFolderId(folderId);
            response.MutableVolume()->SetCloudId(cloudId);
            response.SetInactiveClientsTimeout(100);
            return MakeFuture(response);
        };
        service->UnmountVolumeHandler =
            [&](std::shared_ptr<NProto::TUnmountVolumeRequest> request)
        {
            Y_UNUSED(request);
            return MakeFuture(NProto::TUnmountVolumeResponse());
        };
        service->ReadBlocksLocalHandler =
            [&] (std::shared_ptr<NProto::TReadBlocksLocalRequest> request) {
                Y_UNUSED(request);
                return MakeFuture<NProto::TReadBlocksLocalResponse>();
            };

        auto monitoring = CreateMonitoringServiceStub();
        auto timer = CreateCpuCycleTimer();
        auto volumeStats = CreateVolumeStats(
            monitoring,
            {},
            EVolumeStatsType::EServerStats,
            timer);

        auto serverStats = CreateServerStats(
            std::make_shared<TTestDumpable>(),
            std::make_shared<TDiagnosticsConfig>(),
            monitoring,
            CreateProfileLogStub(),
            CreateRequestStatsStub(),
            volumeStats);

        auto scheduler = CreateScheduler(timer);
        scheduler->Start();
        Y_DEFER
        {
            scheduler->Stop();
        };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");
        auto encryptionClientFactory = CreateEncryptionClientFactory(
            logging,
            CreateDefaultEncryptionKeyProvider(),
            NProto::EZP_WRITE_ENCRYPTED_ZEROS);

        TSessionManagerOptions options;
        options.DisableClientThrottler = disableClientThrottler;
        options.DisableDurableClient = true;
        auto sessionManager = CreateSessionManager(
            timer,
            scheduler,
            logging,
            monitoring,
            CreateRequestStatsStub(),
            volumeStats,
            serverStats,
            service,
            CreateCellManagerStub(service),
            CreateDefaultStorageProvider(service),
            encryptionClientFactory,
            executor,
            options);

        executor->Start();
        Y_DEFER
        {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId(clientId);

        // Set client profile to something that would normally trigger
        // throttling
        auto* clientProfile = request.MutableClientProfile();
        clientProfile->SetCpuUnitCount(1);

        auto* perfProfile =
            request.MutableClientPerformanceProfile()->MutableHDDProfile();
        perfProfile->SetMaxReadIops(1);
        perfProfile->SetMaxWriteIops(1);
        perfProfile->SetMaxReadBandwidth(100_MB);
        perfProfile->SetMaxWriteBandwidth(100_MB);

        auto future = sessionManager->CreateSession(
            MakeIntrusive<TCallContext>(),
            request);

        const auto& sessionOrError = future.GetValue(TDuration::Max());
        UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        auto session = sessionOrError.GetResult().Session;

        TVector<TFuture<NProto::TReadBlocksLocalResponse>> futures;
        for (int i = 0; i < 3; i++) {
            auto readRequest =
                std::make_shared<NProto::TReadBlocksLocalRequest>();
            readRequest->SetDiskId(diskId);
            readRequest->SetBlocksCount(1);
            readRequest->SetStartIndex(i * 100);
            *readRequest->MutableHeaders()->MutableClientId() = clientId;
            futures.push_back(session->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::move(readRequest)));
        }
        WaitAll(futures).Wait();

        auto counters = monitoring->GetCounters();
        auto diskCounters = counters->GetSubgroup("counters", "blockstore")
                                ->GetSubgroup("component", "server_volume")
                                ->GetSubgroup("host", "cluster")
                                ->GetSubgroup("volume", diskId)
                                ->GetSubgroup("instance", clientId)
                                ->GetSubgroup("cloud", cloudId)
                                ->GetSubgroup("folder", folderId)
                                ->GetSubgroup(
                                    "type",
                                    MediaKindToString(
                                        NProto::STORAGE_MEDIA_DEFAULT));

        auto postponedCount = diskCounters->GetSubgroup("request", "ReadBlocks")
                                 ->FindCounter("PostponedCount")
                                 ->Val();
        if (disableClientThrottler) {
            UNIT_ASSERT_VALUES_EQUAL(0, postponedCount);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(2, postponedCount);
        }
    }

    Y_UNIT_TEST(ShouldNotThrottleWhenDisableClientThrottlerIsTrue)
    {
        ShouldDisableClientThrottler(true);
    }

    Y_UNIT_TEST(ShouldThrottleWhenDisableClientThrottlerIsFalse)
    {
        ShouldDisableClientThrottler(false);
    }

    Y_UNIT_TEST(ShouldSwitchSessionByMountResponseWithPrincipalDiskId)
    {
        TString socketPath = "testSocket";
        TString diskId = "testDiskId";

        // Switch from testDiskId to testDiskId-copy.
        std::atomic<bool> switchToSecondary = true;

        auto timer = CreateCpuCycleTimer();
        auto scheduler = CreateScheduler(timer);
        scheduler->Start();

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                auto response = NProto::TDescribeVolumeResponse();
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                return MakeFuture(std::move(response));
            };
        // Setting up the handler for the mount request, which will add the
        // PrincipalDiskId when mounting testDiskId, which will lead to switch
        // session.
        service->MountVolumeHandler =
            [&](std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            NProto::TMountVolumeResponse response;
            response.MutableVolume()->SetDiskId(request->GetDiskId());

            if (switchToSecondary) {
                if (request->GetDiskId() == diskId) {
                    // when mounting testDiskId, set PrincipalDiskId to
                    // testDiskId-copy, which will lead to switch session to
                    // testDiskId-copy.
                    response.MutableVolume()->SetPrincipalDiskId(
                        NStorage::GetNextDiskId(diskId));
                }
            } else {
                if (request->GetDiskId() == NStorage::GetNextDiskId(diskId)) {
                    // when mounting testDiskId-copy, set PrincipalDiskId back
                    // to testDiskId, which will lead to switch session back to
                    // testDiskId.
                    response.MutableVolume()->SetPrincipalDiskId(diskId);
                }
            }

            response.SetInactiveClientsTimeout(100);
            return MakeFuture(response);
        };
        service->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };

        // Setting up the handler to respond E_REJECTED if the request handled
        // by testDiskId and S_OK if the request handled by disk testDiskId-copy
        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
            -> TFuture<NProto::TReadBlocksLocalResponse>
        {
            if (request->GetDiskId() == diskId) {
                return MakeFuture<NProto::TReadBlocksLocalResponse>(
                    TErrorResponse(E_REJECTED));
            }
            if (request->GetDiskId() == NStorage::GetNextDiskId(diskId)) {
                return MakeFuture<NProto::TReadBlocksLocalResponse>(
                    TErrorResponse(S_OK));
            }
            return MakeFuture<NProto::TReadBlocksLocalResponse>(
                TErrorResponse(E_ARGUMENT, "Unexpected disk id"));
        };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");
        auto encryptionClientFactory = CreateEncryptionClientFactory(
            logging,
            CreateDefaultEncryptionKeyProvider(),
            NProto::EZP_WRITE_ENCRYPTED_ZEROS);

        auto sessionManager = CreateSessionManager(
            CreateWallClockTimer(),
            scheduler,
            logging,
            CreateMonitoringServiceStub(),
            CreateRequestStatsStub(),
            CreateVolumeStatsStub(),
            CreateServerStatsStub(),
            service,
            CreateCellManagerStub(service),
            CreateDefaultStorageProvider(service),
            encryptionClientFactory,
            executor,
            TSessionManagerOptions());


        executor->Start();
        Y_DEFER {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId("testClientId");
        request.SetIpcType(NProto::IPC_VHOST);

        // Create session to testDiskId
        NClient::ISessionPtr session;
        {
            auto future = sessionManager->CreateSession(
                MakeIntrusive<TCallContext>(),
                request);

            auto sessionOrError = future.GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
            auto sessionInfo = sessionOrError.ExtractResult();
            session = sessionInfo.Session;
        }

        // Switch from testDiskId to testDiskId-copy.

        {
            // Make sure that the read response processed by testDiskId-copy
            // that responds with S_OK.
            auto future = session->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TReadBlocksLocalRequest>());
            auto response = future.GetValue(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }

        // Switch from testDiskId-copy to testDiskId.
        switchToSecondary = false;

        // Setting up the handler to respond E_REJECTED if the request handled
        // by testDiskId and S_OK if the request handled by disk testDiskId-copy
        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
            -> TFuture<NProto::TReadBlocksLocalResponse>
        {
            if (request->GetDiskId() == diskId) {
                return MakeFuture<NProto::TReadBlocksLocalResponse>(
                    TErrorResponse(S_OK));
            }
            if (request->GetDiskId() == NStorage::GetNextDiskId(diskId)) {
                return MakeFuture<NProto::TReadBlocksLocalResponse>(
                    TErrorResponse(E_REJECTED));
            }
            return MakeFuture<NProto::TReadBlocksLocalResponse>(
                TErrorResponse(E_ARGUMENT, "Unexpected disk id"));
        };

        {
            // Make sure that the read response processed by testDiskId-copy
            // that responds with S_OK.
            auto future = session->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::make_shared<NProto::TReadBlocksLocalRequest>());
            auto response = future.GetValue(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response.GetError().GetCode(),
                FormatError(response.GetError()));
        }

        // Wait for session switcher complete and resources to be released.
        Sleep(TDuration::Seconds(1));

        scheduler->Stop();
    }

    void ShouldForceRemoteMountModeForCellEndpoints(bool temporaryServer)
    {
        TString socketPath = "testSocket";
        TString diskId = "testDiskId";
        TString cellId = "testCellId";

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                auto response = NProto::TDescribeVolumeResponse();
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetCellId(cellId);
                return MakeFuture(std::move(response));
            };

        TVector<NProto::EVolumeMountMode> mountModes;
        TVector<bool> forceRemoteBindings;

        auto cellService = std::make_shared<TTestService>();
        cellService->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                mountModes.push_back(request->GetVolumeMountMode());
                forceRemoteBindings.push_back(
                    request->GetForceRemoteBinding());

                NProto::TMountVolumeResponse response;
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetInactiveClientsTimeout(100);
                return MakeFuture(response);
            };
        cellService->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };

        auto cellManager = std::make_shared<TTestCellManager>(service);
        cellManager->CreateConnectionHandler =
            [&] (const TString& requestedCellId)
                -> TResultOrError<ICellConnectionPtr>
            {
                UNIT_ASSERT_VALUES_EQUAL(cellId, requestedCellId);
                return ICellConnectionPtr(std::make_shared<TTestCellConnection>(
                    cellService,
                    CreateStorageStub()));
            };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");

        TSessionManagerOptions options;
        options.TemporaryServer = temporaryServer;
        options.DisableDurableClient = true;

        auto encryptionClientFactory = CreateEncryptionClientFactory(
            logging,
            CreateDefaultEncryptionKeyProvider(),
            NProto::EZP_WRITE_ENCRYPTED_ZEROS);

        auto sessionManager = CreateSessionManager(
            CreateWallClockTimer(),
            CreateSchedulerStub(),
            logging,
            CreateMonitoringServiceStub(),
            CreateRequestStatsStub(),
            CreateVolumeStatsStub(),
            CreateServerStatsStub(),
            service,
            cellManager,
            CreateDefaultStorageProvider(service),
            encryptionClientFactory,
            executor,
            options);

        executor->Start();
        Y_DEFER {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId("testClientId");
        request.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

        auto expectedMountMode = temporaryServer
            ? NProto::VOLUME_MOUNT_REMOTE
            : NProto::VOLUME_MOUNT_LOCAL;

        {
            auto future = sessionManager->CreateSession(
                MakeIntrusive<TCallContext>(),
                request);

            auto sessionOrError = future.GetValueSync();
            UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        }

        UNIT_ASSERT_VALUES_EQUAL(1, mountModes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(expectedMountMode),
            static_cast<int>(mountModes.back()));
        UNIT_ASSERT_VALUES_EQUAL(1, forceRemoteBindings.size());
        UNIT_ASSERT(forceRemoteBindings.back());

        {
            auto future = sessionManager->AlterSession(
                MakeIntrusive<TCallContext>(),
                socketPath,
                NProto::VOLUME_ACCESS_READ_WRITE,
                NProto::VOLUME_MOUNT_LOCAL,
                1,
                request.GetHeaders());

            auto error = future.GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);
        }

        UNIT_ASSERT_VALUES_EQUAL(2, mountModes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(expectedMountMode),
            static_cast<int>(mountModes.back()));
        UNIT_ASSERT_VALUES_EQUAL(2, forceRemoteBindings.size());
        UNIT_ASSERT(forceRemoteBindings.back());
    }

    Y_UNIT_TEST(ShouldForceRemoteMountModeForCellEndpointsWhenTemporaryServer)
    {
        ShouldForceRemoteMountModeForCellEndpoints(true);
    }

    Y_UNIT_TEST(ShouldNotForceRemoteMountModeForCellEndpointsWhenNotTemporaryServer)
    {
        ShouldForceRemoteMountModeForCellEndpoints(false);
    }

    Y_UNIT_TEST(ShouldReportServingCellHostOfCellEndpoint)
    {
        const TString socketPath = "testSocket";
        const TString diskId = "testDiskId";
        const TString cellId = "testCellId";
        const TString clientId = "testClientId";
        const TString instanceId = "testInstanceId";

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                auto response = NProto::TDescribeVolumeResponse();
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetCellId(cellId);
                return MakeFuture(std::move(response));
            };

        auto cellService = std::make_shared<TTestService>();
        cellService->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                NProto::TMountVolumeResponse response;
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetInactiveClientsTimeout(100);
                return MakeFuture(response);
            };
        cellService->UnmountVolumeHandler =
            [&] (std::shared_ptr<NProto::TUnmountVolumeRequest> request) {
                Y_UNUSED(request);
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };

        auto cellManager = std::make_shared<TTestCellManager>(service);
        cellManager->CreateConnectionHandler =
            [&] (const TString& requestedCellId)
                -> TResultOrError<ICellConnectionPtr>
            {
                Y_UNUSED(requestedCellId);
                UNIT_ASSERT(cellManager->LastObserver);
                // a connection reports its host as soon as it connects - before
                // the volume is mounted
                cellManager->LastObserver->OnServingHostChanged("host-1");
                return ICellConnectionPtr(std::make_shared<TTestCellConnection>(
                    cellService,
                    CreateStorageStub()));
            };

        auto monitoring = CreateMonitoringServiceStub();
        auto volumeStats = CreateVolumeStats(
            monitoring,
            {},
            EVolumeStatsType::EServerStats,
            CreateWallClockTimer());

        // the server stats stub registers nothing - register the volume the way
        // a real mount would
        NProto::TVolume volume;
        volume.SetDiskId(diskId);
        volume.SetCloudId("cloud");
        volume.SetFolderId("folder");
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD);
        volumeStats->MountVolume(volume, clientId, instanceId);

        auto cellMount = [&] (const TString& fqdn) -> i64 {
            auto cell = monitoring->GetCounters()
                ->GetSubgroup("counters", "blockstore")
                ->GetSubgroup("component", "server_volume")
                ->GetSubgroup("host", "cluster")
                ->GetSubgroup("volume", diskId)
                ->GetSubgroup("instance", instanceId)
                ->GetSubgroup("cloud", "cloud")
                ->GetSubgroup("folder", "folder")
                ->GetSubgroup("type", "ssd")
                ->FindSubgroup("cell", cellId);
            auto host = cell ? cell->FindSubgroup("cell_host", fqdn) : nullptr;
            auto counter = host ? host->FindCounter("CellMount") : nullptr;
            return counter ? counter->Val() : 0;
        };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");

        TSessionManagerOptions options;
        options.DisableDurableClient = true;

        auto encryptionClientFactory = CreateEncryptionClientFactory(
            logging,
            CreateDefaultEncryptionKeyProvider(),
            NProto::EZP_WRITE_ENCRYPTED_ZEROS);

        auto sessionManager = CreateSessionManager(
            CreateWallClockTimer(),
            CreateSchedulerStub(),
            logging,
            CreateMonitoringServiceStub(),
            CreateRequestStatsStub(),
            volumeStats,
            CreateServerStatsStub(),
            service,
            cellManager,
            CreateDefaultStorageProvider(service),
            encryptionClientFactory,
            executor,
            options);

        executor->Start();
        Y_DEFER {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId(clientId);
        request.SetInstanceId(instanceId);

        {
            auto future = sessionManager->CreateSession(
                MakeIntrusive<TCallContext>(),
                request);

            auto sessionOrError = future.GetValueSync();
            UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        }

        // the host reported before the mount shows up once mounted
        UNIT_ASSERT_VALUES_EQUAL(1, cellMount("host-1"));

        cellManager->LastObserver->OnServingHostChanged("host-2");
        UNIT_ASSERT_VALUES_EQUAL(0, cellMount("host-1"));
        UNIT_ASSERT_VALUES_EQUAL(1, cellMount("host-2"));

        {
            auto future = sessionManager->RemoveSession(
                MakeIntrusive<TCallContext>(),
                socketPath,
                request.GetHeaders());

            auto error = future.GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);
        }

        UNIT_ASSERT_VALUES_EQUAL(0, cellMount("host-2"));

        {
            auto future = sessionManager->CreateSession(
                MakeIntrusive<TCallContext>(),
                request);

            auto sessionOrError = future.GetValueSync();
            UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        }
        UNIT_ASSERT_VALUES_EQUAL(1, cellMount("host-1"));
    }

    Y_UNIT_TEST(ShouldReportServingCellHostAgainAfterTrimAndRemount)
    {
        const TString socketPath = "testSocket";
        const TString diskId = "testDiskId";
        const TString cellId = "testCellId";
        const TString clientId = "testClientId";
        const TString instanceId = "testInstanceId";

        auto service = std::make_shared<TTestService>();
        service->DescribeVolumeHandler =
            [&] (std::shared_ptr<NProto::TDescribeVolumeRequest> request) {
                auto response = NProto::TDescribeVolumeResponse();
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetCellId(cellId);
                return MakeFuture(std::move(response));
            };

        auto cellService = std::make_shared<TTestService>();
        cellService->MountVolumeHandler =
            [&] (std::shared_ptr<NProto::TMountVolumeRequest> request) {
                NProto::TMountVolumeResponse response;
                response.MutableVolume()->SetDiskId(request->GetDiskId());
                response.SetInactiveClientsTimeout(100);
                return MakeFuture(response);
            };

        auto cellManager = std::make_shared<TTestCellManager>(service);
        cellManager->CreateConnectionHandler =
            [&] (const TString& requestedCellId)
                -> TResultOrError<ICellConnectionPtr>
            {
                Y_UNUSED(requestedCellId);
                cellManager->LastObserver->OnServingHostChanged("host-1");
                return ICellConnectionPtr(std::make_shared<TTestCellConnection>(
                    cellService,
                    CreateStorageStub()));
            };

        // durable pinning is off by default, so the instance can be trimmed
        auto timer = std::make_shared<TTestTimer>();
        auto monitoring = CreateMonitoringServiceStub();
        auto volumeStats = CreateVolumeStats(
            monitoring,
            TDuration::Seconds(1),
            EVolumeStatsType::EServerStats,
            timer);

        // the server stats stub registers nothing - register the volume the way
        // a real mount would
        NProto::TVolume volume;
        volume.SetDiskId(diskId);
        volume.SetCloudId("cloud");
        volume.SetFolderId("folder");
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD);
        volumeStats->MountVolume(volume, clientId, instanceId);

        auto cellMount = [&] () -> i64 {
            auto cell = monitoring->GetCounters()
                ->GetSubgroup("counters", "blockstore")
                ->GetSubgroup("component", "server_volume")
                ->GetSubgroup("host", "cluster")
                ->GetSubgroup("volume", diskId)
                ->GetSubgroup("instance", instanceId)
                ->GetSubgroup("cloud", "cloud")
                ->GetSubgroup("folder", "folder")
                ->GetSubgroup("type", "ssd")
                ->FindSubgroup("cell", cellId);
            auto host = cell ? cell->FindSubgroup("cell_host", "host-1")
                             : nullptr;
            auto counter = host ? host->FindCounter("CellMount") : nullptr;
            return counter ? counter->Val() : 0;
        };

        auto executor = TExecutor::Create("TestService");
        auto logging = CreateLoggingService("console");

        TSessionManagerOptions options;
        options.DisableDurableClient = true;

        auto sessionManager = CreateSessionManager(
            CreateWallClockTimer(),
            CreateSchedulerStub(),
            logging,
            CreateMonitoringServiceStub(),
            CreateRequestStatsStub(),
            volumeStats,
            CreateServerStatsStub(),
            service,
            cellManager,
            CreateDefaultStorageProvider(service),
            CreateEncryptionClientFactory(
                logging,
                CreateDefaultEncryptionKeyProvider(),
                NProto::EZP_WRITE_ENCRYPTED_ZEROS),
            executor,
            options);

        executor->Start();
        Y_DEFER {
            executor->Stop();
        };

        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(socketPath);
        request.SetDiskId(diskId);
        request.SetClientId(clientId);
        request.SetInstanceId(instanceId);

        auto sessionOrError = sessionManager->CreateSession(
            MakeIntrusive<TCallContext>(),
            request).GetValueSync();
        UNIT_ASSERT_C(!HasError(sessionOrError), sessionOrError.GetError());
        auto session = sessionOrError.GetResult().Session;
        UNIT_ASSERT_VALUES_EQUAL(1, cellMount());

        // no remount for longer than the timeout: the instance goes
        timer->AdvanceTime(TDuration::Seconds(2));
        volumeStats->TrimVolumes();
        UNIT_ASSERT_VALUES_EQUAL(0, cellMount());

        // the next mount builds it again, and the unchanged host comes back
        volumeStats->MountVolume(volume, clientId, instanceId);
        auto response = session->MountVolume().GetValueSync();
        UNIT_ASSERT_C(!HasError(response), response.GetError());
        UNIT_ASSERT_VALUES_EQUAL(1, cellMount());
    }

    ////////////////////////////////////////////////////////////////////////////
    // Cell A hosts the endpoint. The same disk id moves from B to C.

    struct TCellEndpointFixture
    {
        TBootstrap Bootstrap;
        std::shared_ptr<TTestScheduler> Scheduler =
            std::make_shared<TTestScheduler>();
        std::shared_ptr<TTestService> Discovery =
            std::make_shared<TTestService>();
        std::shared_ptr<TTestService> Source = std::make_shared<TTestService>();
        std::shared_ptr<TTestService> Target = std::make_shared<TTestService>();
        std::shared_ptr<TTestCellManager> Cells =
            std::make_shared<TTestCellManager>(Discovery);
        ISessionManagerPtr Manager;
        NClient::ISessionPtr Session;
        NProto::TStartEndpointRequest Request;
        std::atomic_bool Handover = false;
        TPromise<void> SourceStopped = NewPromise<void>();
        std::atomic<ui32> TargetMounts = 0;
        std::atomic<ui32> SourceReads = 0;
        std::atomic<ui32> TargetReads = 0;
        TString SourceDisk = "disk";
        TString Buffer = TString::Uninitialized(4096);

        NProto::TVolume Volume(const TString& diskId) const
        {
            NProto::TVolume volume;
            volume.SetDiskId(diskId);
            volume.SetBlockSize(4096);
            volume.SetBlocksCount(16);
            volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD);
            return volume;
        }

        NProto::TMountVolumeResponse Mounted(
            const TString& diskId,
            const TString& sessionId) const
        {
            NProto::TMountVolumeResponse response;
            *response.MutableVolume() = Volume(diskId);
            response.SetSessionId(sessionId);
            response.SetInactiveClientsTimeout(100);
            return response;
        }

        TCellEndpointFixture()
        {
            Discovery->DescribeVolumeHandler = [this](auto request)
            {
                NProto::TDescribeVolumeResponse response;
                const auto& cell = request->GetHeaders().GetCellId();
                const bool target = cell == "cell-c";
                *response.MutableVolume() =
                    Volume(target ? "disk" : SourceDisk);
                if (target) {
                    response.MutableVolume()->SetProjectId("target");
                    UNIT_ASSERT(request->GetHeaders().GetExactDiskIdMatch());
                }
                response.SetCellId(target ? "cell-c" : "cell-b");
                return MakeFuture(std::move(response));
            };
            Source->MountVolumeHandler = [this](auto request)
            {
                UNIT_ASSERT_VALUES_EQUAL(SourceDisk, request->GetDiskId());
                auto response = Mounted(SourceDisk, "source-session");
                if (Handover) {
                    auto* volume = response.MutableVolume();
                    volume->SetPrincipalDiskId("disk");
                    volume->SetPrincipalCellId("cell-c");
                }
                return MakeFuture(std::move(response));
            };
            Target->MountVolumeHandler = [this](auto request)
            {
                UNIT_ASSERT_VALUES_EQUAL("disk", request->GetDiskId());
                UNIT_ASSERT(request->GetHeaders().GetExactDiskIdMatch());
                ++TargetMounts;
                return MakeFuture(Mounted("disk", "target-session"));
            };
            Source->UnmountVolumeHandler = [this](auto request)
            {
                UNIT_ASSERT_VALUES_EQUAL(
                    "source-session",
                    request->GetSessionId());
                SourceStopped.TrySetValue();
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };
            Target->UnmountVolumeHandler = [](auto)
            {
                return MakeFuture(NProto::TUnmountVolumeResponse());
            };
            Source->ReadBlocksLocalHandler = [this](auto)
            {
                ++SourceReads;
                return MakeFuture(NProto::TReadBlocksLocalResponse());
            };
            Target->ReadBlocksLocalHandler = [this](auto request)
            {
                UNIT_ASSERT_VALUES_EQUAL("disk", request->GetDiskId());
                UNIT_ASSERT_VALUES_EQUAL(
                    "target-session",
                    request->GetSessionId());
                ++TargetReads;
                return MakeFuture(NProto::TReadBlocksLocalResponse());
            };
            Cells->CreateConnectionHandler =
                [this](const TString& cell)
                    -> TResultOrError<ICellConnectionPtr>
            {
                UNIT_ASSERT(cell == "cell-b" || cell == "cell-c");
                IBlockStorePtr service = cell == "cell-b" ? Source : Target;
                auto volume = Volume(cell == "cell-b" ? SourceDisk : "disk");
                auto storage = CreateDefaultStorageProvider(service)
                                   ->CreateStorage(
                                       volume,
                                       "client",
                                       NProto::VOLUME_ACCESS_READ_WRITE)
                                   .GetValueSync();
                return ICellConnectionPtr(std::make_shared<TTestCellConnection>(
                    std::move(service),
                    std::move(storage)));
            };

            TSessionManagerOptions options;
            options.DisableDurableClient = true;
            options.DisableClientThrottler = true;
            options.DefaultClientConfig.SetEnableNonBlockingRemount(false);
            Manager = CreateSessionManager(
                CreateWallClockTimer(),
                Scheduler,
                Bootstrap.Logging,
                CreateMonitoringServiceStub(),
                CreateRequestStatsStub(),
                CreateVolumeStatsStub(),
                CreateServerStatsStub(),
                Discovery,
                Cells,
                CreateDefaultStorageProvider(Discovery),
                CreateEncryptionClientFactory(
                    Bootstrap.Logging,
                    CreateDefaultEncryptionKeyProvider(),
                    NProto::EZP_WRITE_ENCRYPTED_ZEROS),
                Bootstrap.Executor,
                options);
            Request.SetUnixSocketPath("endpoint-socket");
            Request.SetDiskId("disk");
            Request.SetClientId("client");
            Request.SetIpcType(NProto::IPC_NBD);
            Request.SetVolumeMountMode(NProto::VOLUME_MOUNT_REMOTE);
            Bootstrap.Start();
        }

        ~TCellEndpointFixture()
        {
            if (Session) {
                auto removed = Manager->RemoveSession(
                    MakeIntrusive<TCallContext>(),
                    Request.GetUnixSocketPath(),
                    {});
                removed.Wait(TDuration::Seconds(3));
            }
            Bootstrap.Stop();
        }

        void Start()
        {
            auto result = Manager->CreateSession(
                MakeIntrusive<TCallContext>(), Request)
                .GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_C(!HasError(result), result.GetError());
            Session = result.GetResult().Session;
        }

        TFuture<NProto::TReadBlocksLocalResponse> Read()
        {
            auto request =
                std::make_shared<NProto::TReadBlocksLocalRequest>();
            request->SetDiskId("disk");
            request->SetBlocksCount(1);
            request->Sglist = TGuardedSgList({
                TBlockDataRef(Buffer.data(), Buffer.size())});
            return Session->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(), std::move(request));
        }
    };

    Y_UNIT_TEST(ShouldSwitchExistingEndpointToPrincipalCell)
    {
        TCellEndpointFixture f;
        f.Start();

        // Learn about the handover from a remount of the existing endpoint.
        f.Handover = true;
        auto mount = f.Session->MountVolume().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(mount), mount.GetError());

        // The original session handle must now serve I/O in C.
        auto read = f.Read().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(read), read.GetError());
        UNIT_ASSERT_VALUES_EQUAL(0, f.SourceReads.load());
        UNIT_ASSERT_VALUES_EQUAL(1, f.TargetReads.load());
        f.Scheduler->RunAllScheduledTasks();
        UNIT_ASSERT(f.SourceStopped.GetFuture().Wait(TDuration::Seconds(5)));

        // A metadata request must reach the redirected cell as well.
        auto info = f.Manager->GetSession(
            MakeIntrusive<TCallContext>(),
            f.Request.GetUnixSocketPath(),
            {}).GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(info), info.GetError());
        UNIT_ASSERT_VALUES_EQUAL(
            "target",
            info.GetResult().Volume.GetProjectId());

        // No routing headers are supplied on this remount.
        auto remount = f.Session->MountVolume().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(remount), remount.GetError());
        UNIT_ASSERT_VALUES_EQUAL("target-session", remount.GetSessionId());
    }

    Y_UNIT_TEST(ShouldFollowHandoverBetweenDescribeAndFirstMount)
    {
        TCellEndpointFixture f;
        f.Handover = true;
        auto& headers = *f.Request.MutableHeaders();
        headers.SetCellId("caller");
        headers.SetExactDiskIdMatch(true);
        f.Start();

        // The caller's cell and exact name still use normal discovery.
        // Only the explicit redirect from B to C should be directed.
        UNIT_ASSERT_VALUES_EQUAL(1, f.Cells->DirectedLookups.load());

        // The unpublished session on B must be closed before publishing C.
        UNIT_ASSERT(f.SourceStopped.GetFuture().HasValue());
        UNIT_ASSERT_VALUES_EQUAL(1, f.TargetMounts.load());
        auto read = f.Read().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(read), read.GetError());
        UNIT_ASSERT_VALUES_EQUAL(1, f.TargetReads.load());
    }

    Y_UNIT_TEST(ShouldBoundPrincipalRedirects)
    {
        TCellEndpointFixture f;
        ui32 describes = 0;
        f.Discovery->DescribeVolumeHandler = [&](auto request)
        {
            // Stale replies from B and C direct the endpoint to each other.
            ++describes;
            const bool onC = request->GetHeaders().GetCellId() == "cell-c";
            NProto::TDescribeVolumeResponse response;
            response.SetCellId(onC ? "cell-c" : "cell-b");
            auto* volume = response.MutableVolume();
            volume->SetDiskId("disk");
            volume->SetPrincipalDiskId("disk");
            volume->SetPrincipalCellId(onC ? "cell-b" : "cell-c");
            return MakeFuture(std::move(response));
        };

        auto result = f.Manager->CreateSession(
            MakeIntrusive<TCallContext>(),
            f.Request).GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, result.GetError().GetCode());
        UNIT_ASSERT(describes > 1);
        UNIT_ASSERT_VALUES_EQUAL(0, f.TargetMounts.load());
    }

    ////////////////////////////////////////////////////////////////////////////
    // An endpoint in A missed the handover from B to C and B is now absent.

    struct TMountRecoveryFixture: TCellEndpointFixture
    {
        std::atomic_bool SourceMissing = false;
        std::atomic<ui32> Searches = 0;

        static TCellDescribeResult Location(
            TString cell,
            ECellDescribeStatus status)
        {
            return {.CellId = std::move(cell), .Status = status};
        }

        TMountRecoveryFixture()
        {
            NProto::TCellsConfig config;
            config.SetCellsEnabled(true);
            config.SetCellId("cell-a");
            Cells->Config = std::make_shared<TCellsConfig>(std::move(config));

            // Search uses the logical name, then Mount pins the returned name.
            Discovery->DescribeVolumeHandler = [this](auto request)
            {
                NProto::TDescribeVolumeResponse response;
                const auto& cell = request->GetHeaders().GetCellId();
                const bool target = cell == "cell-c";
                *response.MutableVolume() =
                    Volume(target ? "disk" : SourceDisk);
                response.SetCellId(target ? "cell-c" : "cell-b");
                return MakeFuture(std::move(response));
            };
            Source->MountVolumeHandler = [this](auto request)
            {
                UNIT_ASSERT_VALUES_EQUAL(SourceDisk, request->GetDiskId());
                if (SourceMissing) {
                    return MakeFuture<NProto::TMountVolumeResponse>(
                        TErrorResponse(E_NOT_FOUND));
                }
                return MakeFuture(Mounted(SourceDisk, "source-session"));
            };
            Cells->SearchVolumeHandler = [this](TString disk, TDuration timeout)
            {
                UNIT_ASSERT_VALUES_EQUAL("disk", disk);
                UNIT_ASSERT(timeout);
                ++Searches;
                return MakeFuture(TVector<TCellDescribeResult>{
                    Location("cell-b", ECellDescribeStatus::NotFound),
                    Location("cell-c", ECellDescribeStatus::Found)});
            };
        }

        void LoseSource()
        {
            SourceMissing = true;
            Scheduler->RunAllScheduledTasks();
        }
    };

    Y_UNIT_TEST(ShouldRecoverSessionByOriginalLogicalDiskId)
    {
        for (const auto* physicalId: {"disk", "disk-copy"}) {
            TMountRecoveryFixture fixture;
            fixture.SourceDisk = physicalId;
            fixture.Start();

            // Remount must rediscover the original name even after aliasing.
            fixture.LoseSource();
            auto response = fixture.Read().GetValue(TDuration::Seconds(5));
            UNIT_ASSERT_C(!HasError(response), response.GetError());
            UNIT_ASSERT_VALUES_EQUAL(1, fixture.Searches.load());
            UNIT_ASSERT_VALUES_EQUAL(1, fixture.TargetMounts.load());
            UNIT_ASSERT_VALUES_EQUAL(0, fixture.SourceReads.load());
            UNIT_ASSERT_VALUES_EQUAL(1, fixture.TargetReads.load());

            // Unmount the retired session with its own id after I/O drains.
            fixture.Scheduler->RunAllScheduledTasks();
            UNIT_ASSERT(
                fixture.SourceStopped.GetFuture().Wait(TDuration::Seconds(5)));
        }
    }

    Y_UNIT_TEST(ShouldHoldIOUntilRediscoveredSessionIsMounted)
    {
        TMountRecoveryFixture fixture;
        auto started = NewPromise<void>();
        auto mount = NewPromise<NProto::TMountVolumeResponse>();
        fixture.Target->MountVolumeHandler = [&](auto)
        {
            started.TrySetValue();
            return mount.GetFuture();
        };
        Y_DEFER {
            mount.TrySetValue(fixture.Mounted("disk", "target-session"));
        };
        fixture.Start();
        fixture.LoseSource();

        // Do not complete pending I/O while the replacement mount is waiting.
        auto read = fixture.Read();
        started.GetFuture().GetValue(TDuration::Seconds(3));
        UNIT_ASSERT(!read.HasValue());
        mount.SetValue(fixture.Mounted("disk", "target-session"));
        auto response = read.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
        UNIT_ASSERT_VALUES_EQUAL(1, fixture.TargetReads.load());
    }

    Y_UNIT_TEST(ShouldNotRediscoverPinnedCellOrOtherMountFailures)
    {
        // An explicitly selected cell and an authorization failure both
        // prohibit fallback to another cell.
        for (const bool pinned: {false, true}) {
            TMountRecoveryFixture fixture;
            if (pinned) {
                fixture.Request.MutableHeaders()->SetCellId("cell-b");
            }
            fixture.Start();
            if (!pinned) {
                fixture.Source->MountVolumeHandler = [](auto)
                {
                    return MakeFuture<NProto::TMountVolumeResponse>(
                        TErrorResponse(E_UNAUTHORIZED));
                };
            }
            fixture.LoseSource();
            auto response = fixture.Read().GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_VALUES_EQUAL(
                pinned ? E_NOT_FOUND : E_UNAUTHORIZED,
                response.GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(0, fixture.Searches.load());
            UNIT_ASSERT_VALUES_EQUAL(0, fixture.TargetMounts.load());
        }
    }

    Y_UNIT_TEST(ShouldRejectUncertainOrRecreatedPrincipal)
    {
        using EStatus = ECellDescribeStatus;
        using TFixture = TMountRecoveryFixture;
        struct TCase
        {
            TVector<TCellDescribeResult> Locations;
            ui32 Expected;
        };
        const auto found = TFixture::Location("cell-c", EStatus::Found);
        const TVector<TCase> cases = {
            {{TFixture::Location("cell-b", EStatus::Found)}, E_NOT_FOUND},
            {{TFixture::Location("cell-b", EStatus::NotFound)}, E_NOT_FOUND},
            {{found, TFixture::Location("cell-d", EStatus::Found)}, E_REJECTED},
            {{found, TFixture::Location("cell-d", EStatus::Unavailable)},
             E_REJECTED},
            {{TFixture::Location("cell-d", EStatus::Failed)}, E_REJECTED},
            {{TFixture::Location("cell-c", EStatus::MigrationDestination)},
             E_REJECTED}};

        // An incomplete search or a recreated source cannot authorize a switch.
        for (const auto& test: cases) {
            TFixture fixture;
            fixture.Cells->SearchVolumeHandler = [&](TString, TDuration)
            {
                return MakeFuture(test.Locations);
            };
            fixture.Start();
            fixture.LoseSource();
            auto response = fixture.Read().GetValue(TDuration::Seconds(3));
            UNIT_ASSERT_VALUES_EQUAL(
                test.Expected,
                response.GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(0, fixture.TargetMounts.load());
        }
    }

    Y_UNIT_TEST(ShouldNotReplaceRecreatedEndpointDuringRediscovery)
    {
        TMountRecoveryFixture fixture;
        auto started = NewPromise<void>();
        auto search = NewPromise<TVector<TCellDescribeResult>>();
        fixture.Cells->SearchVolumeHandler = [&](TString, TDuration)
        {
            started.TrySetValue();
            return search.GetFuture();
        };
        Y_DEFER {
            search.TrySetValue({});
        };
        fixture.Start();
        fixture.LoseSource();
        started.GetFuture().GetValue(TDuration::Seconds(3));

        // Stop the endpoint while discovery is suspended.
        const auto& path = fixture.Request.GetUnixSocketPath();
        auto removed = fixture.Manager->RemoveSession(
            MakeIntrusive<TCallContext>(),
            path,
            {});
        auto absent = fixture.Manager->GetSession(
            MakeIntrusive<TCallContext>(),
            path,
            {}).GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, absent.GetError().GetCode());
        fixture.Session.reset();

        // Recreate the same socket before releasing the stale search.
        fixture.SourceMissing = false;
        fixture.Start();
        search.SetValue({TMountRecoveryFixture::Location(
            "cell-c", ECellDescribeStatus::Found)});
        auto error = removed.GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_C(!HasError(error), error);
        UNIT_ASSERT_VALUES_EQUAL(0, fixture.TargetMounts.load());
        const auto read = fixture.Read().GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_C(!HasError(read), read.GetError());
        UNIT_ASSERT_VALUES_EQUAL(1, fixture.SourceReads.load());
    }

    Y_UNIT_TEST(ShouldRecoverAnExactDiskIdInAnotherCell)
    {
        TMountRecoveryFixture fixture;
        fixture.Request.MutableHeaders()->SetExactDiskIdMatch(true);
        fixture.Start();

        // Exact matching still allows the same physical name in another cell.
        fixture.LoseSource();
        auto response = fixture.Read().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(response), response.GetError());
        UNIT_ASSERT_VALUES_EQUAL(1, fixture.TargetReads.load());
    }

    Y_UNIT_TEST(ShouldNotRecoverExactDiskIdToAnAlias)
    {
        TMountRecoveryFixture fixture;
        fixture.Request.MutableHeaders()->SetExactDiskIdMatch(true);
        fixture.Start();
        fixture.Discovery->DescribeVolumeHandler = [](auto request)
        {
            UNIT_ASSERT_VALUES_EQUAL(
                "cell-c",
                request->GetHeaders().GetCellId());
            UNIT_ASSERT(request->GetHeaders().GetExactDiskIdMatch());
            return MakeFuture<NProto::TDescribeVolumeResponse>(
                TErrorResponse(E_NOT_FOUND));
        };
        fixture.LoseSource();
        auto response = fixture.Read().GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, fixture.TargetMounts.load());
    }

    Y_UNIT_TEST(ShouldRecoverConcurrentEndpointsOfTheSameDisk)
    {
        TMountRecoveryFixture fixture;
        auto started = NewPromise<void>();
        std::array<TPromise<TVector<TCellDescribeResult>>, 2> searches = {
            NewPromise<TVector<TCellDescribeResult>>(),
            NewPromise<TVector<TCellDescribeResult>>()};
        fixture.Cells->SearchVolumeHandler = [&](TString disk, TDuration)
        {
            UNIT_ASSERT_VALUES_EQUAL("disk", disk);
            const auto index = fixture.Searches++;
            UNIT_ASSERT(index < searches.size());
            if (index == 1) {
                started.TrySetValue();
            }
            return searches[index].GetFuture();
        };
        Y_DEFER {
            for (auto& search: searches) {
                search.TrySetValue({});
            }
        };
        fixture.Start();
        auto request = fixture.Request;
        request.SetUnixSocketPath("second-recovery-socket");
        request.SetClientId("second-client");
        request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
        auto second = fixture.Manager->CreateSession(
            MakeIntrusive<TCallContext>(), request)
            .GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_C(!HasError(second), second.GetError());
        Y_DEFER {
            fixture.Manager->RemoveSession(
                MakeIntrusive<TCallContext>(), request.GetUnixSocketPath(), {})
                .Wait(TDuration::Seconds(3));
        };
        fixture.LoseSource();
        started.GetFuture().GetValue(TDuration::Seconds(3));
        auto firstRead = fixture.Read();
        auto secondRequest =
            std::make_shared<NProto::TReadBlocksLocalRequest>();
        secondRequest->SetDiskId("disk");
        secondRequest->SetBlocksCount(1);
        auto secondRead = second.GetResult().Session->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(), secondRequest);
        for (auto& search: searches) {
            search.SetValue({TMountRecoveryFixture::Location(
                "cell-c", ECellDescribeStatus::Found)});
        }
        const auto firstResponse = firstRead.GetValue(TDuration::Seconds(5));
        const auto secondResponse = secondRead.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(firstResponse), firstResponse.GetError());
        UNIT_ASSERT_C(!HasError(secondResponse), secondResponse.GetError());
        UNIT_ASSERT_VALUES_EQUAL(2, fixture.TargetReads.load());
    }

    Y_UNIT_TEST(ShouldNotRecoverANeighbourPinnedToTheSourceCell)
    {
        TMountRecoveryFixture fixture;
        fixture.Start();
        auto request = fixture.Request;
        request.SetUnixSocketPath("pinned-neighbour");
        request.SetClientId("pinned-client");
        request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
        request.MutableHeaders()->SetCellId("cell-b");
        auto pinned = fixture.Manager->CreateSession(
            MakeIntrusive<TCallContext>(), request).GetValueSync();
        UNIT_ASSERT_C(!HasError(pinned), pinned.GetError());
        Y_DEFER {
            fixture.Manager->RemoveSession(
                MakeIntrusive<TCallContext>(), request.GetUnixSocketPath(), {})
                .Wait(TDuration::Seconds(3));
        };
        fixture.LoseSource();
        auto recovered = fixture.Read().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(recovered), recovered.GetError());
        auto read = std::make_shared<NProto::TReadBlocksLocalRequest>();
        read->SetDiskId("disk");
        read->SetBlocksCount(1);
        auto response = pinned.GetResult().Session->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            read).GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, fixture.TargetMounts.load());
    }

    Y_UNIT_TEST(ShouldNotRediscoverAnUninstalledReplacement)
    {
        TMountRecoveryFixture fixture;
        fixture.Target->MountVolumeHandler = [&](auto)
        {
            ++fixture.TargetMounts;
            return MakeFuture<NProto::TMountVolumeResponse>(
                TErrorResponse(E_NOT_FOUND));
        };
        fixture.Start();
        fixture.LoseSource();
        auto response = fixture.Read().GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, fixture.Searches.load());
        UNIT_ASSERT_VALUES_EQUAL(1, fixture.TargetMounts.load());
    }

    Y_UNIT_TEST(ShouldRejectGeometryChangeDuringRecoveryMount)
    {
        TMountRecoveryFixture f;
        auto closed = NewPromise<void>();
        f.Target->MountVolumeHandler = [&](auto)
        {
            auto mount = f.Mounted("disk", "target-session");
            mount.MutableVolume()->SetBlockSize(8192);
            return MakeFuture(std::move(mount));
        };
        f.Target->UnmountVolumeHandler = [&](auto)
        {
            closed.TrySetValue();
            return MakeFuture(NProto::TUnmountVolumeResponse());
        };

        // The size changed after discovery. Discard the provisional session.
        f.Start();
        f.LoseSource();
        auto read = f.Read().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, read.GetError().GetCode());
        UNIT_ASSERT(closed.GetFuture().HasValue());
        UNIT_ASSERT_VALUES_EQUAL(0, f.TargetReads.load());
    }
}

}   // namespace NCloud::NBlockStore::NServer
