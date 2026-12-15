#include "cell_manager_impl.h"

#include "connection.h"
#include "describe_volume.h"
#include "endpoint_bootstrap.h"

#include <cloud/blockstore/libs/client/client.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/client_rdma/rdma_client.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/server/config.h>
#include <cloud/blockstore/libs/service/context.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_provider.h>
#include <cloud/storage/core/libs/rdma/impl/client.h>
#include <cloud/storage/core/libs/rdma/impl/verbs.h>

#include <util/generic/hash_set.h>
#include <util/random/random.h>
#include <util/system/hostname.h>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

TCellManager::TCellManager(TCellsConfigPtr config, TBootstrap bootstrap)
    : ICellManager(std::move(config))
    , Bootstrap(std::move(bootstrap))
    , TransportUpdates(CreateThreadPool("CELLS_MON", 1))
{
    for (const auto& cell: Config->GetCells()) {
        Pools.emplace(
            cell.first,
            std::make_shared<TCellHostPool>(cell.second, Bootstrap));
    }

    InboundActivity = std::make_shared<TCellInboundActivity>();
}

std::shared_ptr<TCellInboundActivity> TCellManager::GetInboundActivity()
{
    return InboundActivity;
}

void TCellManager::Start()
{
    TransportUpdates->Start();
    with_lock (TransportUpdatesLock) {
        TransportUpdatesEnabled = true;
    }
    Bootstrap.CertProvider->Start();
    Bootstrap.GrpcClient->Start();

    for (auto& pool: Pools) {
        pool.second->Start();
    }
}

void TCellManager::Stop()
{
    auto drained = NThreading::NewPromise<void>();
    bool waitForUpdates = false;
    with_lock (TransportUpdatesLock) {
        waitForUpdates = TransportUpdatesEnabled;
        TransportUpdatesEnabled = false;
        if (waitForUpdates) {
            // The single worker processes admitted updates before this marker.
            // TThreadPool::Stop itself does not drain its pending queue.
            TransportUpdates->ExecuteSimple([drained]() mutable
                                            { drained.SetValue(); });
        }
    }
    if (waitForUpdates) {
        drained.GetFuture().GetValueSync();
    }
    TransportUpdates->Stop();
    // before the client goes down: a sweep that outlived it would find
    // every host unreachable and migrate every connection on the way out
    for (auto& pool: Pools) {
        pool.second->Stop();
    }

    Bootstrap.GrpcClient->Stop();
    Bootstrap.CertProvider->Stop();
}

TCellsSnapshot TCellManager::GetSnapshot()
{
    TCellsSnapshot snapshot;
    for (const auto& [cellId, pool]: Pools) {
        auto& statuses = snapshot.HostStatuses[cellId];
        for (const auto& status: pool->GetHostStatuses()) {
            statuses.push_back({
                .Fqdn = status.Fqdn,
                .Liveness = status.Liveness,
                .Warm = status.Warm,
                .Connections = static_cast<ui32>(status.Connections)});
        }
    }
    snapshot.Taken = Bootstrap.Timer->Now();
    snapshot.InboundActivity = InboundActivity->Snapshot(snapshot.Taken);
    if (Bootstrap.Connections) {
        snapshot.Mounts = GetCellMounts(*Bootstrap.Connections);
    }
    return snapshot;
}

NThreading::TFuture<NProto::TError> TCellManager::SwitchDataTransport(
    TString connectionId,
    NProto::ECellDataTransport transport)
{
    if (!Bootstrap.Connections) {
        return NThreading::MakeFuture(MakeError(
            E_INVALID_STATE,
            "Cell connection registry is unavailable"));
    }

    auto promise = NThreading::NewPromise<NProto::TError>();
    with_lock (TransportUpdatesLock) {
        if (!TransportUpdatesEnabled) {
            return NThreading::MakeFuture(
                MakeError(E_CANCELLED, "Cell manager is not running"));
        }
        // Endpoint setup can resolve DNS. Keep it off the monitoring actor.
        TransportUpdates->ExecuteSimple(
            [connections = Bootstrap.Connections,
             logging = Bootstrap.Logging,
             connectionId = std::move(connectionId),
             transport,
             promise]() mutable
            {
                auto error = SafeExecute<NProto::TError>(
                    [&]
                    {
                        return SwitchCellDataTransport(
                            *connections,
                            connectionId,
                            transport);
                    });
                if (HasError(error)) {
                    auto Log = logging->CreateLog("BLOCKSTORE_CELLS");
                    STORAGE_WARN(
                        "Cell data transport switch failed: connection="
                        << connectionId
                        << " to=" << NProto::ECellDataTransport_Name(transport)
                        << " error=" << FormatError(error));
                }
                promise.SetValue(std::move(error));
            });
    }
    return promise.GetFuture();
}

NThreading::TFuture<TVector<TCellDescribeResult>> TCellManager::SearchVolume(
    TString diskId,
    TDuration timeout)
{
    NProto::TClientAppConfig clientAppConfig;
    auto& clientConfig = *clientAppConfig.MutableClientConfig();
    clientConfig = Config->GetGrpcClientConfig().GetClientConfig();
    clientConfig.SetClientId(FQDNHostName());
    auto appConfig =
        std::make_shared<NClient::TClientAppConfig>(clientAppConfig);

    NProto::TDescribeVolumeRequest request;
    request.SetDiskId(diskId);
    request.MutableHeaders()->SetClientId(FQDNHostName());

    TVector<TString> cellIds;
    cellIds.reserve(Config->GetCells().size());
    for (const auto& [cellId, cellConfig]: Config->GetCells()) {
        Y_UNUSED(cellConfig);
        cellIds.push_back(cellId);
    }

    return SearchVolumeAcrossCells(
        std::move(request),
        cellIds,
        GetCellsEndpoints(appConfig),
        Bootstrap.LocalService,
        timeout,
        Bootstrap.Scheduler);
}

TCellConnectionFuture TCellManager::CreateConnection(
    const TString& cellId,
    const TString& fqdn,
    ICellConnectionObserverPtr observer)
{
    auto* pool = Pools.FindPtr(cellId);
    if (!pool) {
        return MakeFuture(TResultOrError<ICellConnectionPtr>(MakeError(
            E_INVALID_STATE,
            TStringBuilder() << "Cell " << cellId << " is not configured")));
    }

    auto hostConfig = TCellHostConfig();
    if (fqdn) {
        hostConfig = (*pool)->MakeHostConfig(fqdn);
    } else {
        auto picked = (*pool)->PickHost();
        if (HasError(picked)) {
            return MakeFuture(
                TResultOrError<ICellConnectionPtr>(picked.GetError()));
        }
        hostConfig = picked.ExtractResult();
    }

    return CreateCellConnection(
        *pool,
        std::move(hostConfig),
        Bootstrap,
        std::move(observer));
}

TCellHostEndpointsByCellId TCellManager::GetCellsEndpoints(
    const NClient::TClientAppConfigPtr& clientConfig)
{
    TCellHostEndpointsByCellId res;
    for (auto& [cellId, pool]: Pools) {
        auto endpoints = pool->GetDescribeEndpoints(clientConfig);
        if (endpoints.empty()) {
            continue;
        }
        res.emplace(cellId, std::move(endpoints));
    }
    return res;
}

TDescribeVolumeFuture TCellManager::DescribeVolumeInCell(
    TCallContextPtr callContext,
    const TString& cellId,
    NProto::TDescribeVolumeRequest request)
{
    if (!cellId || !Config->GetCellsEnabled()) {
        return NThreading::MakeFuture<NProto::TDescribeVolumeResponse>(
            TErrorResponse(E_ARGUMENT, "A configured target cell is required"));
    }

    if (cellId == Config->GetCellId()) {
        request.MutableHeaders()->SetCellId(cellId);
        // SessionManager selects local storage when the response cell is empty.
        auto local = std::make_shared<NProto::TDescribeVolumeRequest>(
            std::move(request));
        auto future = Bootstrap.LocalService->DescribeVolume(
            std::move(callContext),
            std::move(local));
        return future.Apply([](const auto& reply)
        {
            auto response = ExtractResponse(reply);
            response.ClearCellId();
            return response;
        });
    }

    // Ordinary discovery can pick another cell or hide a migration target.
    if (!request.GetHeaders().GetClientId()) {
        request.MutableHeaders()->SetClientId(FQDNHostName());
    }
    return CreateConnection(cellId, {}, {}).Apply(
        [callContext = std::move(callContext),
         request = PrepareCellDescribeRequest(request, cellId),
         cellId](const auto& future) mutable -> TDescribeVolumeFuture
        {
            auto result = ExtractResponse(future);
            if (HasError(result)) {
                return NThreading::MakeFuture<NProto::TDescribeVolumeResponse>(
                    TErrorResponse(result.GetError()));
            }
            auto connection = result.ExtractResult();
            auto service = connection ? connection->GetService() : nullptr;
            if (!service) {
                return NThreading::MakeFuture<NProto::TDescribeVolumeResponse>(
                    TErrorResponse(
                        E_REJECTED,
                        TStringBuilder() << "No service for cell "
                                         << cellId.Quote()));
            }

            // Keep the connection alive until its last reply.
            auto describe = service->DescribeVolume(
                std::move(callContext),
                std::move(request));
            return describe.Apply(
                [connection = std::move(connection), cellId](const auto& reply)
                {
                    Y_UNUSED(connection);
                    auto response = ExtractResponse(reply);
                    response.SetCellId(cellId);
                    return response;
                });
        });
}

[[nodiscard]] TDescribeVolumeFuture TCellManager::DescribeVolume(
    TCallContextPtr callContext,
    const TString& diskId,
    const NProto::THeaders& headers,
    const NProto::TClientConfig& clientConfig)
{
    NProto::TDescribeVolumeRequest request;
    request.MutableHeaders()->CopyFrom(headers);
    request.SetDiskId(diskId);

    auto configuredCellCount = Config->GetCells().size();
    if (configuredCellCount == 0) {
        return Bootstrap.LocalService->DescribeVolume(
            std::move(callContext),
            std::make_shared<NProto::TDescribeVolumeRequest>(
                std::move(request)));
    }

    NProto::TClientAppConfig clientAppConfig;
    auto& config = *clientAppConfig.MutableClientConfig();
    config = clientConfig;
    config.SetClientId(FQDNHostName());
    auto appConfig =
        std::make_shared<NClient::TClientAppConfig>(clientAppConfig);

    auto cellHostEndpoints = GetCellsEndpoints(appConfig);

    bool hasUnavailableCells = cellHostEndpoints.size() < configuredCellCount;

    return NCloud::NBlockStore::NCells::DescribeVolume(
        *Config,
        std::move(request),
        Bootstrap.LocalService,
        cellHostEndpoints,
        hasUnavailableCells,
        Bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

ICellManagerPtr CreateCellManager(
    TCellsConfigPtr config,
    ITimerPtr timer,
    ISchedulerPtr scheduler,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    ITraceSerializerPtr traceSerializer,
    IServerStatsPtr serverStats,
    ICertificateProviderPtr certificateProvider,
    NCloud::NStorage::NRdma::IClientPtr rdmaClient,
    ITaskQueuePtr rdmaTaskQueue,
    NIcV2::IDataEndpointFactoryPtr icV2EndpointFactory,
    IBlockStorePtr localService)
{
    auto appConfig = std::make_shared<NClient::TClientAppConfig>(
        config->GetGrpcClientConfig());

    auto result = NClient::CreateEndpointFactory(
        std::move(appConfig),
        timer,
        scheduler,
        logging,
        monitoring,
        std::move(serverStats),
        certificateProvider);

    if (HasError(result)) {
        STORAGE_THROW_SERVICE_ERROR(E_FAIL) << "unable to create gRPC client";
    }

    TBootstrap bootstrap{
        .Timer = std::move(timer),
        .Scheduler = std::move(scheduler),
        .Logging = std::move(logging),
        .Monitoring = std::move(monitoring),
        .TraceSerializer = std::move(traceSerializer),
        .CertProvider = std::move(certificateProvider),
        .GrpcClient = std::move(result.ExtractResult()),
        .RdmaClient = std::move(rdmaClient),
        .IcV2EndpointFactory = std::move(icV2EndpointFactory),
        .LocalService = std::move(localService),
        .RdmaTaskQueue = std::move(rdmaTaskQueue),
        .EndpointsSetup = CreateCellHostEndpointBootstrap(),
        .Connections = CreateCellConnectionRegistry()};

    return std::make_shared<TCellManager>(std::move(config), bootstrap);
}

}   // namespace NCloud::NBlockStore::NCells
