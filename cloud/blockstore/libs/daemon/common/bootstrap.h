#pragma once

#include "public.h"

#include <cloud/blockstore/libs/cells/iface/forward_service.h>
#include <cloud/blockstore/libs/cells/iface/public.h>
#include <cloud/blockstore/libs/client/public.h>
#include <cloud/blockstore/libs/common/public.h>
#include <cloud/blockstore/libs/diagnostics/public.h>
#include <cloud/blockstore/libs/discovery/public.h>
#include <cloud/blockstore/libs/encryption/public.h>
#include <cloud/blockstore/libs/endpoints/public.h>
#include <cloud/blockstore/libs/endpoints_grpc/public.h>
#include <cloud/blockstore/libs/local_nvme/public.h>
#include <cloud/blockstore/libs/nbd/public.h>
#include <cloud/blockstore/libs/nvme/public.h>
#include <cloud/blockstore/libs/rdma/config.h>
#include <cloud/blockstore/libs/server/public.h>
#include <cloud/blockstore/libs/service/public.h>
#include <cloud/blockstore/libs/service_local/public.h>
#include <cloud/blockstore/libs/spdk/iface/public.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/public.h>
#include <cloud/blockstore/libs/vhost/public.h>

#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/diagnostics/startup_monitoring.h>
#include <cloud/storage/core/libs/grpc/public.h>
#include <cloud/storage/core/libs/opentelemetry/iface/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/util/should_continue.h>

#include <library/cpp/logger/log.h>

#include <util/datetime/base.h>

#include <memory>

namespace NCloud::NBlockStore::NServer {

////////////////////////////////////////////////////////////////////////////////

// Configuration inputs selected once before service initialization. Section
// pointers must own non-null wrappers. Storage values are captured during
// preparation of the bundle.
// Prepare all inputs before installing the bundle.
struct TBootstrapConfig
{
    TServerAppConfigPtr ServerConfig;
    NClient::TClientAppConfigPtr EndpointConfig;
    TDiagnosticsConfigPtr DiagnosticsConfig;
    NStorage::TDiskAgentConfigPtr DiskAgentConfig;
    NRdma::TRdmaConfigPtr RdmaConfig;
    NCells::TCellsConfigPtr CellsConfig;
    NSpdk::TSpdkEnvConfigPtr SpdkEnvConfig;
    NDiscovery::TDiscoveryConfigPtr DiscoveryConfig;

    // RDMA actor selection for service initialization.
    bool UseNonreplicatedRdmaActor = false;
    // Client expiration timeout selected at startup; Max in Local/Null.
    TDuration InactiveClientsTimeout = TDuration::Max();
};

////////////////////////////////////////////////////////////////////////////////

class TBootstrapBase
{
private:
    TConfigInitializerCommonPtr ConfigInitializer;

protected:
    // Startup inputs for common initialization in TBootstrapBase and for
    // TBootstrapYdb overrides shared by YDB, Local and Null service modes.
    // Set once before service initialization and retained for the bootstrap lifetime.
    // For YDB service mode, section pointers come from StartupBlockstoreConfig.
    // For Local and Null service modes, they come from local configuration.
    std::unique_ptr<const TBootstrapConfig> BootstrapConfig;

    IDeviceHandlerFactoryPtr DeviceHandlerFactory;
    ILoggingServicePtr BootstrapLogging;
    TLog Log;

    ILoggingServicePtr Logging;
    TLog GrpcLog;
    TLog SpdkLog;

    ITimerPtr Timer;
    ISchedulerPtr Scheduler;
    ITaskQueuePtr BackgroundThreadPool;
    ISchedulerPtr BackgroundScheduler;
    IMonitoringServicePtr Monitoring;
    IStartupMonitoringPtr StartupMonitoring;
    IRequestStatsPtr RequestStats;
    IVolumeStatsPtr VolumeStats;
    IServerStatsPtr ServerStats;
    IStatsUpdaterPtr CriticalEventsStatsUpdater;
    IStatsUpdaterPtr ServerStatsUpdater;
    TFileIOStatsRegistryPtr FileIOStatsRegistry;
    IStatsUpdaterPtr FileIOStatsUpdater;
    TVector<ITraceReaderPtr> TraceReaders;
    ITraceProcessorPtr TraceProcessor;
    NDiscovery::IDiscoveryServicePtr DiscoveryService;
    IProfileLogPtr ProfileLog;
    IBlockDigestGeneratorPtr BlockDigestGenerator;
    IBlockStorePtr Service;
    NCells::ICellManagerPtr CellManager;
    ITaskQueuePtr CellsRdmaTaskQueue;
    ITaskQueuePtr IcV2DnsThreadPool;
    IStartablePtr IcV2AddressResolver;
    IStartablePtr IcV2Service;
    ISocketEndpointListenerPtr GrpcEndpointListener;
    NVhost::IServerPtr VhostServer;
    NVhost::TVhostCallbacks VhostCallbacks;
    NBD::IServerPtr NbdServer;
    IFileIOServiceProviderPtr FileIOServiceProvider;
    IStorageProviderPtr StorageProvider;
    IKmsKeyProviderPtr KmsKeyProvider;
    IRootKmsKeyProviderPtr RootKmsKeyProvider;
    TExecutorPtr Executor;
    IServerPtr Server;
    NSpdk::ISpdkEnvPtr Spdk;
    ICachingAllocatorPtr Allocator;
    IStorageProviderPtr LocalStorageProvider;
    IEndpointManagerPtr EndpointManager;
    IEndpointEventProxyPtr EndpointEventHandler;
    NCloud::NStorage::NRdma::IServerPtr RdmaServer;
    NCloud::NStorage::NRdma::IClientPtr RdmaClient;
    ITaskQueuePtr RdmaThreadPool;
    NNvme::INvmeManagerPtr NvmeManager;
    IVolumeBalancerSwitchPtr VolumeBalancerSwitch;
    NBD::IErrorHandlerMapPtr NbdErrorHandlerMap;
    NCloud::NStorage::NRdma::IServerPtr RdmaRequestServer;
    IStartablePtr RdmaTarget;
    ITaskQueuePtr LongRunningTaskExecutor;
    ILocalNVMeDeviceProviderPtr LocalNVMeDeviceProvider;
    ILocalNVMeServicePtr LocalNVMeService;
    ICertificateWatcherPtr CertificateWatcher;
    ICertificateProviderPtr CertificateProvider;

    TProgramShouldContinue ShouldContinue;
    TVector<TString> PostponedCriticalEvents;

public:
    TBootstrapBase(IDeviceHandlerFactoryPtr deviceHandlerFactory);
    virtual ~TBootstrapBase();

    void ParseOptions(int argc, char** argv);
    void Init();

    void Start();
    void Stop();

    virtual TProgramShouldContinue& GetShouldContinue() = 0;

    IBlockStorePtr GetBlockStoreService();

protected:
    virtual TConfigInitializerCommonPtr InitConfigs(int argc, char** argv) = 0;

    // Install complete inputs once before service configuration consumers run.
    void SetBootstrapConfig(TBootstrapConfig config);

    virtual IStartable* GetActorSystem() = 0;
    virtual IStartable* GetAsyncLogger() = 0;
    virtual IStartable* GetStatsAggregator() = 0;
    virtual IStartable* GetClientPercentiles() = 0;
    virtual IStartable* GetStatsUploader() = 0;
    virtual IStartable* GetYdbStorage() = 0;
    virtual ITraceSerializerPtr GetTraceSerializer() = 0;
    virtual IStartable* GetLogbrokerService() = 0;
    virtual IStartable* GetNotifyService() = 0;
    virtual IStartable* GetIamTokenClient() = 0;
    virtual IStartable* GetComputeClient() = 0;
    virtual IStartable* GetKmsClient() = 0;
    virtual IStartable* GetRootKmsClient() = 0;

    virtual ITraceServiceClientPtr GetTraceServiceClient() = 0;

    virtual void InitSpdk() = 0;
    virtual void InitRdmaClient() = 0;
    virtual void InitRdmaServer() = 0;
    virtual void InitKikimrService() = 0;
    virtual void InitAuthService() = 0;
    virtual void InitRdmaRequestServer() = 0;

    virtual void WarmupBSGroupConnections() = 0;

    void InitLWTrace(const TString& serviceNameForExporter);

    virtual void SetupCellManager(IBlockStorePtr cellDataService) = 0;
    virtual void SetupCellProxy() = 0;
    virtual void SetupCellMonitoringActor() = 0;
    virtual IBlockStorePtr WrapServiceForInterCellForward(
        IBlockStorePtr authorized,
        IBlockStorePtr trusted,
        NCells::ECellIngress ingress) = 0;

    void InitProfileLog();

private:
    void InitLocalService();
    void InitNullService();

    void InitDbgConfigs();
};

}   // namespace NCloud::NBlockStore::NServer
