#pragma once

#include "public.h"

#include <cloud/blockstore/libs/config/blockstore_config.h>
#include <cloud/blockstore/libs/config/blockstore_config_getter.h>
#include <cloud/blockstore/libs/daemon/common/bootstrap.h>
#include <cloud/blockstore/libs/discovery/public.h>
#include <cloud/blockstore/libs/kms/iface/public.h>
#include <cloud/blockstore/libs/local_nvme/public.h>
#include <cloud/blockstore/libs/logbroker/iface/public.h>
#include <cloud/blockstore/libs/notify/iface/public.h>
#include <cloud/blockstore/libs/root_kms/iface/public.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/ydbstats/public.h>

#include <cloud/storage/core/config/grpc_client.pb.h>
#include <cloud/storage/core/libs/actors/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/iam/iface/public.h>
#include <cloud/storage/core/libs/opentelemetry/iface/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/core/driver_lib/run/factories.h>

namespace NCloud::NBlockStore::NProto {
    class TEdsConfig;
    class TGrpcClientConfig;
    class TRootKmsConfig;
}   // namespace NCloud::NBlockStore::NProto

namespace NCloud::NBlockStore::NServer {

////////////////////////////////////////////////////////////////////////////////

struct TSpdkParts
{
    NSpdk::ISpdkEnvPtr Env;
    NVhost::TVhostCallbacks VhostCallbacks;
    std::function<void(TLog& log)> LogInitializer;
};

struct TRootKmsClientFactoryArgs
{
    TRootKmsConfigPtr Config;
    ILoggingServicePtr Logging;
    IMonitoringServicePtr Monitoring;
};

struct TServerModuleFactories
{
    TServerModuleFactories();

    std::function<NLogbroker::IServicePtr(
        NLogbroker::TLogbrokerConfigPtr config,
        ILoggingServicePtr logging)> LogbrokerServiceFactory;

    std::function<NIamClient::IIamTokenClientPtr(
        NIamClient::TIamClientConfigPtr config,
        ILoggingServicePtr logging,
        ISchedulerPtr scheduler,
        ITimerPtr timer)> IamClientFactory;

    std::function<NDiscovery::IInstanceFetcherPtr(
        const NProto::TEdsConfig& config,
        ILoggingServicePtr logging,
        IMonitoringServicePtr monitoring)> EdsInstanceFetcherFactory;

    std::function<IComputeClientPtr(
        NProto::TGrpcClientConfig config,
        ILoggingServicePtr logging)> ComputeClientFactory;

    std::function<IKmsClientPtr(
        NProto::TGrpcClientConfig config,
        ILoggingServicePtr logging)> KmsClientFactory;

    std::function<IRootKmsClientPtr(
        const NProto::TRootKmsConfig& config,
        ILoggingServicePtr logging)> RootKmsClientFactory;

    // Used instead of RootKmsClientFactory if it is set. It is a separate
    // factory, so that servers that set RootKmsClientFactory keep building.
    std::function<IRootKmsClientPtr(const TRootKmsClientFactoryArgs& args)>
        RootKmsClientFactoryV2;

    std::function<ITraceServiceClientPtr(
        const ::NCloud::NProto::TGrpcClientConfig& config,
        ILoggingServicePtr logging)>
        TraceServiceClientFactory;

    std::function<TSpdkParts(NSpdk::TSpdkEnvConfigPtr config)> SpdkFactory;

    std::function<NCloud::NStorage::NRdma::IServerPtr(
        ILoggingServicePtr logging,
        IMonitoringServicePtr monitoring,
        NCloud::NStorage::NRdma::TServerConfigPtr config)> RdmaServerFactory;

    std::function<NCloud::NStorage::NRdma::IClientPtr(
        ILoggingServicePtr logging,
        IMonitoringServicePtr monitoring,
        NCloud::NStorage::NRdma::TClientConfigPtr config)> RdmaClientFactory;

    std::function<NNotify::IServicePtr(
        NNotify::TNotifyConfigPtr config,
        NIamClient::IIamTokenClientPtr iamTokenClient,
        ILoggingServicePtr logging)>
        NotifyServiceFactory;

    std::function<ILocalNVMeDeviceProviderPtr(
        ILoggingServicePtr logging,
        const TString& uri)>
        LocalNVMeDeviceProviderFactory;
};

////////////////////////////////////////////////////////////////////////////////

struct TBootstrapYdb final
    : public TBootstrapBase
{
private:
    std::shared_ptr<NKikimr::TModuleFactories> ModuleFactories;
    std::shared_ptr<TServerModuleFactories> ServerModuleFactories;

    TConfigInitializerYdbPtr ConfigInitializer;

    // Full startup snapshot for TBootstrapYdb logic specific to YDB service mode.
    // Created by InitKikimrService after CMS and private YAML processing;
    // retained for the bootstrap lifetime. Unset in Local and Null service modes.
    // Shared methods, including TBootstrapYdb overrides used in Local and Null
    // service modes, must read BootstrapConfig.
    IBlockstoreConfigMutablePtr StartupBlockstoreConfig;

    // Current Blockstore configuration source; owns the holder shared with
    // ConfigsManager after the startup snapshot has been constructed.
    // Initialized only in YDB service mode; unset in Local and Null modes.
    IBlockstoreConfigGetterPtr BlockstoreConfigGetter;

    IActorSystemPtr ActorSystem;
    IAsyncLoggerPtr AsyncLogger;
    IStatsAggregatorPtr StatsAggregator;
    IClientPercentileCalculatorPtr ClientPercentiles;
    NYdbStats::IYdbVolumesStatsUploaderPtr StatsUploader;
    NYdbStats::IYdbStoragePtr YdbStorage;
    ITraceSerializerPtr TraceSerializer;
    NLogbroker::IServicePtr LogbrokerService;
    NNotify::IServicePtr NotifyService;
    NCloud::NStorage::IStatsFetcherPtr StatsFetcher;
    NIamClient::IIamTokenClientPtr IamTokenClient;
    IComputeClientPtr ComputeClient;
    IKmsClientPtr KmsClient;
    IRootKmsClientPtr RootKmsClient;
    ITraceServiceClientPtr TraceServiceClient;
    std::function<void(TLog& log)> SpdkLogInitializer;
    NStorage::TPartitionBudgetManagerPtr PartitionBudgetManager;
    NStorage::IBlockDigestGeneratorFactoryPtr BlockDigestGeneratorFactory;

public:
    TBootstrapYdb(
        std::shared_ptr<NKikimr::TModuleFactories> moduleFactories,
        std::shared_ptr<TServerModuleFactories> serverModuleFactories,
        IDeviceHandlerFactoryPtr deviceHandlerFactory);
    ~TBootstrapYdb() override;

    TProgramShouldContinue& GetShouldContinue() override;

protected:
    TConfigInitializerCommonPtr InitConfigs(int argc, char** argv) override;

    IStartable* GetActorSystem() override;
    IStartable* GetAsyncLogger() override;
    IStartable* GetStatsAggregator() override;
    IStartable* GetClientPercentiles() override;
    IStartable* GetStatsUploader() override;
    IStartable* GetYdbStorage() override;
    ITraceSerializerPtr GetTraceSerializer() override;
    IStartable* GetLogbrokerService() override;
    IStartable* GetNotifyService() override;
    IStartable* GetIamTokenClient() override;
    IStartable* GetComputeClient() override;
    IStartable* GetKmsClient() override;
    IStartable* GetRootKmsClient() override;

    ITraceServiceClientPtr GetTraceServiceClient() override;

    void InitSpdk() override;
    void InitRdmaClient() override;
    void InitRdmaServer() override;
    void InitKikimrService() override;
    void InitAuthService() override;
    void InitRdmaRequestServer() override;

    void WarmupBSGroupConnections() override;

    void SetupCellManager() override;
    void SetupCellProxy() override;
    void SetupCellMonitoringActor() override;
    IBlockStorePtr WrapServiceForInterCellForward(
        IBlockStorePtr authorized,
        IBlockStorePtr trusted) override;

private:
    void InitConfigs();
    void InitDiskAgentBackend();
};

}   // namespace NCloud::NBlockStore::NServer
