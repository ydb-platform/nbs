#include "bootstrap.h"

#include "config_initializer.h"
#include "options.h"

#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/cells/iface/forward_service.h>
#include <cloud/blockstore/libs/cells/impl/cell_manager.h>
#include <cloud/blockstore/libs/cells/impl/mon.h>
#include <cloud/blockstore/libs/common/caching_allocator.h>
#include <cloud/blockstore/libs/config/blockstore_config_management.h>
#include <cloud/blockstore/libs/config/blockstore_config_provider_private.h>
#include <cloud/blockstore/libs/config/opaque_config_parser.h>
#include <cloud/blockstore/libs/config/sections_update.h>
#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/stats_aggregator.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/discovery/balancing.h>
#include <cloud/blockstore/libs/discovery/ban.h>
#include <cloud/blockstore/libs/discovery/discovery.h>
#include <cloud/blockstore/libs/discovery/fetch.h>
#include <cloud/blockstore/libs/discovery/healthcheck.h>
#include <cloud/blockstore/libs/discovery/ping.h>
#include <cloud/blockstore/libs/endpoints/endpoint_events.h>
#include <cloud/blockstore/libs/icv2/iface/counters.h>
#include <cloud/blockstore/libs/icv2/service/service.h>
#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kms/iface/compute_client.h>
#include <cloud/blockstore/libs/kms/iface/key_provider.h>
#include <cloud/blockstore/libs/kms/iface/kms_client.h>
#include <cloud/blockstore/libs/local_nvme/config.h>
#include <cloud/blockstore/libs/local_nvme/device_provider.h>
#include <cloud/blockstore/libs/local_nvme/service.h>
#include <cloud/blockstore/libs/logbroker/iface/config.h>
#include <cloud/blockstore/libs/logbroker/iface/logbroker.h>
#include <cloud/blockstore/libs/notify/iface/config.h>
#include <cloud/blockstore/libs/notify/iface/notify.h>
#include <cloud/blockstore/libs/nvme/nvme.h>
#include <cloud/blockstore/libs/rdma/config.h>
#include <cloud/blockstore/libs/rdma/fake/client.h>
#include <cloud/blockstore/libs/rdma/helper.h>
#include <cloud/blockstore/libs/root_kms/key_provider/key_provider.h>
#include <cloud/blockstore/libs/server/config.h>
#include <cloud/blockstore/libs/service/service_auth.h>
#include <cloud/blockstore/libs/service_kikimr/auth_provider_kikimr.h>
#include <cloud/blockstore/libs/service_kikimr/service_kikimr.h>
#include <cloud/blockstore/libs/service_local/file_io_service_provider.h>
#include <cloud/blockstore/libs/service_local/storage_local.h>
#include <cloud/blockstore/libs/service_local/storage_null.h>
#include <cloud/blockstore/libs/spdk/iface/env.h>
#include <cloud/blockstore/libs/spdk/iface/env_stub.h>
#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/core/block_digest_factory.h>
#include <cloud/blockstore/libs/storage/core/manually_preempted_volumes.h>
#include <cloud/blockstore/libs/storage/core/partition_budget_manager.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/bootstrap.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/init/server/actorsystem.h>
#include <cloud/blockstore/libs/storage/service/service_events_private.h>
#include <cloud/blockstore/libs/ydbstats/ydbstats.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/aio/service.h>
#include <cloud/storage/core/libs/api/hive_proxy.h>
#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/file_io_stats.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/config/config_preparation_diagnostics.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/restart_count.h>
#include <cloud/storage/core/libs/diagnostics/stats_fetcher.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_provider.h>
#include <cloud/storage/core/libs/grpc/utils.h>
#include <cloud/storage/core/libs/iam/iface/client.h>
#include <cloud/storage/core/libs/iam/iface/config.h>
#include <cloud/storage/core/libs/io_uring/service.h>
#include <cloud/storage/core/libs/icv2/actors/address_resolver.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/kikimr/config_dispatcher_helpers.h>
#include <cloud/storage/core/libs/kikimr/node.h>
#include <cloud/storage/core/libs/kikimr/node_registration_settings.h>
#include <cloud/storage/core/libs/kikimr/proxy.h>
#include <cloud/storage/core/libs/kikimr/startup_monitoring.h>
#include <cloud/storage/core/libs/opentelemetry/iface/trace_service_client.h>
#include <cloud/storage/core/libs/rdma/iface/probes.h>
#include <cloud/storage/core/libs/root_kms/iface/client.h>

#include <contrib/ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <contrib/ydb/core/tablet_flat/probes.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/monlib/service/pages/mon_page.h>

#include <util/digest/city.h>
#include <util/generic/algorithm.h>
#include <util/generic/vector.h>
#include <util/system/hostname.h>

#include <ranges>

namespace NCloud::NBlockStore::NServer {

using namespace NMonitoring;
using namespace NNvme;

using namespace NCloud::NBlockStore;
using namespace NCloud::NBlockStore::NDiscovery;

using namespace NCloud::NIamClient;

using namespace NCloud::NStorage;

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Log static-only paths from startup without exposing field values.
void LogIgnoredDynamicFields(
    TLog& Log,
    const NConfig::TConfigPreparationDiagnostics& diagnostics)
{
    for (const auto& [path, reason]: diagnostics.IgnoredPaths) {
        if (reason == NConfig::EConfigIgnoreReason::StaticOnly) {
            STORAGE_WARN(
                "Ignoring static-only field from dynamic "
                "PrivateDatabaseConfig: "
                << path);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

// Report startup section issues through the bootstrap log, describe each
// rejected section's static fallback, and return the rejection reasons.
TString ReportStartupConfigSectionsIssues(
    const TConfigSectionsUpdateReport& report,
    TLog& Log)
{
    TString rejectedSectionsReason;
    for (const auto& section: report.Sections) {
        // Log compatible skips independently of a possible section rejection.
        for (const auto& issue: section.Issues) {
            STORAGE_WARN(issue);
        }
        if (HasError(section.RejectionError)) {
            const auto reason = FormatConfigSectionRejection(section);
            if (!rejectedSectionsReason.empty()) {
                rejectedSectionsReason += "; ";
            }
            rejectedSectionsReason += reason;

            ReportDynamicConfigError(
                TStringBuilder() << reason
                                 << ". Using static configuration for section "
                                 << section.Path << ".");
        }
    }
    return rejectedSectionsReason;
}

NCloud::NStorage::NRdma::TClientConfigPtr CreateRdmaClientConfig(
    const NRdma::TRdmaConfig& config)
{
    return NCloud::NStorage::NRdma::CreateClientConfigPtr(config.GetClient());
}

////////////////////////////////////////////////////////////////////////////////

class TFakeRdmaClientProxy
    : public NCloud::NStorage::NRdma::IClient
{
private:
    IActorSystemPtr ActorSystem;
    NCloud::NStorage::NRdma::IClientPtr Impl;

public:
    void Init(IActorSystemPtr actorSystem)
    {
        ActorSystem = std::move(actorSystem);
    }

    void Start() override
    {
        Y_ABORT_UNLESS(ActorSystem);

        Impl = CreateFakeRdmaClient(std::move(ActorSystem));
        Impl->Start();
    }

    void Stop() override
    {
        Y_ABORT_UNLESS(Impl);
        Impl->Stop();
        Impl.reset();
    }

    auto StartEndpoint(TString host, ui32 port, TBuffer externalData)
        -> NThreading::TFuture<NCloud::NStorage::NRdma::IClientEndpointPtr>
        override
    {
        return Impl->StartEndpoint(
            std::move(host),
            port,
            std::move(externalData));
    }

    auto StartEndpoint(
        TString host,
        ui32 port,
        NCloud::IClientConnectionHandlerPtr handler,
        TBuffer externalData)
        -> TResultOrError<NCloud::NStorage::NRdma::IClientEndpointPtr> override
    {
        return Impl->StartEndpoint(
            std::move(host),
            port,
            std::move(handler),
            std::move(externalData));
    }

    void DumpHtml(IOutputStream& out) const override
    {
        Impl->DumpHtml(out);
    }

    [[nodiscard]] bool IsAlignedDataEnabled() const override
    {
        return Impl ? Impl->IsAlignedDataEnabled() : false;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TWarmupBSGroupConnectionsActor final
    : public NActors::TActorBootstrapped<TWarmupBSGroupConnectionsActor>
{
private:
    using TRequest = typename NCloud::NStorage::TEvHiveProxy::
        TEvListTabletBootInfoBackupsRequest;
    using TResponse = typename NCloud::NStorage::TEvHiveProxy::
        TEvListTabletBootInfoBackupsResponse;

private:
    NThreading::TPromise<void> Promise;
    const TDuration Timeout;
    const ui32 GroupsPerChannelToWarmup;

public:
    TWarmupBSGroupConnectionsActor(
            NThreading::TPromise<void> promise,
            TDuration timeout,
            ui32 groupsPerChannelToWarmup)
        : Promise(std::move(promise))
        , Timeout(timeout)
        , GroupsPerChannelToWarmup(groupsPerChannelToWarmup)
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        TThis::Become(&TThis::StateWork);

        auto req = std::make_unique<TRequest>();

        NCloud::Send(ctx, MakeHiveProxyServiceId(), std::move(req));
        ctx.Schedule(Timeout, new TEvents::TEvWakeup());
    }

private:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TResponse, HandleResponse);
            HFunc(TEvents::TEvWakeup, HandleTimeout);

            default:
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
                break;
        }
    }

    void HandleTimeout(
        const TEvents::TEvWakeup::TPtr& ev,
        const NActors::TActorContext& ctx)
    {
        Y_UNUSED(ev);
        LOG_WARN(
            ctx,
            TBlockStoreComponents::SERVICE,
            "TWarmupBSGroupConnectionsActor timed out while waiting for "
            "the TEvListTabletBootInfoBackupResponse");
        Promise.SetValue();
        Die(ctx);
    }

    void HandleResponse(const TResponse::TPtr& ev, const TActorContext& ctx)
    {
        Y_DEFER
        {
            Promise.SetValue();
            Die(ctx);
        };

        if (HasError(ev->Get()->GetError())) {
            LOG_ERROR(
                ctx,
                TBlockStoreComponents::SERVICE,
                "Can't list tablet boot info backups to warm up BS group "
                "connections: %s",
                FormatError(ev->Get()->GetError()).c_str());
            return;
        }

        auto tabletBootInfos = std::move(ev->Get()->TabletBootInfos);
        THashSet<ui64> groupIds;
        for (const auto& tabletBootInfo: tabletBootInfos) {
            for (const auto& channel:
                 tabletBootInfo.StorageInfoProto.GetChannels())
            {
                auto historyEntries =
                    channel.GetHistory() | std::views::reverse |
                    std::views::filter(
                        [&](const auto& el)
                        { return groupIds.insert(el.GetGroupID()).second; }) |
                    std::views::take(GroupsPerChannelToWarmup);
                for (const auto& historyEntry: historyEntries) {
                    NCloud::Send(
                        ctx,
                        NKikimr::MakeBlobStorageProxyID(
                            historyEntry.GetGroupID()),
                        std::make_unique<NKikimr::TEvBlobStorage::TEvStatus>(
                            TInstant::Max()));
                }
            }
        }

        LOG_INFO(
            ctx,
            TBlockStoreComponents::SERVICE,
            "Sent status messages to %zu groups in order to warm them up",
            groupIds.size());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TServerModuleFactories::TServerModuleFactories()
{
    LogbrokerServiceFactory = [](auto...)
    {
        return NLogbroker::CreateServiceStub();
    };

    IamClientFactory = [](auto...)
    {
        return NIamClient::CreateIamTokenClientStub();
    };

    EdsInstanceFetcherFactory = [](auto...)
    {
        return NDiscovery::CreateInstanceFetcherStub();
    };

    ComputeClientFactory = [](auto...)
    {
        return CreateComputeClientStub();
    };

    KmsClientFactory = [](auto...)
    {
        return CreateKmsClientStub();
    };

    RootKmsClientFactory = [](auto...)
    {
        return CreateRootKmsClientStub();
    };

    TraceServiceClientFactory = [](auto...)
    {
        return CreateTraceServiceClientStub();
    };

    SpdkFactory = [](auto...)
    {
        return TSpdkParts{
            .Env = NSpdk::CreateEnvStub(),
            .VhostCallbacks = {},
            .LogInitializer = {},
        };
    };

    RdmaClientFactory = NCloud::NBlockStore::NRdma::CreateRdmaClient;

    RdmaServerFactory = NCloud::NBlockStore::NRdma::CreateRdmaServer;

    NotifyServiceFactory = [](auto...)
    {
        return NNotify::CreateServiceStub();
    };

    LocalNVMeDeviceProviderFactory =
        [](NCloud::ILoggingServicePtr logging, const TString& uri)
    {
        Y_UNUSED(logging);

        TStringBuf path{uri};

        if (path.SkipPrefix("file://")) {
            return CreateFileNVMeDeviceProvider(ToString(path));
        }

        return CreateLocalNVMeDeviceProviderStub();
    };
}

////////////////////////////////////////////////////////////////////////////////

TBootstrapYdb::TBootstrapYdb(
        std::shared_ptr<NKikimr::TModuleFactories> moduleFactories,
        std::shared_ptr<TServerModuleFactories> serverModuleFactories,
        IDeviceHandlerFactoryPtr deviceHandlerFactory)
    : TBootstrapBase(std::move(deviceHandlerFactory))
    , ModuleFactories(std::move(moduleFactories))
    , ServerModuleFactories(std::move(serverModuleFactories))
{}

TBootstrapYdb::~TBootstrapYdb()
{}

TConfigInitializerCommonPtr TBootstrapYdb::InitConfigs(int argc, char** argv)
{
    auto options = std::make_shared<TOptionsYdb>();
    options->Parse(argc, argv);
    ConfigInitializer = std::make_shared<TConfigInitializerYdb>(std::move(options));
    return ConfigInitializer;
}

TProgramShouldContinue& TBootstrapYdb::GetShouldContinue()
{
    return ActorSystem
        ? ActorSystem->GetProgramShouldContinue()
        : ShouldContinue;
}

IStartable* TBootstrapYdb::GetActorSystem()        { return ActorSystem.Get(); }
IStartable* TBootstrapYdb::GetAsyncLogger()        { return AsyncLogger.get(); }
IStartable* TBootstrapYdb::GetStatsAggregator()    { return StatsAggregator.get(); }
IStartable* TBootstrapYdb::GetClientPercentiles()  { return ClientPercentiles.get(); }
IStartable* TBootstrapYdb::GetStatsUploader()      { return StatsUploader.get(); }
IStartable* TBootstrapYdb::GetYdbStorage()         { return AsStartable(YdbStorage); }
IStartable* TBootstrapYdb::GetLogbrokerService()   { return LogbrokerService.get(); }
IStartable* TBootstrapYdb::GetNotifyService()      { return NotifyService.get(); }
IStartable* TBootstrapYdb::GetIamTokenClient()     { return IamTokenClient.get(); }
IStartable* TBootstrapYdb::GetComputeClient()      { return ComputeClient.get(); }
IStartable* TBootstrapYdb::GetKmsClient()          { return KmsClient.get(); }
IStartable* TBootstrapYdb::GetRootKmsClient()      { return RootKmsClient.get(); }
ITraceSerializerPtr TBootstrapYdb::GetTraceSerializer()
{
    return TraceSerializer;
}

ITraceServiceClientPtr TBootstrapYdb::GetTraceServiceClient()
{
    return TraceServiceClient;
}

void TBootstrapYdb::InitConfigs()
{
    ConfigInitializer->InitKikimrConfig();
    ConfigInitializer->InitServerConfig();
    ConfigInitializer->InitEndpointConfig();
    ConfigInitializer->InitHostPerformanceProfile();
    ConfigInitializer->InitFeaturesConfig();
    ConfigInitializer->InitStorageConfig();
    ConfigInitializer->InitDiskRegistryProxyConfig();
    ConfigInitializer->InitDiagnosticsConfig();
    ConfigInitializer->InitStatsUploadConfig();
    ConfigInitializer->InitDiscoveryConfig();
    ConfigInitializer->InitSpdkEnvConfig();
    ConfigInitializer->InitLogbrokerConfig();
    ConfigInitializer->InitNotifyConfig();
    ConfigInitializer->InitIamClientConfig();
    ConfigInitializer->InitKmsClientConfig();
    ConfigInitializer->InitRootKmsConfig();
    ConfigInitializer->InitComputeClientConfig();
    ConfigInitializer->InitCellsConfig();
    ConfigInitializer->InitLocalNVMeConfig();
    ConfigInitializer->InitVolumeThrottlingConfig();
}

void TBootstrapYdb::InitSpdk()
{
    const bool needSpdkForInitiator =
        BootstrapConfig->ServerConfig->GetNvmfInitiatorEnabled();

    const bool needSpdkForTarget =
        BootstrapConfig->ServerConfig->GetNVMeEndpointEnabled() ||
        BootstrapConfig->ServerConfig->GetSCSIEndpointEnabled();

    const bool needSpdkForDiskAgent =
        BootstrapConfig->DiskAgentConfig->GetEnabled() &&
        BootstrapConfig->DiskAgentConfig->GetBackend() ==
            NProto::DISK_AGENT_BACKEND_SPDK;

    if (needSpdkForInitiator || needSpdkForTarget || needSpdkForDiskAgent) {
        auto spdkParts = ServerModuleFactories->SpdkFactory(
            BootstrapConfig->SpdkEnvConfig);
        Spdk = std::move(spdkParts.Env);
        VhostCallbacks = std::move(spdkParts.VhostCallbacks);
        SpdkLogInitializer = std::move(spdkParts.LogInitializer);

        STORAGE_INFO("Spdk initialized");
    }
}

void TBootstrapYdb::InitRdmaClient()
{
    try {
        if (BootstrapConfig->RdmaConfig->GetClientEnabled()) {
            RdmaClient = ServerModuleFactories->RdmaClientFactory(
                Logging,
                Monitoring,
                CreateRdmaClientConfig(*BootstrapConfig->RdmaConfig));

            STORAGE_INFO("RDMA client initialized");
        }
    } catch (...) {
        STORAGE_ERROR("Failed to initialize RDMA client: "
            << CurrentExceptionMessage().c_str());

        RdmaClient = nullptr;
        PostponedCriticalEvents.push_back(GetCriticalEventForRdmaError());
    }
}

void TBootstrapYdb::InitRdmaServer()
{
    auto rdmaConfig =
        std::make_shared<NCloud::NStorage::NRdma::TServerConfig>();

    RdmaServer = ServerModuleFactories->RdmaServerFactory(
        Logging,
        Monitoring,
        std::move(rdmaConfig));
}

void TBootstrapYdb::InitDiskAgentBackend()
{
    const auto& config = *StartupBlockstoreConfig->GetDiskAgentConfig();
    if (!config.GetEnabled()) {
        return;
    }

    if (config.GetBackend() == NProto::DISK_AGENT_BACKEND_SPDK) {
        Y_ABORT_UNLESS(Spdk, "SPDK backend should be already initialized");
    }

    Y_ABORT_IF(NvmeManager);
    Y_ABORT_IF(FileIOServiceProvider);
    Y_ABORT_IF(LocalStorageProvider);
    Y_ABORT_UNLESS(Logging);

    if (config.GetFileIOStatsEnabled()) {
        FileIOStatsRegistry = std::make_shared<TFileIOStatsRegistry>();
    }

    auto r =
        CreateDiskAgentBackendComponents(Logging, config, FileIOStatsRegistry);
    NvmeManager = std::move(r.NvmeManager);
    FileIOServiceProvider = std::move(r.FileIOServiceProvider);
    LocalStorageProvider = std::move(r.StorageProvider);

    STORAGE_INFO(
        "Disk Agent backend ("
        << NProto::EDiskAgentBackendType_Name(config.GetBackend())
        << ") initialized");
}

void TBootstrapYdb::InitKikimrService()
{
    InitConfigs();

    // Kikimr monitoring starts only with the actor system, after registration.
    // Serve /counters from a temporary listener until then, so a stalled
    // registration or config fetch is visible. See IStartupMonitoring.
    StartupMonitoring = CreateStartupMonitoring(
        Log,
        ConfigInitializer->KikimrConfig->GetMonitoringConfig(),
        "blockstore");

    // Publish RestartsCount here, EnableRestartsCountPublisher is off in the
    // actor system.
    if (auto error = PublishRestartsCount(
            ConfigInitializer->Options->RestartsCountFile,
            StartupMonitoring->GetCounters());
        HasError(error))
    {
        STORAGE_ERROR("Error updating restarts count: " << FormatError(error));
    }

    // Defer YAML-dependent file loading until the startup snapshot is ready.
    NStorage::TManuallyPreemptedVolumesPtr preemptedVolumes;
    if (!ConfigInitializer->GetDynamicYamlConfigurationStaticallyEnabled()) {
        preemptedVolumes = NStorage::CreateManuallyPreemptedVolumes(
            ConfigInitializer->StorageConfig,
            Log,
            PostponedCriticalEvents);
    }

    const auto& cert = ConfigInitializer->StorageConfig->GetNodeRegistrationCert();

    NCloud::NStorage::TNodeRegistrationSettings settings {
        .MaxAttempts =
            ConfigInitializer->StorageConfig->GetNodeRegistrationMaxAttempts(),
        .ErrorTimeout = ConfigInitializer->StorageConfig->GetNodeRegistrationErrorTimeout(),
        .NodeRegistrationTimeout =
            ConfigInitializer->StorageConfig->GetNodeRegistrationTimeout(),
        .LoadConfigsFromCmsRetryMinDelay = ConfigInitializer->StorageConfig->GetLoadConfigsFromCmsRetryMinDelay(),
        .LoadConfigsFromCmsRetryMaxDelay = ConfigInitializer->StorageConfig->GetLoadConfigsFromCmsRetryMaxDelay(),
        .LoadConfigsFromCmsTotalTimeout = ConfigInitializer->StorageConfig->GetLoadConfigsFromCmsTotalTimeout(),
        .PathToGrpcCaFile = ConfigInitializer->StorageConfig->GetNodeRegistrationRootCertsFile(),
        .PathToGrpcCertFile = cert.CertFile,
        .PathToGrpcPrivateKeyFile = cert.CertPrivateKeyFile,
        .NodeRegistrationToken = ConfigInitializer->StorageConfig->GetNodeRegistrationToken(),
        .NodeType = ConfigInitializer->StorageConfig->GetNodeType(),
    };

    auto nodeLabels = GetLabels(
        ConfigInitializer->StorageConfig->GetConfigDispatcherSettings(),
        ConfigInitializer->StorageConfig->GetSchemeShardDir(),
        ConfigInitializer->StorageConfig->GetNodeType());
    NCloud::NStorage::TRegisterDynamicNodeOptions registerOpts{
        .Domain = ConfigInitializer->Options->Domain,
        .SchemeShardDir = ConfigInitializer->StorageConfig->GetSchemeShardDir(),
        .NodeBrokerAddress = ConfigInitializer->Options->NodeBrokerAddress,
        .NodeBrokerPort = ConfigInitializer->Options->NodeBrokerPort,
        .NodeBrokerSecurePort = ConfigInitializer->Options->NodeBrokerSecurePort,
        .UseNodeBrokerSsl = ConfigInitializer->Options->UseNodeBrokerSsl ||
                            ConfigInitializer->StorageConfig->GetNodeRegistrationUseSsl(),
        .InterconnectPort = ConfigInitializer->Options->InterconnectPort,
        .LoadCmsConfigs = ConfigInitializer->Options->LoadCmsConfigs,
        .Settings = std::move(settings),
        .Labels = std::move(nodeLabels),
    };

    const bool emergencyMode =
        ConfigInitializer->StorageConfig->GetHiveProxyFallbackMode() ||
        ConfigInitializer->StorageConfig->GetSSProxyFallbackMode();
    if (emergencyMode &&
        ConfigInitializer->StorageConfig
            ->GetDontPassSchemeShardDirWhenRegisteringNodeInEmergencyMode())
    {
        registerOpts.SchemeShardDir = "";
    }

    if (ConfigInitializer->Options->LocationFile) {
        NProto::TLocation location;
        ParseProtoTextFromFile(ConfigInitializer->Options->LocationFile, location);

        registerOpts.DataCenter = location.GetDataCenter();
        ConfigInitializer->Rack = location.GetRack();
    }

    ConfigInitializer->InitDiskAgentConfig();

    ConfigInitializer->InitRdmaConfig();
    STORAGE_INFO(
        "Static RDMA config initialized from "
        << (ConfigInitializer->Options->RdmaConfig ? "file" : "legacy fields"));

    auto staticBlockstoreConfig = ConfigInitializer->GetCurrentBlockstoreConfig();
    registerOpts.UseYamlConfig =
        ConfigInitializer->GetDynamicYamlConfigurationStaticallyEnabled();

    const bool privateDatabaseConfigEnabled =
        IsPrivateDatabaseConfigEnabled(
            ConfigInitializer->GetDynamicYamlConfigurationStaticallyEnabled(),
            ConfigInitializer->Options->TemporaryServer);
    if (privateDatabaseConfigEnabled) {
        registerOpts.PrivateDatabaseConfigParser =
            CreateBlockstoreOpaqueConfigParser();

        const auto& deniedConfigNames =
            staticBlockstoreConfig.GetStorageService()
                .GetConfigDispatcherSettings()
                .GetDenyList()
                .GetNames();
        if (FindPtr(deniedConfigNames, "PrivateDatabaseConfigItem")) {
            STORAGE_WARN(
                "ConfigsDispatcher will not deliver PrivateDatabaseConfig "
                "updates because ConfigDispatcherSettings.DenyList explicitly "
                "contains PrivateDatabaseConfigItem; startup "
                "PrivateDatabaseConfig loading remains enabled");
        }
    }

    STORAGE_INFO("Configs initialized");

    auto registrant =
        CreateNodeRegistrant(ConfigInitializer->KikimrConfig, registerOpts, Log);

    auto [nodeId, scopeId, cmsConfig] = RegisterDynamicNode(
        ConfigInitializer->KikimrConfig,
        registerOpts,
        std::move(registrant),
        *StartupMonitoring->GetBootstrapCounters(),
        Log);

    NProto::TBlockstoreConfig cmsBlockstoreConfig;
    NConfig::TConfigPreparationDiagnostics
        cmsBlockstoreConfigPreparationDiagnostics;
    TString startupRejectedSectionsReason;

    if (cmsConfig) {
        if (ConfigInitializer->GetDynamicYamlConfigurationStaticallyEnabled()) {
            STORAGE_INFO(
                "Received CMS configuration for YAML mode; "
                "PrivateDatabaseConfig: "
                << (cmsConfig->PrivateDatabaseConfig ? "yes" : "no"));
        }

        if (privateDatabaseConfigEnabled && cmsConfig->PrivateDatabaseConfig) {
            auto [config, error] =
                ExtractBlockstoreConfig(*cmsConfig->PrivateDatabaseConfig);
            if (HasError(error)) {
                ReportGetConfigsFromCmsYamlParseError(
                    TStringBuilder()
                    << error.GetMessage()
                    << ". Starting without dynamic PrivateDatabaseConfig.");
            } else {
                try {
                    auto report =
                        PrepareDynamicConfigSectionsUpdate(config, nullptr, {});
                    startupRejectedSectionsReason =
                        ReportStartupConfigSectionsIssues(report, Log);
                    cmsBlockstoreConfigPreparationDiagnostics =
                        std::move(report.Diagnostics);
                    cmsBlockstoreConfig = std::move(config);
                } catch (...) {
                    ReportDynamicConfigError(
                        TStringBuilder()
                        << "Failed to prepare startup PrivateDatabaseConfig: "
                        << CurrentExceptionMessage()
                        << ". Starting without dynamic PrivateDatabaseConfig.");
                }
            }
        }

        ConfigInitializer->ApplyCMSConfigs(std::move(cmsConfig->AppConfig));
    }

    // If no --rdma-file provided, InitRdmaConfig should be called after
    // InitDiskAgentConfig, InitServerConfig and ApplyCMSConfigs
    // to backport legacy RDMA config
    if (!ConfigInitializer->Options->RdmaConfig) {
        ConfigInitializer->InitRdmaConfig();
        if (ConfigInitializer->RdmaConfig->GetConfigProto().SerializeAsString() !=
            staticBlockstoreConfig.GetRdma().SerializeAsString())
        {
            STORAGE_INFO(
                "RDMA config updated from legacy fields after applying CMS "
                "configs");
        }
    }

    STORAGE_INFO("CMS configs initialized");

    NProto::TBlockstoreConfig startupBlockstoreConfigProto;
    NConfig::TConfigPreparationDiagnostics
        cmsBlockstoreConfigNormalizationDiagnostics;
    if (ConfigInitializer->GetDynamicYamlConfigurationStaticallyEnabled()) {
        TBlockstoreConfigExtraParameters extraParameters;
        extraParameters.DiskAgent.Rack = ConfigInitializer->DiskAgentConfig->GetRack();
        extraParameters.DiskAgent.NetworkMbitThroughput =
            ConfigInitializer->DiskAgentConfig->GetNetworkMbitThroughput();

        auto startupConfig = MakeStartupBlockstoreConfig(
            staticBlockstoreConfig,
            cmsBlockstoreConfig,
            ConfigInitializer->StorageConfigControls,
            std::move(extraParameters));
        startupBlockstoreConfigProto = std::move(startupConfig.Proto);
        StartupBlockstoreConfig = std::move(startupConfig.Config);
        cmsBlockstoreConfigNormalizationDiagnostics =
            std::move(startupConfig.NormalizationDiagnostics);

        LogIgnoredDynamicFields(
            Log,
            cmsBlockstoreConfigNormalizationDiagnostics);

        StartupBlockstoreConfig->GetStorageConfig()->UpdateControlsDefaults();

        STORAGE_INFO(
            (startupConfig.HasDynamicOverrides
                 ? "Applied startup PrivateDatabaseConfig"
                 : "No startup PrivateDatabaseConfig applied; "
                   "using configuration after CMS"));
    } else {
        startupBlockstoreConfigProto =
            ConfigInitializer->GetCurrentBlockstoreConfig();
        StartupBlockstoreConfig = MakeBlockstoreConfig(
            startupBlockstoreConfigProto,
            *ConfigInitializer->StorageConfig,
            *ConfigInitializer->DiskAgentConfig);
    }

    auto configHolder =
        InitializeBlockstoreConfigProvider(StartupBlockstoreConfig);
    BlockstoreConfigGetter = configHolder;

    // Bind common consumers to the same snapshot as YDB services and actors.
    SetBootstrapConfig({
        .ServerConfig = StartupBlockstoreConfig->GetServerConfig(),
        .EndpointConfig = StartupBlockstoreConfig->GetEndpointConfig(),
        .DiagnosticsConfig = StartupBlockstoreConfig->GetDiagnosticsConfig(),
        .DiskAgentConfig = StartupBlockstoreConfig->GetDiskAgentConfig(),
        .RdmaConfig = StartupBlockstoreConfig->GetRdmaConfig(),
        .CellsConfig = StartupBlockstoreConfig->GetCellsConfig(),
        .SpdkEnvConfig = StartupBlockstoreConfig->GetSpdkEnvConfig(),
        .DiscoveryConfig = StartupBlockstoreConfig->GetDiscoveryServiceConfig(),
        .UseNonreplicatedRdmaActor =
            StartupBlockstoreConfig->GetStorageConfig()
                ->GetUseNonreplicatedRdmaActor(),
        .InactiveClientsTimeout =
            StartupBlockstoreConfig->GetStorageConfig()
                ->GetInactiveClientsTimeout(),
    });

    if (ConfigInitializer->GetDynamicYamlConfigurationStaticallyEnabled()) {
        preemptedVolumes = NStorage::CreateManuallyPreemptedVolumes(
            StartupBlockstoreConfig->GetStorageConfig(),
            Log,
            PostponedCriticalEvents);
        SetGrpcThreadsLimit(
            StartupBlockstoreConfig->GetServerConfig()->GetGrpcThreadsLimit());
    }

    STORAGE_INFO("Aggregate Blockstore config initialized");

    auto logging = std::make_shared<TLoggingProxy>();
    TraceSerializer = CreateTraceSerializer(
        logging,
        "BLOCKSTORE_TRACE",
        NLwTraceMonPage::TraceManager(false));

    STORAGE_INFO("TraceSerializer initialized");

    auto monitoring = std::make_shared<TMonitoringProxy>();
    Logging = logging;
    Monitoring = monitoring;

    std::shared_ptr<TFakeRdmaClientProxy> fakeRdmaClientProxy;
    if (StartupBlockstoreConfig->GetServerConfig()->GetUseFakeRdmaClient() &&
        StartupBlockstoreConfig->GetRdmaConfig()->GetClientEnabled())
    {
        fakeRdmaClientProxy = std::make_shared<TFakeRdmaClientProxy>();
        RdmaClient = fakeRdmaClientProxy;

        STORAGE_INFO("Fake RDMA client initialized");
    } else {
        InitRdmaClient();
    }

    VolumeStats = CreateVolumeStats(
        monitoring,
        StartupBlockstoreConfig->GetDiagnosticsConfig(),
        StartupBlockstoreConfig->GetStorageConfig()->GetInactiveClientsTimeout(),
        EVolumeStatsType::EServerStats,
        Timer);

    ClientPercentiles = CreateClientPercentileCalculator(logging);

    STORAGE_INFO("ClientPercentiles initialized");

    StatsAggregator = CreateStatsAggregator(
        Timer,
        BackgroundScheduler,
        logging,
        monitoring,
        [percentiles = ClientPercentiles](
            NMonitoring::TDynamicCountersPtr updatedCounters,
            NMonitoring::TDynamicCountersPtr baseCounters)
        {
            percentiles->CalculatePercentiles(updatedCounters);
            UpdateClientStats(
                std::move(updatedCounters),
                std::move(baseCounters));
        });

    STORAGE_INFO("StatsAggregator initialized");

    IamTokenClient = ServerModuleFactories->IamClientFactory(
        StartupBlockstoreConfig->GetIamClientConfig(),
        logging,
        Scheduler,
        Timer);

    auto statsConfig = StartupBlockstoreConfig->GetYdbStatsConfig();
    if (statsConfig->IsValid() && !ConfigInitializer->Options->TemporaryServer) {
        YdbStorage = NYdbStats::CreateYdbStorage(
            statsConfig,
            logging,
            Scheduler,
            IamTokenClient);
        StatsUploader = NYdbStats::CreateYdbVolumesStatsUploader(
            statsConfig,
            logging,
            YdbStorage,
            NYdbStats::TYDBTableSchemes(
                statsConfig->GetStatsTableTtl(),
                statsConfig->GetArchiveStatsTableTtl()));
    } else {
        StatsUploader = NYdbStats::CreateVolumesStatsUploaderStub();
    }

    STORAGE_INFO("StatsUploader initialized");

    ComputeClient = ServerModuleFactories->ComputeClientFactory(
        *StartupBlockstoreConfig->GetComputeClientConfig(),
        logging);

    KmsClient = ServerModuleFactories->KmsClientFactory(
        *StartupBlockstoreConfig->GetKmsClientConfig(),
        logging);

    KmsKeyProvider = CreateKmsKeyProvider(
        Executor,
        IamTokenClient,
        ComputeClient,
        KmsClient);

    STORAGE_INFO("KmsKeyProvider initialized");

    RootKmsClient = ServerModuleFactories->RootKmsClientFactory(
        *StartupBlockstoreConfig->GetRootKmsConfig(),
        logging);

    RootKmsKeyProvider = CreateRootKmsKeyProvider(
        RootKmsClient,
        StartupBlockstoreConfig->GetRootKmsConfig()->GetKeyId());

    STORAGE_INFO("RootKmsKeyProvider initialized");

    auto discoveryConfig = StartupBlockstoreConfig->GetDiscoveryServiceConfig();
    if (discoveryConfig->GetConductorGroups()
            || discoveryConfig->GetInstanceListFile()
            || discoveryConfig->GetEdsEndpoint())
    {
        auto banList = discoveryConfig->GetBannedInstanceListFile()
            ? CreateBanList(discoveryConfig, logging, monitoring)
            : CreateBanListStub();
        auto staticFetcher = discoveryConfig->GetInstanceListFile()
            ? CreateStaticInstanceFetcher(
                discoveryConfig,
                logging,
                monitoring
            )
            : CreateInstanceFetcherStub();
        auto conductorFetcher = discoveryConfig->GetConductorGroups()
            ? CreateConductorInstanceFetcher(
                discoveryConfig,
                logging,
                monitoring,
                Timer,
                Scheduler
            )
            : CreateInstanceFetcherStub();
        auto edsFetcher = discoveryConfig->GetEdsEndpoint()
            ? ServerModuleFactories->EdsInstanceFetcherFactory(
                discoveryConfig->GetConfig()->GetEds(),
                logging,
                monitoring
            )
            : CreateInstanceFetcherStub();

        auto healthChecker = CreateHealthChecker(
                discoveryConfig,
                logging,
                monitoring,
                CreateInsecurePingClient(),
                CreateSecurePingClient(
                    StartupBlockstoreConfig->GetServerConfig()
                        ->GetRootCertsFile())
        );

        auto balancingPolicy = CreateBalancingPolicy();

        DiscoveryService = CreateDiscoveryService(
            discoveryConfig,
            Timer,
            Scheduler,
            logging,
            monitoring,
            std::move(banList),
            std::move(staticFetcher),
            std::move(conductorFetcher),
            std::move(edsFetcher),
            std::move(healthChecker),
            std::move(balancingPolicy)
        );
    } else {
        DiscoveryService = CreateDiscoveryServiceStub(
            FQDNHostName(),
            discoveryConfig->GetConductorInstancePort(),
            discoveryConfig->GetConductorSecureInstancePort()
        );
    }

    STORAGE_INFO("DiscoveryService initialized");

    if (StartupBlockstoreConfig->GetDiagnosticsConfig()->GetUseAsyncLogger()) {
        AsyncLogger = CreateAsyncLogger(HandleLogWriteError);

        STORAGE_INFO("AsyncLogger initialized");
    }

    InitSpdk();

    InitDiskAgentBackend();

    Allocator = CreateCachingAllocator(
        Spdk ? Spdk->GetAllocator() : TDefaultAllocator::Instance(),
        StartupBlockstoreConfig->GetDiskAgentConfig()->GetPageSize(),
        StartupBlockstoreConfig->GetDiskAgentConfig()->GetMaxPageCount(),
        StartupBlockstoreConfig->GetDiskAgentConfig()->GetPageDropSize());

    STORAGE_INFO("Allocator initialized");

    InitProfileLog();

    STORAGE_INFO("ProfileLog initialized");

    StatsFetcher = NCloud::NStorage::BuildStatsFetcher(
        StartupBlockstoreConfig->GetDiagnosticsConfig()->GetStatsFetcherType(),
        StartupBlockstoreConfig->GetDiagnosticsConfig()->GetCpuWaitFilename(),
        Log,
        LongRunningTaskExecutor);

    STORAGE_INFO("StatsFetcher initialized");

    BlockDigestGeneratorFactory = NStorage::CreateBlockDigestGeneratorFactory();
    BlockDigestGenerator =
        BlockDigestGeneratorFactory->CreateBlockDigestGenerator(
            *StartupBlockstoreConfig->GetStorageConfig());

    STORAGE_INFO("DigestGenerator initialized");

    LogbrokerService = ServerModuleFactories->LogbrokerServiceFactory(
        StartupBlockstoreConfig->GetLogbrokerConfig(),
        logging);

    STORAGE_INFO("LogbrokerService initialized");

    NotifyService = ServerModuleFactories->NotifyServiceFactory(
        StartupBlockstoreConfig->GetNotifyConfig(),
        IamTokenClient,
        logging);

    STORAGE_INFO("NotifyService initialized");

    PartitionBudgetManager =
        std::make_shared<NStorage::TPartitionBudgetManager>(
            StartupBlockstoreConfig->GetStorageConfig());

    STORAGE_INFO("PartitionBudgetManager initialized")

    if (StartupBlockstoreConfig->GetLocalNVMeConfig()->GetDevicesSourceUri()) {
        LocalNVMeDeviceProvider =
            ServerModuleFactories->LocalNVMeDeviceProviderFactory(
                logging,
                StartupBlockstoreConfig->GetLocalNVMeConfig()
                    ->GetDevicesSourceUri());

        LocalNVMeService = CreateLocalNVMeService(
            StartupBlockstoreConfig->GetLocalNVMeConfig(),
            logging,
            Monitoring,
            LocalNVMeDeviceProvider,
            NvmeManager,
            Executor,
            LongRunningTaskExecutor);
    } else {
        LocalNVMeDeviceProvider = CreateLocalNVMeDeviceProviderStub();
        LocalNVMeService = CreateLocalNVMeServiceStub();
    }

    STORAGE_INFO("Local NVMe service initialized");

    const bool temporaryServer = ConfigInitializer->Options->TemporaryServer;

    const bool isHiveLocalServiceEnabled =
        !temporaryServer &&
        !StartupBlockstoreConfig->GetStorageConfig()->GetDisableLocalService() &&
        !ConfigInitializer->HostPerformanceProfile.IsTightServiceMemoryPlatform;

    NStorage::TServerActorSystemArgs args;
    args.ModuleFactories = ModuleFactories;
    args.NodeId = nodeId;
    args.ScopeId = scopeId;
    args.AppConfig = ConfigInitializer->KikimrConfig;
    // Reuse counters created by startup monitoring
    args.StartupCounters = StartupMonitoring->GetCounters();
    args.StaticBlockstoreConfigProto = std::move(staticBlockstoreConfig);
    args.CmsBlockstoreConfig = std::move(cmsBlockstoreConfig);
    args.CmsBlockstoreConfigPreparationDiagnostics =
        std::move(cmsBlockstoreConfigPreparationDiagnostics);
    args.CmsBlockstoreConfigNormalizationDiagnostics =
        std::move(cmsBlockstoreConfigNormalizationDiagnostics);
    args.StartupRejectedSectionsReason =
        std::move(startupRejectedSectionsReason);
    args.StartupBlockstoreConfigProto = std::move(startupBlockstoreConfigProto);
    args.StartupBlockstoreConfig = StartupBlockstoreConfig;
    args.ConfigHolder = std::move(configHolder);
    args.AsyncLogger = AsyncLogger;
    args.StatsAggregator = StatsAggregator;
    args.StatsUploader = StatsUploader;
    args.DiscoveryService = DiscoveryService;
    args.Spdk = Spdk;
    args.Allocator = Allocator;
    args.LocalStorageProvider = LocalStorageProvider;
    args.ProfileLog = ProfileLog;
    args.BlockDigestGeneratorFactory = BlockDigestGeneratorFactory;
    args.BlockDigestGenerator = BlockDigestGenerator;
    args.TraceSerializer = TraceSerializer;
    args.LogbrokerService = LogbrokerService;
    args.NotifyService = NotifyService;
    args.VolumeStats = VolumeStats;
    args.StatsFetcher = StatsFetcher;
    args.RdmaServer = nullptr;
    args.RdmaClient = RdmaClient;
    args.Logging = logging;
    args.PreemptedVolumes = std::move(preemptedVolumes);
    args.NvmeManager = NvmeManager;
    args.UserCounterProviders = {VolumeStats->GetUserCounters()};
    args.IsDiskRegistrySpareNode = [&] {
            if (isHiveLocalServiceEnabled || temporaryServer) {
                return false;
            }

            const auto& nodes = StartupBlockstoreConfig->GetStorageConfig()
                                    ->GetKnownSpareNodes();
            const auto& fqdn = FQDNHostName();
            const ui32 p = StartupBlockstoreConfig->GetStorageConfig()
                               ->GetSpareNodeProbability();

            return FindPtr(nodes, fqdn) || CityHash64(fqdn) % 100 < p;
        }();
    args.VolumeBalancerSwitch = VolumeBalancerSwitch;
    args.EndpointEventHandler = EndpointEventHandler;
    args.RootKmsKeyProvider = RootKmsKeyProvider;
    args.TemporaryServer = temporaryServer;
    if (StartupBlockstoreConfig->GetCellsConfig()->GetCellsEnabled()) {
        args.CellId = StartupBlockstoreConfig->GetCellsConfig()->GetCellId();
    }
    args.BackgroundThreadPool = BackgroundThreadPool;
    args.PartitionBudgetManager = PartitionBudgetManager;
    args.LocalNVMeService = LocalNVMeService;
    args.IsHiveLocalServiceEnabled = isHiveLocalServiceEnabled;

    ActorSystem = NStorage::CreateActorSystem(args);

    if (args.IsDiskRegistrySpareNode) {
        STORAGE_INFO("The host configured as a spare node for Disk Registry");
    }

    STORAGE_INFO("ActorSystem initialized");

    logging->Init(ActorSystem);
    monitoring->Init(ActorSystem);

    if (fakeRdmaClientProxy) {
        fakeRdmaClientProxy->Init(ActorSystem);
    }

    if (args.IsDiskRegistrySpareNode) {
        auto rootGroup = Monitoring->GetCounters()
            ->GetSubgroup("counters", "blockstore");

        auto serverGroup = rootGroup->GetSubgroup("component", "server");
        auto isSpareNode = serverGroup->GetCounter("IsSpareNode", false);
        *isSpareNode = 1;
    }

    TraceServiceClient = ServerModuleFactories->TraceServiceClientFactory(
        StartupBlockstoreConfig->GetDiagnosticsConfig()
            ->GetOpentelemetryTraceConfig()
            .GetClientConfig(),
        logging);

    STORAGE_INFO("Trace service client initialized");

    auto& probes = NLwTraceMonPage::ProbeRegistry();
    probes.AddProbesList(LWTRACE_GET_PROBES(BLOCKSTORE_STORAGE_PROVIDER));
    probes.AddProbesList(LWTRACE_GET_PROBES(BLOBSTORAGE_PROVIDER));
    probes.AddProbesList(LWTRACE_GET_PROBES(TABLET_FLAT_PROVIDER));
    probes.AddProbesList(LWTRACE_GET_PROBES(STORAGE_RDMA_PROVIDER));
    InitLWTrace(
        StartupBlockstoreConfig->GetDiagnosticsConfig()
            ->GetOpentelemetryTraceConfig()
            .GetServiceName());

    STORAGE_INFO("LWTrace initialized");

    SpdkLog = Logging->CreateLog("BLOCKSTORE_SPDK");
    if (SpdkLogInitializer) {
        SpdkLogInitializer(SpdkLog);
    }

    const auto& config =
        StartupBlockstoreConfig->GetServerConfig()->GetKikimrServiceConfig()
            ? *StartupBlockstoreConfig->GetServerConfig()
                   ->GetKikimrServiceConfig()
            : NProto::TKikimrServiceConfig();

    Service = CreateKikimrService(ActorSystem, config);
}

void TBootstrapYdb::InitAuthService()
{
    if (ActorSystem) {
        Service = CreateAuthService(
            std::move(Service),
            CreateKikimrAuthProvider(ActorSystem));

        STORAGE_INFO("AuthService initialized");
    }
}

void TBootstrapYdb::WarmupBSGroupConnections()
{
    if (!StartupBlockstoreConfig ||
        !StartupBlockstoreConfig->GetStorageConfig()
             ->GetTabletBootInfoBackupFilePath())
    {
        return;
    }

    auto promise = NThreading::NewPromise<void>();
    auto future = promise.GetFuture();

    ActorSystem->Register(std::make_unique<TWarmupBSGroupConnectionsActor>(
        std::move(promise),
        StartupBlockstoreConfig->GetStorageConfig()
            ->GetWarmupBSGroupConnectionsTimeout(),
        StartupBlockstoreConfig->GetStorageConfig()
            ->GetBSGroupsPerChannelToWarmup()));

    future.Wait();
}

void TBootstrapYdb::InitRdmaRequestServer()
{
    auto rdmaConfig = NCloud::NStorage::NRdma::CreateServerConfigPtr(
        BootstrapConfig->RdmaConfig->GetServer());

    RdmaRequestServer = ServerModuleFactories->RdmaServerFactory(
        Logging,
        Monitoring,
        std::move(rdmaConfig));
}

void TBootstrapYdb::SetupCellManager()
{
    const auto& cellsConfig = BootstrapConfig->CellsConfig;
    if (!cellsConfig->GetCellsEnabled()) {
        CellManager = NCells::CreateCellManagerStub(Service);
        return;
    }

    NIcV2::IServicePtr icV2Service;
    if (!ConfigInitializer->Options->TemporaryServer &&
        cellsConfig->GetIcV2Config().GetEnabled())
    {
        IcV2DnsThreadPool = CreateThreadPool("ICV2Dns", 1);
        auto resolver = NCloud::NIcV2::CreateAddressResolver(
            ActorSystem,
            IcV2DnsThreadPool);
        IcV2AddressResolver = resolver;
        auto [service, error] = NIcV2::CreateService(
            cellsConfig,
            Service,
            std::move(resolver),
            Timer,
            Scheduler,
            Logging,
            NIcV2::CreateIcV2Counters(Monitoring->GetCounters()));
        Y_ENSURE(
            !HasError(error),
            "IC V2 initialization failed: " << FormatError(error));
        icV2Service = std::move(service);
    }

    const auto& grpcConfig = cellsConfig->GetGrpcClientConfig();
    TVector<NCloud::TCertificateFiles> certList{{
        .PrivateKeyPath = grpcConfig.GetCertPrivateKeyFile(),
        .CertChainPath = grpcConfig.GetCertFile(),
    }};

    NCloud::ICertificateProviderPtr cellCertProvider;
    if (!grpcConfig.GetSecurePort()) {
        cellCertProvider = CreateCertificateProviderStub();
    } else {
        Y_ENSURE(
            certList || grpcConfig.GetRootCertsFile(),
            "Secure cells port is configured without certificates");

        cellCertProvider = CreateCertificateProvider(
            CertificateWatcher,
            grpcConfig.GetRootCertsFile(),
            std::move(certList));
    }

    CellsRdmaTaskQueue =
        cellsConfig->GetRdmaTransportWorkers()
            ? CreateThreadPool("CELLS", cellsConfig->GetRdmaTransportWorkers())
            : CreateTaskQueueStub();

    CellManager = CreateCellManager(
        cellsConfig,
        Timer,
        Scheduler,
        Logging,
        Monitoring,
        GetTraceSerializer(),
        ServerStats,
        std::move(cellCertProvider),
        RdmaClient,
        CellsRdmaTaskQueue,
        icV2Service,
        Service);
    IcV2Service = std::move(icV2Service);
}

void TBootstrapYdb::SetupCellProxy()
{
    if (!ActorSystem) {
        STORAGE_INFO(
            "CellProxy initialization skipped: ActorSystem is not available");
        return;
    }

    ActorSystem->Send(
        NStorage::MakeCellProxyServiceId(),
        std::make_unique<NStorage::TEvCellProxy::TEvInitializeRequest>(
            CellManager));
}

void TBootstrapYdb::SetupCellMonitoringActor()
{
    if (CellManager && ActorSystem &&
        BootstrapConfig->CellsConfig->GetCellsEnabled())
    {
        ActorSystem->Send(
            NStorage::MakeStorageServiceId(),
            std::make_unique<
                NStorage::TEvServicePrivate::TEvInitializeCellInboundActivity>(
                CellManager->GetInboundActivity()));
        ActorSystem->Register(NCells::CreateCellsMonActor(
            CellManager,
            BootstrapConfig->DiagnosticsConfig));
    }
}

IBlockStorePtr TBootstrapYdb::WrapServiceForInterCellForward(
    IBlockStorePtr authorized,
    IBlockStorePtr trusted)
{
    auto service = NCells::CreateCellForwardService(
        std::move(authorized),
        std::move(trusted),
        Logging);

    STORAGE_INFO("CellForwardService initialized");

    return service;
}

}   // namespace NCloud::NBlockStore::NServer
