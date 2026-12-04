#include "blockstore_config_management.h"

#include "sections_update.h"

#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/config/runtime_config.h>

#include <util/system/yassert.h>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

// The private IBlockstoreConfig implementation and owner of its runtime
// wrappers and protobuf sections.
class TBlockstoreConfigImpl final: public IBlockstoreConfig
{
public:
    TBlockstoreConfigImpl(
        const NProto::TBlockstoreConfig& config,
        NFeatures::TFeaturesConfigPtr featuresConfig,
        NStorage::TStorageServiceConfigPtr storageServiceConfig,
        NStorage::TStorageConfigPtr storageConfig,
        NStorage::TDiskAgentConfigPtr diskAgentConfig);

    const NServer::TServerAppConfigPtr& GetServerConfig() const override;

    const NStorage::TStorageServiceConfigPtr&
    GetStorageServiceConfig() const override;
    const NFeatures::TFeaturesConfigPtr& GetFeaturesConfig() const override;

    const NStorage::TStorageConfigPtr& GetStorageConfig() const override;

    const TDiagnosticsConfigPtr& GetDiagnosticsConfig() const override;

    const NDiscovery::TDiscoveryConfigPtr&
    GetDiscoveryServiceConfig() const override;

    const NClient::TClientAppConfigPtr& GetEndpointConfig() const override;

    const NStorage::TDiskAgentConfigPtr& GetDiskAgentConfig() const override;

    const NStorage::TDiskRegistryProxyConfigPtr&
    GetDiskRegistryProxyConfig() const override;

    const NSpdk::TSpdkEnvConfigPtr& GetSpdkEnvConfig() const override;

    const NRdma::TRdmaConfigPtr& GetRdmaConfig() const override;

    const NYdbStats::TYdbStatsConfigPtr& GetYdbStatsConfig() const override;

    const NLogbroker::TLogbrokerConfigPtr& GetLogbrokerConfig() const override;

    const NNotify::TNotifyConfigPtr& GetNotifyConfig() const override;

    const NIamClient::TIamClientConfigPtr& GetIamClientConfig() const override;

    const TGrpcClientConfigPtr& GetKmsClientConfig() const override;

    const TGrpcClientConfigPtr& GetComputeClientConfig() const override;

    const TRootKmsConfigPtr& GetRootKmsConfig() const override;

    const NCells::TCellsConfigPtr& GetCellsConfig() const override;

    const TLocalNVMeConfigPtr& GetLocalNVMeConfig() const override;

    const TVolumeThrottlingConfigPtr&
    GetVolumeThrottlingConfig() const override;

private:
    const NServer::TServerAppConfigPtr ServerConfig;
    const NStorage::TStorageServiceConfigPtr StorageServiceConfig;
    const NFeatures::TFeaturesConfigPtr FeaturesConfig;
    const NStorage::TStorageConfigPtr StorageConfig;
    const TDiagnosticsConfigPtr DiagnosticsConfig;
    const NDiscovery::TDiscoveryConfigPtr DiscoveryServiceConfig;
    const NClient::TClientAppConfigPtr EndpointConfig;
    const NStorage::TDiskAgentConfigPtr DiskAgentConfig;
    const NStorage::TDiskRegistryProxyConfigPtr DiskRegistryProxyConfig;
    const NSpdk::TSpdkEnvConfigPtr SpdkEnvConfig;
    const NRdma::TRdmaConfigPtr RdmaConfig;
    const NYdbStats::TYdbStatsConfigPtr YdbStatsConfig;
    const NLogbroker::TLogbrokerConfigPtr LogbrokerConfig;
    const NNotify::TNotifyConfigPtr NotifyConfig;
    const NIamClient::TIamClientConfigPtr IamClientConfig;
    const TGrpcClientConfigPtr KmsClientConfig;
    const TGrpcClientConfigPtr ComputeClientConfig;
    const TRootKmsConfigPtr RootKmsConfig;
    const NCells::TCellsConfigPtr CellsConfig;
    const TLocalNVMeConfigPtr LocalNVMeConfig;
    const TVolumeThrottlingConfigPtr VolumeThrottlingConfig;
};

TBlockstoreConfigImpl::TBlockstoreConfigImpl(
    const NProto::TBlockstoreConfig& config,
    NFeatures::TFeaturesConfigPtr featuresConfig,
    NStorage::TStorageServiceConfigPtr storageServiceConfig,
    NStorage::TStorageConfigPtr storageConfig,
    NStorage::TDiskAgentConfigPtr diskAgentConfig)
    : ServerConfig(
          std::make_shared<NServer::TServerAppConfig>(config.GetServer()))
    , StorageServiceConfig(std::move(storageServiceConfig))
    , FeaturesConfig(std::move(featuresConfig))
    , StorageConfig(std::move(storageConfig))
    , DiagnosticsConfig(
          std::make_shared<TDiagnosticsConfig>(config.GetDiagnostics()))
    , DiscoveryServiceConfig(
          std::make_shared<NDiscovery::TDiscoveryConfig>(
              config.GetDiscoveryService()))
    , EndpointConfig(
          std::make_shared<NClient::TClientAppConfig>(config.GetEndpoint()))
    , DiskAgentConfig(std::move(diskAgentConfig))
    , DiskRegistryProxyConfig(
          std::make_shared<NStorage::TDiskRegistryProxyConfig>(
              config.GetDiskRegistryProxy()))
    , SpdkEnvConfig(
          std::make_shared<NSpdk::TSpdkEnvConfig>(config.GetSpdkEnv()))
    , RdmaConfig(std::make_shared<NRdma::TRdmaConfig>(config.GetRdma()))
    , YdbStatsConfig(
          std::make_shared<NYdbStats::TYdbStatsConfig>(config.GetYdbStats()))
    , LogbrokerConfig(
          std::make_shared<NLogbroker::TLogbrokerConfig>(config.GetLogbroker()))
    , NotifyConfig(std::make_shared<NNotify::TNotifyConfig>(config.GetNotify()))
    , IamClientConfig(
          std::make_shared<NIamClient::TIamClientConfig>(config.GetIamClient()))
    , KmsClientConfig(
          std::make_shared<NProto::TGrpcClientConfig>(config.GetKmsClient()))
    , ComputeClientConfig(
          std::make_shared<NProto::TGrpcClientConfig>(
              config.GetComputeClient()))
    , RootKmsConfig(
          std::make_shared<NProto::TRootKmsConfig>(config.GetRootKms()))
    , CellsConfig(std::make_shared<NCells::TCellsConfig>(config.GetCells()))
    , LocalNVMeConfig(std::make_shared<TLocalNVMeConfig>(config.GetLocalNVMe()))
    , VolumeThrottlingConfig(
          std::make_shared<NProto::TVolumeThrottlingServiceConfig>(
              config.GetVolumeThrottling()))
{
    Y_ABORT_UNLESS(FeaturesConfig);
    Y_ABORT_UNLESS(StorageConfig);
    Y_ABORT_UNLESS(DiskAgentConfig);
}

const NServer::TServerAppConfigPtr&
TBlockstoreConfigImpl::GetServerConfig() const
{
    return ServerConfig;
}

const NStorage::TStorageServiceConfigPtr&
TBlockstoreConfigImpl::GetStorageServiceConfig() const
{
    return StorageServiceConfig;
}

const NFeatures::TFeaturesConfigPtr&
TBlockstoreConfigImpl::GetFeaturesConfig() const
{
    return FeaturesConfig;
}

const NStorage::TStorageConfigPtr&
TBlockstoreConfigImpl::GetStorageConfig() const
{
    return StorageConfig;
}

const TDiagnosticsConfigPtr& TBlockstoreConfigImpl::GetDiagnosticsConfig() const
{
    return DiagnosticsConfig;
}

const NDiscovery::TDiscoveryConfigPtr&
TBlockstoreConfigImpl::GetDiscoveryServiceConfig() const
{
    return DiscoveryServiceConfig;
}

const NClient::TClientAppConfigPtr&
TBlockstoreConfigImpl::GetEndpointConfig() const
{
    return EndpointConfig;
}

const NStorage::TDiskAgentConfigPtr&
TBlockstoreConfigImpl::GetDiskAgentConfig() const
{
    return DiskAgentConfig;
}

const NStorage::TDiskRegistryProxyConfigPtr&
TBlockstoreConfigImpl::GetDiskRegistryProxyConfig() const
{
    return DiskRegistryProxyConfig;
}

const NSpdk::TSpdkEnvConfigPtr& TBlockstoreConfigImpl::GetSpdkEnvConfig() const
{
    return SpdkEnvConfig;
}

const NRdma::TRdmaConfigPtr& TBlockstoreConfigImpl::GetRdmaConfig() const
{
    return RdmaConfig;
}

const NYdbStats::TYdbStatsConfigPtr&
TBlockstoreConfigImpl::GetYdbStatsConfig() const
{
    return YdbStatsConfig;
}

const NLogbroker::TLogbrokerConfigPtr&
TBlockstoreConfigImpl::GetLogbrokerConfig() const
{
    return LogbrokerConfig;
}

const NNotify::TNotifyConfigPtr& TBlockstoreConfigImpl::GetNotifyConfig() const
{
    return NotifyConfig;
}

const NIamClient::TIamClientConfigPtr&
TBlockstoreConfigImpl::GetIamClientConfig() const
{
    return IamClientConfig;
}

const TGrpcClientConfigPtr& TBlockstoreConfigImpl::GetKmsClientConfig() const
{
    return KmsClientConfig;
}

const TGrpcClientConfigPtr&
TBlockstoreConfigImpl::GetComputeClientConfig() const
{
    return ComputeClientConfig;
}

const TRootKmsConfigPtr& TBlockstoreConfigImpl::GetRootKmsConfig() const
{
    return RootKmsConfig;
}

const NCells::TCellsConfigPtr& TBlockstoreConfigImpl::GetCellsConfig() const
{
    return CellsConfig;
}

const TLocalNVMeConfigPtr& TBlockstoreConfigImpl::GetLocalNVMeConfig() const
{
    return LocalNVMeConfig;
}

const TVolumeThrottlingConfigPtr&
TBlockstoreConfigImpl::GetVolumeThrottlingConfig() const
{
    return VolumeThrottlingConfig;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NConfig::TConfigPreparationDiagnostics RemoveStaticOnlyBlockstoreFields(
    NProto::TBlockstoreConfig& config)
{
    NConfig::TConfigPreparationDiagnostics diagnostics;
    if (config.HasServer() && config.GetServer().HasServerConfig()) {
        auto* serverConfig = config.MutableServer()->MutableServerConfig();
        if (serverConfig->HasDynamicYamlConfigurationEnabled()) {
            diagnostics.IgnoredPaths.emplace(
                "Server.ServerConfig.DynamicYamlConfigurationEnabled",
                NConfig::EConfigIgnoreReason::StaticOnly);
            serverConfig->ClearDynamicYamlConfigurationEnabled();
        }
        if (!HasKnownFields(*serverConfig)) {
            config.MutableServer()->ClearServerConfig();
        }
    }

    if (config.HasServer() && !HasKnownFields(config.GetServer())) {
        config.ClearServer();
    }

    if (config.HasStorageService()) {
        auto* storageConfig = config.MutableStorageService();
        if (storageConfig->HasConfigDispatcherSettings()) {
            diagnostics.IgnoredPaths.emplace(
                "StorageService.ConfigDispatcherSettings",
                NConfig::EConfigIgnoreReason::StaticOnly);
            storageConfig->ClearConfigDispatcherSettings();
        }
        if (storageConfig->HasSchemeShardDir()) {
            diagnostics.IgnoredPaths.emplace(
                "StorageService.SchemeShardDir",
                NConfig::EConfigIgnoreReason::StaticOnly);
            storageConfig->ClearSchemeShardDir();
        }
        if (storageConfig->HasNodeType()) {
            diagnostics.IgnoredPaths.emplace(
                "StorageService.NodeType",
                NConfig::EConfigIgnoreReason::StaticOnly);
            storageConfig->ClearNodeType();
        }
        if (!HasKnownFields(*storageConfig)) {
            config.ClearStorageService();
        }
    }

    if (config.HasDiskAgent()) {
        auto* diskAgentConfig = config.MutableDiskAgent();
        if (diskAgentConfig->HasDedicatedDiskAgent()) {
            diagnostics.IgnoredPaths.emplace(
                "DiskAgent.DedicatedDiskAgent",
                NConfig::EConfigIgnoreReason::StaticOnly);
            diskAgentConfig->ClearDedicatedDiskAgent();
        }
        if (!HasKnownFields(*diskAgentConfig)) {
            config.ClearDiskAgent();
        }
    }
    return diagnostics;
}

NConfig::TConfigPreparationDiagnostics NormalizeDynamicBlockstoreConfig(
    const NProto::TBlockstoreConfig& staticConfig,
    NProto::TBlockstoreConfig& dynamicConfig)
{
    auto diagnostics = RemoveStaticOnlyBlockstoreFields(dynamicConfig);

    // DiskAgent: preserve the static Enabled value when DedicatedDiskAgent is
    // set.
    if (dynamicConfig.HasDiskAgent() &&
        staticConfig.GetDiskAgent().GetDedicatedDiskAgent())
    {
        auto* diskAgentConfig = dynamicConfig.MutableDiskAgent();
        if (diskAgentConfig->HasEnabled()) {
            diagnostics.IgnoredPaths.emplace(
                "DiskAgent.Enabled",
                NConfig::EConfigIgnoreReason::StaticOnly);
            diskAgentConfig->ClearEnabled();
        }
        if (!HasKnownFields(*diskAgentConfig)) {
            dynamicConfig.ClearDiskAgent();
        }
    }

    // Discovery: preserve a link expressed by equal static ports, unless a
    // dynamic discovery port is explicitly supplied.
    const auto& dynamicServer = dynamicConfig.GetServer().GetServerConfig();
    if (dynamicServer.HasPort() || dynamicServer.HasSecurePort()) {
        const NServer::TServerAppConfig staticServer(staticConfig.GetServer());
        const NDiscovery::TDiscoveryConfig staticDiscovery(
            staticConfig.GetDiscoveryService());

        if (dynamicServer.HasPort() &&
            !dynamicConfig.GetDiscoveryService().HasConductorInstancePort() &&
            staticDiscovery.GetConductorInstancePort() ==
                staticServer.GetPort())
        {
            dynamicConfig.MutableDiscoveryService()->SetConductorInstancePort(
                dynamicServer.GetPort());
        }

        if (dynamicServer.HasSecurePort() &&
            !dynamicConfig.GetDiscoveryService()
                 .HasConductorSecureInstancePort() &&
            staticDiscovery.GetConductorSecureInstancePort() ==
                staticServer.GetSecurePort())
        {
            dynamicConfig.MutableDiscoveryService()
                ->SetConductorSecureInstancePort(dynamicServer.GetSecurePort());
        }
    }
    return diagnostics;
}

bool IsPrivateDatabaseConfigEnabled(
    bool dynamicYamlConfigurationEnabled,
    bool temporaryServer)
{
    return dynamicYamlConfigurationEnabled && !temporaryServer;
}

NProto::TBlockstoreConfig MergeBlockstoreConfigProtos(
    const NProto::TBlockstoreConfig& staticConfig,
    const NProto::TBlockstoreConfig& dynamicConfig)
{
    auto result = staticConfig;
    result.MergeFrom(dynamicConfig);
    MergeConfigSections(staticConfig, dynamicConfig, result);
    return result;
}

TBlockstoreConfigExtraParameters GetBlockstoreConfigExtraParameters(
    const IBlockstoreConfig& currentConfig)
{
    const auto& diskAgentConfig = currentConfig.GetDiskAgentConfig();
    return {
        .DiskAgent =
            {
                .Rack = diskAgentConfig->GetRack(),
                .NetworkMbitThroughput =
                    diskAgentConfig->GetNetworkMbitThroughput(),
            },
    };
}

////////////////////////////////////////////////////////////////////////////////

TBlockstoreConfigBuildResult MakeBlockstoreConfig(
    const NProto::TBlockstoreConfig& config,
    NStorage::TStorageConfigControlsPtr controls,
    TBlockstoreConfigExtraParameters extraParameters)
{
    Y_ABORT_UNLESS(controls);
    auto featuresConfig =
        std::make_shared<NFeatures::TFeaturesConfig>(config.GetFeatures());
    auto storageConfig = std::make_shared<NStorage::TStorageConfig>(
        config.GetStorageService(),
        featuresConfig,
        std::move(controls));
    auto storageServiceConfig = storageConfig->GetRwStorageConfigProto();
    auto diskAgentConfig = std::make_shared<NStorage::TDiskAgentConfig>(
        config.GetDiskAgent(),
        std::move(extraParameters.DiskAgent.Rack),
        extraParameters.DiskAgent.NetworkMbitThroughput);

    return {
        .Config = MakeIntrusive<TBlockstoreConfigImpl>(
            config,
            std::move(featuresConfig),
            std::move(storageServiceConfig),
            storageConfig,
            std::move(diskAgentConfig)),
        .StorageConfig = std::move(storageConfig),
    };
}

TBlockstoreConfigBuildResult MakeBlockstoreConfig(
    const NProto::TBlockstoreConfig& config,
    const NStorage::TStorageConfig& storageConfig,
    const NStorage::TDiskAgentConfig& diskAgentConfig)
{
    auto featuresConfig =
        std::make_shared<NFeatures::TFeaturesConfig>(config.GetFeatures());
    auto storageConfigCopy = std::make_shared<NStorage::TStorageConfig>(
        *storageConfig.GetRwStorageConfigProto(),
        featuresConfig,
        storageConfig.GetControls());
    auto rawStorage = storageConfigCopy->GetRwStorageConfigProto();
    auto diskAgentConfigCopy =
        std::make_shared<NStorage::TDiskAgentConfig>(diskAgentConfig);

    return {
        .Config = MakeIntrusive<TBlockstoreConfigImpl>(
            config,
            std::move(featuresConfig),
            std::move(rawStorage),
            storageConfigCopy,
            std::move(diskAgentConfigCopy)),
        .StorageConfig = std::move(storageConfigCopy),
    };
}

IBlockstoreConfigMutablePtr MakeBlockstoreConfig(
    const NProto::TBlockstoreConfig& config,
    NStorage::TStorageConfigPtr sharedStorageConfig,
    TBlockstoreConfigExtraParameters extraParameters)
{
    auto featuresConfig =
        std::make_shared<NFeatures::TFeaturesConfig>(config.GetFeatures());
    auto storageServiceConfig =
        std::make_shared<const NProto::TStorageServiceConfig>(
            config.GetStorageService());
    auto diskAgentConfig = std::make_shared<NStorage::TDiskAgentConfig>(
        config.GetDiskAgent(),
        std::move(extraParameters.DiskAgent.Rack),
        extraParameters.DiskAgent.NetworkMbitThroughput);

    return MakeIntrusive<TBlockstoreConfigImpl>(
        config,
        std::move(featuresConfig),
        std::move(storageServiceConfig),
        std::move(sharedStorageConfig),
        std::move(diskAgentConfig));
}

TBlockstoreConfigBuildResult MakeStartupBlockstoreConfig(
    const NProto::TBlockstoreConfig& staticConfig,
    const NProto::TBlockstoreConfig& dynamicConfig,
    NStorage::TStorageConfigControlsPtr controls,
    TBlockstoreConfigExtraParameters extraParameters)
{
    auto dynamicConfigCopy = dynamicConfig;
    auto normalizationDiagnostics =
        NormalizeDynamicBlockstoreConfig(staticConfig, dynamicConfigCopy);

    auto proto = MergeBlockstoreConfigProtos(staticConfig, dynamicConfigCopy);
    auto result = MakeBlockstoreConfig(
        proto,
        std::move(controls),
        std::move(extraParameters));
    result.Proto = std::move(proto);
    result.HasDynamicOverrides = HasKnownFields(dynamicConfigCopy);
    result.NormalizationDiagnostics = std::move(normalizationDiagnostics);
    return result;
}

NConfig::TConfigPreparationDiagnostics PrepareRuntimeBlockstoreConfig(
    const NProto::TBlockstoreConfig& staticConfig,
    const NProto::TBlockstoreConfig& startupConfig,
    const NProto::TBlockstoreConfig& dynamicConfig,
    NProto::TBlockstoreConfig& runtimeConfig)
{
    auto config = MergeBlockstoreConfigProtos(staticConfig, dynamicConfig);
    auto diagnostics =
        NConfig::FilterRuntimeConfig(staticConfig, startupConfig, config);
    runtimeConfig = std::move(config);
    return diagnostics;
}

IBlockstoreConfigMutablePtr MakeRuntimeBlockstoreConfig(
    const NProto::TBlockstoreConfig& staticConfig,
    const NProto::TBlockstoreConfig& startupConfig,
    const NProto::TBlockstoreConfig& dynamicConfig,
    NStorage::TStorageConfigPtr sharedStorageConfig,
    TBlockstoreConfigExtraParameters extraParameters,
    NConfig::TConfigPreparationDiagnostics& diagnostics)
{
    // Preserve the received CMS proto for comparison with later notifications.
    auto dynamicConfigCopy = dynamicConfig;
    auto configDiagnostics =
        NormalizeDynamicBlockstoreConfig(staticConfig, dynamicConfigCopy);
    NProto::TBlockstoreConfig runtimeConfig;
    const auto runtimeDiagnostics = PrepareRuntimeBlockstoreConfig(
        staticConfig,
        startupConfig,
        dynamicConfigCopy,
        runtimeConfig);

    // Keep normalization's StaticOnly reason for shared paths: those dynamic
    // values remain ignored after restart.
    for (const auto& [path, reason]: runtimeDiagnostics.IgnoredPaths) {
        configDiagnostics.IgnoredPaths.emplace(path, reason);
    }

    // Keep the caller's previous report if preparation or adapter construction
    // throws; replace it only for a completed configuration.
    auto config = MakeBlockstoreConfig(
        runtimeConfig,
        std::move(sharedStorageConfig),
        std::move(extraParameters));
    diagnostics = std::move(configDiagnostics);
    return config;
}

}   // namespace NCloud::NBlockStore
