#include "config_initializer.h"

#include "options.h"

#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/client/client.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/config/sections_update/volume_throttling.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/discovery/config.h>
#include <cloud/blockstore/libs/local_nvme/config.h>
#include <cloud/blockstore/libs/logbroker/iface/config.h>
#include <cloud/blockstore/libs/notify/iface/config.h>
#include <cloud/blockstore/libs/server/config.h>
#include <cloud/blockstore/libs/spdk/iface/config.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/disk_registry_proxy/model/config.h>
#include <cloud/blockstore/libs/ydbstats/config.h>

#include <cloud/storage/core/config/features.pb.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/libs/grpc/utils.h>
#include <cloud/storage/core/libs/iam/iface/config.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/version/version.h>

#include <contrib/ydb/core/protos/feature_flags.pb.h>
#include <contrib/ydb/core/protos/nbs/blockstore.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/protobuf/util/pb_io.h>

#include <util/datetime/base.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/cast.h>

namespace NCloud::NBlockStore::NServer {

using namespace NCloud::NBlockStore::NDiscovery;

////////////////////////////////////////////////////////////////////////////////

TConfigInitializerYdb::TConfigInitializerYdb(TOptionsYdbPtr options)
    : TConfigInitializerCommon(options)
    , NCloud::NStorage::TConfigInitializerYdbBase(options)
    , Options(options)
{}

NProto::TBlockstoreConfig
TConfigInitializerYdb::GetCurrentBlockstoreConfig() const
{
    return BuildCurrentBlockstoreConfig();
}

NProto::TBlockstoreConfig
TConfigInitializerYdb::BuildCurrentBlockstoreConfig() const
{
    NProto::TBlockstoreConfig config;

    if (ServerConfig) {
        config.MutableServer()->CopyFrom(ServerConfig->GetAppConfig());
    }
    if (EndpointConfig) {
        config.MutableEndpoint()->CopyFrom(EndpointConfig->GetConfigProto());
    }
    if (FeaturesConfig) {
        config.MutableFeatures()->CopyFrom(FeaturesConfig->GetConfigProto());
    }
    if (StorageConfig) {
        config.MutableStorageService()->CopyFrom(
            *StorageConfig->GetRwStorageConfigProto());
    }
    if (DiskRegistryProxyConfig) {
        config.MutableDiskRegistryProxy()->CopyFrom(
            DiskRegistryProxyConfig->GetConfigProto());
    }
    if (DiagnosticsConfig) {
        config.MutableDiagnostics()->CopyFrom(
            DiagnosticsConfig->GetConfigProto());
    }
    if (StatsConfig) {
        config.MutableYdbStats()->CopyFrom(StatsConfig->GetConfigProto());
    }
    if (DiscoveryConfig) {
        config.MutableDiscoveryService()->CopyFrom(
            *DiscoveryConfig->GetConfig());
    }
    if (SpdkEnvConfig) {
        config.MutableSpdkEnv()->CopyFrom(SpdkEnvConfig->GetConfigProto());
    }
    if (LogbrokerConfig) {
        config.MutableLogbroker()->CopyFrom(*LogbrokerConfig->GetConfig());
    }
    if (NotifyConfig) {
        config.MutableNotify()->CopyFrom(*NotifyConfig->GetConfig());
    }
    if (IamClientConfig) {
        config.MutableIamClient()->CopyFrom(
            IamClientConfig->GetIamServiceConfig());
    }

    config.MutableKmsClient()->CopyFrom(KmsClientConfig);
    config.MutableRootKms()->CopyFrom(RootKmsConfig);
    config.MutableComputeClient()->CopyFrom(ComputeClientConfig);

    if (CellsConfig) {
        config.MutableCells()->CopyFrom(CellsConfig->GetCellsConfig());
    }
    if (LocalNVMeConfig) {
        config.MutableLocalNVMe()->CopyFrom(LocalNVMeConfig->GetConfigProto());
    }
    config.MutableVolumeThrottling()->CopyFrom(VolumeThrottlingConfig);
    if (DiskAgentConfig) {
        config.MutableDiskAgent()->CopyFrom(DiskAgentConfig->GetConfigProto());
    }
    if (RdmaConfig) {
        config.MutableRdma()->CopyFrom(RdmaConfig->GetConfigProto());
    }

    return config;
}

void TConfigInitializerYdb::InitStatsUploadConfig()
{
    NProto::TYdbStatsConfig statsConfig;
    if (Options->StatsUploadConfig) {
        ParseProtoTextFromFileRobust(Options->StatsUploadConfig, statsConfig);
    }

    StatsConfig = std::make_shared<NYdbStats::TYdbStatsConfig>(statsConfig);
}

void TConfigInitializerYdb::InitStorageConfig()
{
    NProto::TStorageServiceConfig storageConfig;
    if (Options->StorageConfig) {
        ParseProtoTextFromFileRobust(Options->StorageConfig, storageConfig);
    }

    if (ServerConfig && ServerConfig->GetServerConfig()) {
        NStorage::AdaptNodeRegistrationParams(
            {}, // overriddenNodeType, node type is not passed in cmd line
            *ServerConfig->GetServerConfig(),
            storageConfig);
    }

    SetupStorageConfig(storageConfig);

    if (Options->SchemeShardDir) {
        storageConfig.SetSchemeShardDir(GetFullSchemeShardDir());
    }

    if (Options->TemporaryServer) {
        storageConfig.SetDisableManuallyPreemptedVolumesTracking(true);
    }

    SystemTabletBackupPathFromFile =
        storageConfig.GetSystemTabletBackupDirPath();

    SetStorageConfig(std::move(storageConfig));
}

void TConfigInitializerYdb::InitFeaturesConfig()
{
    NProto::TFeaturesConfig featuresConfig;

    if (Options->FeaturesConfig) {
        ParseProtoTextFromFileRobust(Options->FeaturesConfig, featuresConfig);
    }

    FeaturesConfig =
        std::make_shared<NFeatures::TFeaturesConfig>(featuresConfig);
}

void TConfigInitializerYdb::InitLogbrokerConfig()
{
    NProto::TLogbrokerConfig config;

    if (Options->LogbrokerConfig) {
        ParseProtoTextFromFileRobust(Options->LogbrokerConfig, config);
    }

    if (!config.GetCaCertFilename()) {
        config.SetCaCertFilename(ServerConfig->GetRootCertsFile());
    }

    LogbrokerConfig = std::make_shared<NLogbroker::TLogbrokerConfig>(config);
}

void TConfigInitializerYdb::InitNotifyConfig()
{
    NProto::TNotifyConfig config;

    if (Options->NotifyConfig) {
        ParseProtoTextFromFileRobust(Options->NotifyConfig, config);

        if (!config.GetCaCertFilename()) {
            config.SetCaCertFilename(ServerConfig->GetRootCertsFile());
        }
    }

    NotifyConfig = std::make_shared<NNotify::TNotifyConfig>(config);
}

void TConfigInitializerYdb::InitIamClientConfig()
{
    NProto::TIamClientConfig config;

    if (Options->IamConfig) {
        ParseProtoTextFromFileRobust(Options->IamConfig, config);
    }

    IamClientConfig = std::make_shared<NIamClient::TIamClientConfig>(
        std::move(config));
}

void TConfigInitializerYdb::InitKmsClientConfig()
{
    NProto::TGrpcClientConfig config;

    if (Options->KmsConfig) {
        ParseProtoTextFromFileRobust(Options->KmsConfig, config);
    }

    KmsClientConfig = std::move(config);
}

void TConfigInitializerYdb::InitRootKmsConfig()
{
    NProto::TRootKmsConfig config;

    if (Options->RootKmsConfig) {
        ParseProtoTextFromFileRobust(Options->RootKmsConfig, config);
    }

    if (!config.GetRootCertsFile()) {
        config.SetRootCertsFile(ServerConfig->GetRootCertsFile());
    }

    RootKmsConfig = std::move(config);
}

void TConfigInitializerYdb::InitComputeClientConfig()
{
    NProto::TGrpcClientConfig config;

    if (Options->ComputeConfig) {
        ParseProtoTextFromFileRobust(Options->ComputeConfig, config);
    }

    ComputeClientConfig = std::move(config);
}

void TConfigInitializerYdb::InitVolumeThrottlingConfig()
{
    NProto::TVolumeThrottlingServiceConfig config;
    if (Options->VolumeThrottlingConfig) {
        ParseProtoTextFromFileRobust(Options->VolumeThrottlingConfig, config);
    }

    // Publish usable rules only after their known coefficients are valid.
    TVector<TString> issues;
    const auto error = PrepareStaticVolumeThrottlingConfig(config, issues);
    // Warn about unusable selectors.
    for (const auto& issue: issues) {
        STORAGE_WARN(issue);
    }
    Y_ENSURE(!HasError(error), error.GetMessage());
    VolumeThrottlingConfig = std::move(config);
}

void TConfigInitializerYdb::InitLocalNVMeConfig()
{
    NProto::TLocalNVMeConfig proto;

    if (Options->LocalNVMeConfig) {
        ParseProtoTextFromFileRobust(Options->LocalNVMeConfig, proto);
    }

    LocalNVMeConfig = std::make_shared<TLocalNVMeConfig>(std::move(proto));
}

bool TConfigInitializerYdb::GetUseNonreplicatedRdmaActor() const
{
    if (!StorageConfig) {
        return false;
    }

    return StorageConfig->GetUseNonreplicatedRdmaActor();
}

TDuration TConfigInitializerYdb::GetInactiveClientsTimeout() const
{
    if (!StorageConfig) {
        return TDuration::Max();
    }

    return StorageConfig->GetInactiveClientsTimeout();
}


void TConfigInitializerYdb::SetupStorageConfig(NProto::TStorageServiceConfig& config) const
{
    if (Options->TemporaryServer) {
        config.SetRemoteMountOnly(true);
        config.SetInactiveClientsTimeout(Max<ui32>());
        config.SetRejectMountOnAddClientTimeout(true);
        config.SetTabletBootInfoBackupFilePath({});
        config.SetPathDescriptionBackupFilePath({});
    }

    config.SetServiceVersionInfo(GetFullVersionString());
}

// Replace the startup configuration while retaining the same controls.
// Update their defaults before starting readers or registering the board.
void TConfigInitializerYdb::SetStorageConfig(
    NProto::TStorageServiceConfig config)
{
    if (SystemTabletBackupPathFromFile) {
        config.SetSystemTabletBackupDirPath(SystemTabletBackupPathFromFile);
    }

    auto storageConfig = StorageConfigControls
                             ? std::make_shared<NStorage::TStorageConfig>(
                                   std::move(config),
                                   FeaturesConfig,
                                   StorageConfigControls)
                             : std::make_shared<NStorage::TStorageConfig>(
                                   std::move(config),
                                   FeaturesConfig);
    StorageConfigControls = storageConfig->GetControls();
    storageConfig->UpdateControlsDefaults();
    StorageConfig = std::move(storageConfig);

    ApplySystemTabletBackupPath(
        StorageConfig->GetSystemTabletBackupDirPath(),
        !Options->TemporaryServer);
}

void TConfigInitializerYdb::ApplyYdbStatsConfig(const TString& text)
{
    NProto::TYdbStatsConfig statsConfig;
    ParseProtoTextFromStringRobust(text, statsConfig);

    StatsConfig = std::make_shared<NYdbStats::TYdbStatsConfig>(statsConfig);
}

void TConfigInitializerYdb::ApplyFeaturesConfig(const TString& text)
{
    NProto::TFeaturesConfig config;
    ParseProtoTextFromStringRobust(text, config);

    FeaturesConfig =
        std::make_shared<NFeatures::TFeaturesConfig>(config);

    // features config has changed, update storage config
    if (!StorageConfig) {
        SetStorageConfig({});
    }
    StorageConfig->SetFeaturesConfig(FeaturesConfig);
}

void TConfigInitializerYdb::ApplyLogbrokerConfig(const TString& text)
{
    NProto::TLogbrokerConfig config;
    ParseProtoTextFromStringRobust(text, config);

    if (ServerConfig && !config.GetCaCertFilename()) {
        config.SetCaCertFilename(ServerConfig->GetRootCertsFile());
    }

    LogbrokerConfig = std::make_shared<NLogbroker::TLogbrokerConfig>(config);
}

void TConfigInitializerYdb::ApplyNotifyConfig(const TString& text)
{
    NProto::TNotifyConfig config;
    ParseProtoTextFromStringRobust(text, config);

    if (ServerConfig && !config.GetCaCertFilename()) {
        config.SetCaCertFilename(ServerConfig->GetRootCertsFile());
    }

    NotifyConfig = std::make_shared<NNotify::TNotifyConfig>(config);
}

void TConfigInitializerYdb::ApplySpdkEnvConfig(const TString& text)
{
    NProto::TSpdkEnvConfig config;
    ParseProtoTextFromStringRobust(text, config);
    SpdkEnvConfig = std::make_shared<NSpdk::TSpdkEnvConfig>(config);
}

void TConfigInitializerYdb::ApplyServerAppConfig(const TString& text)
{
    NProto::TServerAppConfig appConfig;
    ParseProtoTextFromStringRobust(text, appConfig);

    auto& serverConfig = *appConfig.MutableServerConfig();
    SetupServerPorts(serverConfig);

    ServerConfig = std::make_shared<TServerAppConfig>(appConfig);
    SetGrpcThreadsLimit(ServerConfig->GetGrpcThreadsLimit());

    // Update dependent configs
    if (DiscoveryConfig) {
        ApplyDiscoveryServiceConfig(ProtoToText(*DiscoveryConfig->GetConfig()));
    }
    if (NotifyConfig) {
        ApplyNotifyConfig(ProtoToText(*NotifyConfig->GetConfig()));
    }
    if (LogbrokerConfig) {
        ApplyLogbrokerConfig(ProtoToText(*LogbrokerConfig->GetConfig()));
    }
    if (StorageConfig) {
        ApplyStorageServiceConfig(
            ProtoToText(*StorageConfig->GetRwStorageConfigProto()));
    }
    ApplyRootKmsConfig(ProtoToText(RootKmsConfig));
}

void TConfigInitializerYdb::ApplyDiagnosticsConfig(const TString& text)
{
    NProto::TDiagnosticsConfig diagnosticsConfig;
    ParseProtoTextFromStringRobust(text, diagnosticsConfig);

    if (Options->MonitoringPort) {
        diagnosticsConfig.SetNbsMonPort(Options->MonitoringPort);
    }

    DiagnosticsConfig = std::make_shared<TDiagnosticsConfig>(diagnosticsConfig);
}

void TConfigInitializerYdb::ApplyStorageServiceConfig(const TString& text)
{
    NProto::TStorageServiceConfig storageConfig;
    ParseProtoTextFromStringRobust(text, storageConfig);

    if (ServerConfig && ServerConfig->GetServerConfig()) {
        NStorage::AdaptNodeRegistrationParams(
            {}, // overriddenNodeType, node type is not passed in cmd line
            *ServerConfig->GetServerConfig(),
            storageConfig);
    }

    SetupStorageConfig(storageConfig);

    if (Options->TemporaryServer) {
        storageConfig.SetDisableManuallyPreemptedVolumesTracking(true);
    }

    SetStorageConfig(std::move(storageConfig));

    Y_ENSURE(!Options->SchemeShardDir ||
        GetFullSchemeShardDir() == StorageConfig->GetSchemeShardDir());
}

void TConfigInitializerYdb::ApplyDiscoveryServiceConfig(const TString& text)
{
    NProto::TDiscoveryServiceConfig discoveryConfig;
    ParseProtoTextFromStringRobust(text, discoveryConfig);

    if (ServerConfig) {
        SetupDiscoveryPorts(discoveryConfig);
    }

    DiscoveryConfig = std::make_shared<TDiscoveryConfig>(discoveryConfig);
}

void TConfigInitializerYdb::ApplyDiskAgentConfig(const TString& text)
{
    NProto::TDiskAgentConfig config;
    ParseProtoTextFromStringRobust(text, config);

    if (Options->TemporaryServer || config.GetDedicatedDiskAgent()) {
        config.SetEnabled(false);
    }

    DiskAgentConfig = std::make_shared<NStorage::TDiskAgentConfig>(
        std::move(config),
        Rack,
        HostPerformanceProfile.NetworkMbitThroughput);
}

void TConfigInitializerYdb::ApplyDiskRegistryProxyConfig(const TString& text)
{
    NProto::TDiskRegistryProxyConfig config;
    ParseProtoTextFromStringRobust(text, config);

    DiskRegistryProxyConfig = std::make_shared<NStorage::TDiskRegistryProxyConfig>(
        std::move(config));
}

void TConfigInitializerYdb::ApplyIamClientConfig(const TString& text)
{
    NProto::TIamClientConfig config;
    ParseProtoTextFromStringRobust(text, config);

    IamClientConfig = std::make_shared<NIamClient::TIamClientConfig>(
        std::move(config));
}

void TConfigInitializerYdb::ApplyKmsClientConfig(const TString& text)
{
    NProto::TGrpcClientConfig config;
    ParseProtoTextFromStringRobust(text, config);

    KmsClientConfig = std::move(config);
}

void TConfigInitializerYdb::ApplyRootKmsConfig(const TString& text)
{
    NProto::TRootKmsConfig config;
    ParseProtoTextFromStringRobust(text, config);

    if (ServerConfig && !config.GetRootCertsFile()) {
        config.SetRootCertsFile(ServerConfig->GetRootCertsFile());
    }

    RootKmsConfig = std::move(config);
}

void TConfigInitializerYdb::ApplyComputeClientConfig(const TString& text)
{
    NProto::TGrpcClientConfig config;
    ParseProtoTextFromStringRobust(text, config);

    ComputeClientConfig = std::move(config);
}

void TConfigInitializerYdb::ApplyLocalNVMeConfig(const TString& text)
{
    NProto::TLocalNVMeConfig proto;
    ParseProtoTextFromStringRobust(text, proto);

    LocalNVMeConfig = std::make_shared<TLocalNVMeConfig>(std::move(proto));
}

////////////////////////////////////////////////////////////////////////////////

void TConfigInitializerYdb::ApplyNamedConfigs(
    const NKikimrConfig::TAppConfig& config)
{
    THashMap<TString, ui32> configs;

    for (int i = 0; i < config.GetNamedConfigs().size(); ++i) {
        TStringBuf name = config.GetNamedConfigs(i).GetName();

        if (!name.SkipPrefix("Cloud.NBS.")) {
            continue;
        }

        configs.emplace(name, i);
    }

    using TSelf = TConfigInitializerYdb;
    using TApplyFn = void (TSelf::*)(const TString&);

    // clang-format off
    const TVector<std::pair<TString, TApplyFn>> configHandlers {
        { "ActorSystemConfig",       &TSelf::ApplyActorSystemConfig       },
        { "AuthConfig",              &TSelf::ApplyAuthConfig              },
        { "DiagnosticsConfig",       &TSelf::ApplyDiagnosticsConfig       },
        { "DiscoveryServiceConfig",  &TSelf::ApplyDiscoveryServiceConfig  },
        { "DiskAgentConfig",         &TSelf::ApplyDiskAgentConfig         },
        { "DiskRegistryProxyConfig", &TSelf::ApplyDiskRegistryProxyConfig },
        { "FeaturesConfig",          &TSelf::ApplyFeaturesConfig          },
        { "InterconnectConfig",      &TSelf::ApplyInterconnectConfig      },
        { "LogbrokerConfig",         &TSelf::ApplyLogbrokerConfig         },
        { "LogConfig",               &TSelf::ApplyLogConfig               },
        { "MonitoringConfig",        &TSelf::ApplyMonitoringConfig        },
        { "NotifyConfig",            &TSelf::ApplyNotifyConfig            },
        { "ServerAppConfig",         &TSelf::ApplyServerAppConfig         },
        { "SpdkEnvConfig",           &TSelf::ApplySpdkEnvConfig           },
        { "StorageServiceConfig",    &TSelf::ApplyStorageServiceConfig    },
        { "YdbStatsConfig",          &TSelf::ApplyYdbStatsConfig          },
        { "IamClientConfig",         &TSelf::ApplyIamClientConfig         },
        { "KmsClientConfig",         &TSelf::ApplyKmsClientConfig         },
        { "RootKmsConfig",           &TSelf::ApplyRootKmsConfig           },
        { "ComputeClientConfig",     &TSelf::ApplyComputeClientConfig     },
        { "LocalNVMeConfig",         &TSelf::ApplyLocalNVMeConfig         },
    };
    // clang-format on

    for (const auto& handler: configHandlers) {
        auto it = configs.find(handler.first);
        if (it == configs.end()) {
            continue;
        }

        const auto& namedConfig = config.GetNamedConfigs(it->second);

        STORAGE_INFO(
            "Apply config from CMS: TAppConfig::NamedConfig "
            << namedConfig.GetName());

        std::invoke(handler.second, this, namedConfig.GetConfig());
    }
}

void TConfigInitializerYdb::ApplyAllowedKikimrFeatureFlags(
    const NKikimrConfig::TAppConfig& config)
{
    if (!config.HasFeatureFlags()) {
        return;
    }

    STORAGE_INFO("Apply config from CMS: TAppConfig::FeatureFlags (allowed)");

    const auto& kikimrFeatureFlags = config.GetFeatureFlags();

    if (kikimrFeatureFlags.HasEnableNodeBrokerDeltaProtocol()) {
        KikimrConfig->MutableFeatureFlags()->SetEnableNodeBrokerDeltaProtocol(
            kikimrFeatureFlags.GetEnableNodeBrokerDeltaProtocol());
    }
}

////////////////////////////////////////////////////////////////////////////////

void TConfigInitializerYdb::ApplyCustomCMSConfigs(
    const NKikimrConfig::TAppConfig& config)
{
    if (!GetDynamicYamlConfigurationStaticallyEnabled()) {
        ApplyNamedConfigs(config);
        ApplyAllowedKikimrFeatureFlags(config);
    }
}

}   // namespace NCloud::NBlockStore::NServer
