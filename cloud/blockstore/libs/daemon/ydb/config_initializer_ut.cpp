#include "config_initializer.h"

#include "options.h"

#include <cloud/blockstore/libs/client/client.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/config/blockstore_config_management.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/latency_sli.h>
#include <cloud/blockstore/libs/discovery/config.h>
#include <cloud/blockstore/libs/logbroker/iface/config.h>
#include <cloud/blockstore/libs/server/config.h>
#include <cloud/blockstore/libs/spdk/iface/config.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/disk_registry_proxy/model/config.h>
#include <cloud/blockstore/libs/ydbstats/config.h>

#include <cloud/storage/core/config/features.pb.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/libs/grpc/threadpool.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/version/version.h>

#include <contrib/ydb/core/control/immediate_control_board_impl.h>
#include <contrib/ydb/core/protos/blobstorage.pb.h>
#include <contrib/ydb/core/protos/feature_flags.pb.h>

#include <library/cpp/logger/stream.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/protobuf/util/pb_io.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/cputimer.h>
#include <util/folder/tempdir.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/system/sanitizers.h>

#include <chrono>

namespace NCloud::NBlockStore::NServer {

using namespace std::chrono_literals;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename T>
void ParseProtoTextFromString(const TString& text, T& dst)
{
    TStringInput in(text);
    ParseFromTextFormat(in, dst);
}

TOptionsYdbPtr CreateOptions()
{
    auto options = std::make_shared<TOptionsYdb>();
    return options;
}

// Initialize static sections, including RDMA from its file or legacy fields.
void InitStaticConfigs(TConfigInitializerYdb& ci)
{
    // Initialize Server and Features before the sections that depend on them.
    ci.InitServerConfig();
    ci.InitEndpointConfig();
    ci.InitHostPerformanceProfile();
    ci.InitFeaturesConfig();
    ci.InitStorageConfig();
    ci.InitDiskRegistryProxyConfig();
    ci.InitDiagnosticsConfig();
    ci.InitLatencySliConfig();
    ci.InitStatsUploadConfig();
    ci.InitDiscoveryConfig();
    ci.InitSpdkEnvConfig();
    ci.InitLogbrokerConfig();
    ci.InitNotifyConfig();
    ci.InitIamClientConfig();
    ci.InitKmsClientConfig();
    ci.InitRootKmsConfig();
    ci.InitComputeClientConfig();
    ci.InitCellsConfig();
    ci.InitLocalNVMeConfig();
    ci.InitVolumeThrottlingConfig();
    ci.InitDiskAgentConfig();
    ci.InitRdmaConfig();
}

/**
 * *LoadKikimrFeaturesFromCms implementation
 */
void ShouldLoadKikimrFeatureFromCms(
    const std::string& featureName,
    bool cmsEmpty,
    bool valueEmpty,
    bool shouldLoad)
{
    auto ci = TConfigInitializerYdb(CreateOptions());
    ci.InitKikimrConfig();
    InitStaticConfigs(ci);

    NKikimrConfig::TAppConfig appCfg;
    auto* cmsFeatureFlags = appCfg.MutableFeatureFlags();
    auto* featureFlags = ci.KikimrConfig->MutableFeatureFlags();

    const auto* reflection = featureFlags->GetReflection();
    const auto* descriptor = featureFlags->GetDescriptor();
    const auto* field = descriptor->FindFieldByName(featureName.c_str());

    UNIT_ASSERT(field);
    UNIT_ASSERT(field->type() == google::protobuf::FieldDescriptor::TYPE_BOOL);

    if (valueEmpty) {
        reflection->ClearField(featureFlags, field);
    } else {
        // Use default value
        reflection->SetBool(
            featureFlags,
            field,
            reflection->GetBool(*featureFlags, field));
    }
    UNIT_ASSERT(reflection->HasField(*featureFlags, field) == !valueEmpty);

    auto oldValue = reflection->GetBool(*featureFlags, field);

    if (cmsEmpty) {
        reflection->ClearField(cmsFeatureFlags, field);
    } else {
        reflection->SetBool(cmsFeatureFlags, field, !oldValue);
    }

    ci.ApplyCustomCMSConfigs(appCfg);

    TStringStream testInfo;
    testInfo << "featureName: " << featureName << ", cmsEmpty = " << cmsEmpty
             << ", valueEmpty = " << valueEmpty << ", should = " << shouldLoad;
    auto&& comment = testInfo.Str();

    if (shouldLoad) {
        if (cmsEmpty) {
            if (valueEmpty) {
                UNIT_ASSERT_C(
                    !reflection->HasField(*featureFlags, field),
                    comment);
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    reflection->GetBool(*featureFlags, field),
                    oldValue,
                    comment);
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(
                reflection->GetBool(*featureFlags, field),
                reflection->GetBool(*cmsFeatureFlags, field),
                comment);
        }
    } else {
        if (valueEmpty) {
            UNIT_ASSERT_C(!reflection->HasField(*featureFlags, field), comment);
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(
                reflection->GetBool(*featureFlags, field),
                oldValue,
                comment);
        }
    }
}

void ShouldLoadKikimrFeaturesFromCms(
    const std::vector<std::string>& featureNames,
    bool shouldLoad)
{
    for (auto&& featureName: featureNames) {
        // CmsEmpty -> Empty = Empty
        // CmsEmpty -> Value = Value
        // CmsValue -> Empty = shouldLoad ? CmsValue : Empty
        // CmsValue -> Value = shouldLoad ? CmsValue : Value

        for (bool cmsEmpty: {true, false}) {
            for (bool valueEmpty: {true, false}) {
                ShouldLoadKikimrFeatureFromCms(
                    featureName,
                    cmsEmpty,
                    valueEmpty,
                    shouldLoad);
            }
        }
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TConfigInitializerTest)
{
    // Verify that the initializer exposes the default YAML mode before loading
    // ServerConfig and captures the local value in InitServerConfig.
    Y_UNIT_TEST(ShouldExposeDynamicYamlConfigurationFlag)
    {
        TServerAppConfig defaultConfig;
        UNIT_ASSERT(!defaultConfig.GetDynamicYamlConfigurationEnabled());

        NProto::TServerAppConfig proto;
        proto.MutableServerConfig()->SetDynamicYamlConfigurationEnabled(true);
        TServerAppConfig enabledConfig(proto);
        UNIT_ASSERT(enabledConfig.GetDynamicYamlConfigurationEnabled());

        TTempDir dir;
        const auto serverPath = dir.Path() / "server.txt";
        TOFStream(serverPath.GetPath()).Write(
            "ServerConfig { DynamicYamlConfigurationEnabled: true }");
        auto options = CreateOptions();
        options->ServerConfig = serverPath.GetPath();
        auto ci = TConfigInitializerYdb(std::move(options));

        // Expose the default before the local configuration is loaded.
        UNIT_ASSERT_VALUES_EQUAL(
            defaultConfig.GetDynamicYamlConfigurationEnabled(),
            ci.GetDynamicYamlConfigurationStaticallyEnabled());

        // Capture the flag from the local ServerConfig.
        ci.InitServerConfig();
        UNIT_ASSERT(ci.GetDynamicYamlConfigurationStaticallyEnabled());
    }

    // Verify that CMS changes the current ServerConfig without changing the
    // selected YAML mode, saved static snapshot or ICB controls.
    Y_UNIT_TEST(ShouldKeepStaticSnapshotAndSharedControls)
    {
        for (const bool staticValue: {false, true}) {
            // Initialize with each static DynamicYamlConfigurationEnabled
            // value.
            TTempDir dir;
            auto configPath = dir.Path() / "server.txt";
            TOFStream(configPath.GetPath()).Write(TStringBuilder()
                << "ServerConfig { DynamicYamlConfigurationEnabled: "
                << (staticValue ? "true" : "false") << " }");

            auto options = CreateOptions();
            options->ServerConfig = configPath.GetPath();
            auto ci = TConfigInitializerYdb(std::move(options));

            InitStaticConfigs(ci);
            const auto staticConfig = ci.GetCurrentBlockstoreConfig();
            const auto staticText = staticConfig.SerializeAsString();
            auto* controls = ci.StorageConfigControls.get();

            UNIT_ASSERT_VALUES_EQUAL(
                staticValue,
                ci.GetDynamicYamlConfigurationStaticallyEnabled());
            UNIT_ASSERT(controls);

            // Apply CMS with the opposite DynamicYamlConfigurationEnabled
            // value.
            ci.ApplyServerAppConfig(TStringBuilder()
                << "ServerConfig { DynamicYamlConfigurationEnabled: "
                << (!staticValue ? "true" : "false") << " }");

            // Accept the CMS value in ServerConfig while preserving the
            // original snapshot and controls used by StorageConfig.
            UNIT_ASSERT_VALUES_EQUAL(
                staticValue,
                ci.GetDynamicYamlConfigurationStaticallyEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                !staticValue,
                ci.ServerConfig->GetDynamicYamlConfigurationEnabled());
            UNIT_ASSERT_EQUAL(controls, ci.StorageConfigControls.get());
            UNIT_ASSERT_EQUAL(
                controls,
                ci.StorageConfig->GetControls().get());
            UNIT_ASSERT_VALUES_EQUAL(
                staticValue,
                staticConfig.GetServer()
                    .GetServerConfig()
                    .GetDynamicYamlConfigurationEnabled());

            // Omit the flag in another update. Its default must not change
            // the selected mode, static configuration or controls.
            ci.ApplyServerAppConfig("ServerConfig {}");
            UNIT_ASSERT_VALUES_EQUAL(
                staticValue,
                ci.GetDynamicYamlConfigurationStaticallyEnabled());
            UNIT_ASSERT(!ci.ServerConfig->GetDynamicYamlConfigurationEnabled());
            UNIT_ASSERT_EQUAL(controls, ci.StorageConfigControls.get());
            UNIT_ASSERT_EQUAL(
                controls,
                ci.StorageConfig->GetControls().get());
            UNIT_ASSERT_VALUES_EQUAL(
                staticText,
                staticConfig.SerializeAsString());

            // Reuse controls and update their defaults for startup CMS changes
            // regardless of whether runtime dynamic configuration is enabled.
            ci.ApplyStorageServiceConfig("CleanupThreshold: 123");
            UNIT_ASSERT_EQUAL(controls, ci.StorageConfigControls.get());
            UNIT_ASSERT_EQUAL(
                controls,
                ci.StorageConfig->GetControls().get());
            NKikimr::TControlBoard board;
            controls->Register(board);
            NKikimr::TControlWrapper control;
            UNIT_ASSERT(!board.RegisterSharedControl(
                control,
                "BlockStore_CleanupThreshold"));
            UNIT_ASSERT_VALUES_EQUAL(123, control.GetDefault());
        }
    }

    // Verify that repeated CMS updates apply NamedConfigs and allowed feature
    // flags in PROTO mode even after CMS enables the ServerConfig YAML flag.
    Y_UNIT_TEST(ShouldPreserveProtoModeAcrossCmsUpdates)
    {
        // Start in PROTO mode with a known storage setting and feature flag.
        auto ci = TConfigInitializerYdb(CreateOptions());
        ci.InitKikimrConfig();
        InitStaticConfigs(ci);
        const auto initialThreshold = ci.StorageConfig->GetCleanupThreshold();
        ci.KikimrConfig->MutableFeatureFlags()
            ->SetEnableNodeBrokerDeltaProtocol(false);

        // Change the current ServerConfig flag through the first CMS update.
        NKikimrConfig::TAppConfig firstCms;
        auto* server = firstCms.AddNamedConfigs();
        server->SetName("Cloud.NBS.ServerAppConfig");
        server->SetConfig(
            "ServerConfig { DynamicYamlConfigurationEnabled: true }");
        ci.ApplyCMSConfigs(firstCms);
        UNIT_ASSERT(ci.ServerConfig->GetDynamicYamlConfigurationEnabled());

        // Apply another CMS update through the same entry point.
        NKikimrConfig::TAppConfig secondCms;
        auto* storage = secondCms.AddNamedConfigs();
        storage->SetName("Cloud.NBS.StorageServiceConfig");
        storage->SetConfig(TStringBuilder()
            << "CleanupThreshold: " << initialThreshold + 1);
        secondCms.MutableFeatureFlags()->SetEnableNodeBrokerDeltaProtocol(true);
        ci.ApplyCMSConfigs(secondCms);

        // Preserve PROTO mode while applying both parts of the second update.
        UNIT_ASSERT_VALUES_EQUAL(
            initialThreshold + 1,
            ci.StorageConfig->GetCleanupThreshold());
        UNIT_ASSERT(ci.KikimrConfig->GetFeatureFlags()
            .GetEnableNodeBrokerDeltaProtocol());
        UNIT_ASSERT(!ci.GetDynamicYamlConfigurationStaticallyEnabled());
        UNIT_ASSERT(ci.ServerConfig->GetDynamicYamlConfigurationEnabled());
    }

    // Verify that only PROTO configuration applies NamedConfigs and allowed
    // feature flags, while both modes apply the same direct config sections.
    Y_UNIT_TEST(ShouldApplyNamedConfigsOnlyWhenDynamicYamlIsDisabled)
    {
        for (const bool useYamlConfig: {false, true}) {
            // Set DynamicYamlConfigurationEnabled locally and give CMS
            // different values to check which source each mode applies.
            TTempDir dir;
            const auto serverPath = dir.Path() / "server.txt";
            TOFStream(serverPath.GetPath()).Write(TStringBuilder()
                << "ServerConfig { DynamicYamlConfigurationEnabled: "
                << (useYamlConfig ? "true" : "false") << " }");
            auto options = CreateOptions();
            options->ServerConfig = serverPath.GetPath();
            options->MonitoringPort = 1234;
            auto ci = TConfigInitializerYdb(std::move(options));
            ci.InitKikimrConfig();
            InitStaticConfigs(ci);
            ci.KikimrConfig->MutableLogConfig()->SetDefaultLevel(3);
            ci.KikimrConfig->MutableFeatureFlags()
                ->SetEnableNodeBrokerDeltaProtocol(true);
            const auto localThreshold =
                ci.StorageConfig->GetCleanupThreshold();

            // Supply supported sections and conflicting direct/named values.
            NKikimrConfig::TAppConfig cms;
            ParseProtoTextFromString(R"(
                BlobStorageConfig {
                    ServiceSet { AvailabilityDomains: 42 }
                }
                DomainsConfig { Domain { Name: "cms" } }
                NameserviceConfig { ClusterUUID: "cms" }
                DynamicNameserviceConfig { MaxStaticNodeId: 456 }
                LogConfig { DefaultLevel: 9 }
                MonitoringConfig { MonitoringPort: 4321 }
                InterconnectConfig { StartTcp: false }
                FeatureFlags {
                    EnableNodeBrokerDeltaProtocol: false
                    EnableVPatch: false
                }
                NamedConfigs {
                    Name: "Cloud.NBS.LogConfig"
                    Config: "DefaultLevel: 7"
                }
                NamedConfigs {
                    Name: "Cloud.NBS.StorageServiceConfig"
                    Config: "CleanupThreshold: 42"
                }
            )", cms);

            // Apply CMS through the common entry point in both modes.
            ci.ApplyCMSConfigs(cms);

            // Apply BlobStorageConfig, DomainsConfig, NameserviceConfig and
            // DynamicNameserviceConfig in both configuration modes.
            const auto& config = *ci.KikimrConfig;
            UNIT_ASSERT_VALUES_EQUAL(42, config.GetBlobStorageConfig()
                .GetServiceSet().GetAvailabilityDomains(0));
            UNIT_ASSERT_VALUES_EQUAL(
                "cms", config.GetDomainsConfig().GetDomain(0).GetName());
            UNIT_ASSERT_VALUES_EQUAL(
                "cms", config.GetNameserviceConfig().GetClusterUUID());
            UNIT_ASSERT_VALUES_EQUAL(
                456, config.GetDynamicNameserviceConfig().GetMaxStaticNodeId());

            // Keep local LogConfig, StorageConfig and feature flags in YAML
            // mode. Preserve CLI monitoring and interconnect in both modes.
            UNIT_ASSERT_VALUES_EQUAL(
                useYamlConfig ? 3 : 7, config.GetLogConfig().GetDefaultLevel());
            UNIT_ASSERT_VALUES_EQUAL(
                1234, config.GetMonitoringConfig().GetMonitoringPort());
            UNIT_ASSERT(config.GetInterconnectConfig().GetStartTcp());
            UNIT_ASSERT_VALUES_EQUAL(
                useYamlConfig ? localThreshold : 42,
                ci.StorageConfig->GetCleanupThreshold());
            UNIT_ASSERT_VALUES_EQUAL(
                useYamlConfig,
                config.GetFeatureFlags().GetEnableNodeBrokerDeltaProtocol());
            UNIT_ASSERT(config.GetFeatureFlags().GetEnableVPatch());
        }
    }

    // Verify that the static configuration includes all sections when an RDMA
    // file is provided
    Y_UNIT_TEST(ShouldBuildAllBlockstoreConfigs)
    {
        TTempDir dir;
        const auto rdmaPath = dir.Path() / "rdma.txt";
        TOFStream(rdmaPath.GetPath()).Write("ClientEnabled: true");
        auto options = CreateOptions();
        options->RdmaConfig = rdmaPath.GetPath();
        auto ci = TConfigInitializerYdb(std::move(options));
        InitStaticConfigs(ci);

        const auto config = ci.GetCurrentBlockstoreConfig();
        TVector<const google::protobuf::FieldDescriptor*> fields;
        config.GetReflection()->ListFields(config, &fields);

        UNIT_ASSERT_VALUES_EQUAL(
            config.GetDescriptor()->field_count(),
            fields.size());
    }

    // Verify that storage initialization creates shared controls before the
    // remaining sections are initialized.
    Y_UNIT_TEST(ShouldInitializeSharedControlsDuringStorageInitialization)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        ci.InitServerConfig();

        // Create shared ICB controls before initializing the remaining
        // sections.
        ci.InitFeaturesConfig();
        ci.InitStorageConfig();

        UNIT_ASSERT(ci.StorageConfigControls);
    }

    // Verify that CMS-derived RDMA settings appear only in the current
    // configuration and previously returned snapshots remain unchanged.
    Y_UNIT_TEST(ShouldBuildIndependentBlockstoreConfigSnapshots)
    {
        // Save the initialized configuration before applying CMS.
        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);
        const auto staticConfig = ci.GetCurrentBlockstoreConfig();
        const auto staticText = staticConfig.SerializeAsString();
        UNIT_ASSERT(staticConfig.HasRdma());
        UNIT_ASSERT(!HasKnownFields(staticConfig.GetRdma()));
        UNIT_ASSERT(ci.RdmaConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            staticText,
            ci.GetCurrentBlockstoreConfig().SerializeAsString());

        // Apply CMS ports, RDMA settings and the ServerConfig YAML flag.
        NKikimrConfig::TAppConfig cms;
        auto* server = cms.AddNamedConfigs();
        server->SetName("Cloud.NBS.ServerAppConfig");
        server->SetConfig(R"(ServerConfig {
            Port: 12345
            DynamicYamlConfigurationEnabled: true
            RdmaClientEnabled: true
        })");
        auto* diagnostics = cms.AddNamedConfigs();
        diagnostics->SetName("Cloud.NBS.DiagnosticsConfig");
        diagnostics->SetConfig("NbsMonPort: 23456");
        ci.ApplyCustomCMSConfigs(cms);
        ci.InitRdmaConfig();

        // Check that both the current proto and the startup configuration
        // contain the CMS port values.
        auto current = ci.GetCurrentBlockstoreConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            12345,
            current.GetServer().GetServerConfig().GetPort());
        UNIT_ASSERT_VALUES_EQUAL(
            23456,
            current.GetDiagnostics().GetNbsMonPort());
        UNIT_ASSERT(current.GetRdma().GetClientEnabled());
        UNIT_ASSERT(
            current.GetServer().GetServerConfig()
                .GetDynamicYamlConfigurationEnabled());
        const auto aggregate = MakeBlockstoreConfig(
            current,
            *ci.StorageConfig,
            *ci.DiskAgentConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            12345,
            aggregate->GetServerConfig()->GetPort());
        UNIT_ASSERT_VALUES_EQUAL(
            23456,
            aggregate->GetDiagnosticsConfig()->GetNbsMonPort());

        // Change the returned protobuf message. Check that the initializer
        // still returns the CMS values and the initial snapshot remains
        // unchanged.
        current.MutableDiagnostics()->SetNbsMonPort(34567);
        UNIT_ASSERT_VALUES_EQUAL(
            23456,
            ci.GetCurrentBlockstoreConfig().GetDiagnostics().GetNbsMonPort());
        UNIT_ASSERT_VALUES_EQUAL(staticText, staticConfig.SerializeAsString());
    }

    // Verify that local legacy RDMA settings or the explicit RDMA file survive
    // unrelated dynamic updates and are restored after removing overrides.
    Y_UNIT_TEST(ShouldPreserveStaticRdmaConfigAcrossUnrelatedDynamicUpdates)
    {
        for (const bool useRdmaFile: {false, true}) {
            // Give legacy fields and the optional RDMA file different values
            // to check both sources and the file's precedence.
            TTempDir dir;
            const auto serverPath = dir.Path() / "server.txt";
            TOFStream(serverPath.GetPath()).Write(R"(ServerConfig {
                DynamicYamlConfigurationEnabled: true
                RdmaClientEnabled: true
                RdmaClientConfig { QueueSize: 128 }
            })");
            const auto diskAgentPath = dir.Path() / "disk-agent.txt";
            TOFStream(diskAgentPath.GetPath()).Write(
                "RdmaTarget { Server { QueueSize: 64 } }");
            auto options = CreateOptions();
            options->ServerConfig = serverPath.GetPath();
            options->DiskAgentConfig = diskAgentPath.GetPath();
            if (useRdmaFile) {
                const auto rdmaPath = dir.Path() / "rdma.txt";
                TOFStream(rdmaPath.GetPath()).Write(R"(
                    ClientEnabled: false
                    Client { QueueSize: 256 }
                    ServerEnabled: false
                    Server { QueueSize: 192 }
                )");
                options->RdmaConfig = rdmaPath.GetPath();
            }
            auto ci = TConfigInitializerYdb(std::move(options));
            InitStaticConfigs(ci);
            const auto staticConfig = ci.GetCurrentBlockstoreConfig();

            // Complete startup initialization independently of the saved base.
            // Runtime rebuilds must retain these local settings as well.
            if (!useRdmaFile) {
                ci.InitRdmaConfig();
            }
            const auto localRdma = ci.RdmaConfig->GetConfigProto();
            UNIT_ASSERT_VALUES_EQUAL(
                !useRdmaFile,
                localRdma.GetClientEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                !useRdmaFile,
                localRdma.GetServerEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                useRdmaFile ? 256 : 128,
                localRdma.GetClient().GetQueueSize());
            UNIT_ASSERT_VALUES_EQUAL(
                useRdmaFile ? 192 : 64,
                localRdma.GetServer().GetQueueSize());

            NProto::TBlockstoreConfig dynamicConfig;

            // Preserve local RDMA settings when only StorageService changes.
            {
                dynamicConfig.MutableStorageService()->SetCleanupThreshold(
                    300);
                const auto config = MakeStartupBlockstoreConfig(
                    staticConfig,
                    dynamicConfig,
                    ci.StorageConfigControls,
                    /*extraParameters=*/{}).Config;
                UNIT_ASSERT_VALUES_EQUAL(
                    localRdma.DebugString(),
                    config->GetRdmaConfig()->GetConfigProto().DebugString());
                UNIT_ASSERT_VALUES_EQUAL(
                    300,
                    config->GetStorageConfig()->GetCleanupThreshold());
            }

            // Apply explicit RDMA overrides over the same local base.
            {
                auto* rdma = dynamicConfig.MutableRdma();
                rdma->CopyFrom(localRdma);
                rdma->SetClientEnabled(useRdmaFile);
                rdma->SetServerEnabled(useRdmaFile);
                rdma->MutableClient()->SetQueueSize(512);
                rdma->MutableServer()->SetQueueSize(384);
                const auto config = MakeStartupBlockstoreConfig(
                    staticConfig,
                    dynamicConfig,
                    ci.StorageConfigControls,
                    /*extraParameters=*/{}).Config;
                UNIT_ASSERT_VALUES_EQUAL(
                    dynamicConfig.GetRdma().DebugString(),
                    config->GetRdmaConfig()->GetConfigProto().DebugString());
                UNIT_ASSERT_VALUES_EQUAL(
                    300,
                    config->GetStorageConfig()->GetCleanupThreshold());
            }

            // Restore local settings after removing the entire dynamic source.
            {
                dynamicConfig.Clear();
                const auto config = MakeStartupBlockstoreConfig(
                    staticConfig,
                    dynamicConfig,
                    ci.StorageConfigControls,
                    /*extraParameters=*/{}).Config;
                UNIT_ASSERT_VALUES_EQUAL(
                    localRdma.DebugString(),
                    config->GetRdmaConfig()->GetConfigProto().DebugString());
                UNIT_ASSERT_VALUES_EQUAL(
                    ci.StorageConfig->GetCleanupThreshold(),
                    config->GetStorageConfig()->GetCleanupThreshold());
            }
        }
    }

    Y_UNIT_TEST(ShouldLoadStorageConfigFromCms)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);

        NKikimrConfig::TAppConfig appCfg;
        auto& featuresCfg = *appCfg.MutableNamedConfigs();

        {
            auto* featureCfg = featuresCfg.Add();
            featureCfg->SetName("Cloud.NBS.FeaturesConfig");
            auto configStr = R"(Features { Name: "Balancer" Whitelist { CloudIds: "yc.disk-manager.cloud" }})";
            featureCfg->SetConfig(configStr);
        }

        {
            auto* featureCfg = featuresCfg.Add();
            featureCfg->SetName("Cloud.NBS.StorageServiceConfig");
            auto configStr = R"(MultipartitionVolumesEnabled: true)";
            featureCfg->SetConfig(configStr);
        }

        ci.ApplyCustomCMSConfigs(appCfg);
        UNIT_ASSERT_VALUES_EQUAL(true, !!ci.StorageConfig);
        UNIT_ASSERT_VALUES_EQUAL(true, ci.StorageConfig->IsBalancerFeatureEnabled(
            "yc.disk-manager.cloud",
            "yc.disk-manager.folder",
            ""));
        UNIT_ASSERT_VALUES_EQUAL(true, ci.StorageConfig->GetMultipartitionVolumesEnabled());
    }

    Y_UNIT_TEST(ShouldUpdateStorageConfigWithFeaturesFromCms)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);

        {
            NProto::TFeaturesConfig config;
            ci.FeaturesConfig =
                std::make_shared<NFeatures::TFeaturesConfig>(config);

            auto storageConfigStr = R"(MultipartitionVolumesEnabled: true)";
            NProto::TStorageServiceConfig storageConfig;
            ParseProtoTextFromString(storageConfigStr, storageConfig);

            ci.StorageConfig = std::make_shared<NStorage::TStorageConfig>(
                storageConfig,
                ci.FeaturesConfig);
        }

        NKikimrConfig::TAppConfig appCfg;
        auto& featuresCfg = *appCfg.MutableNamedConfigs();

        {
            auto* featureCfg = featuresCfg.Add();
            featureCfg->SetName("Cloud.NBS.FeaturesConfig");
            auto configStr = R"(Features { Name: "Balancer" Whitelist { CloudIds: "yc.disk-manager.cloud" }})";
            featureCfg->SetConfig(configStr);
        }

        ci.ApplyCustomCMSConfigs(appCfg);
        UNIT_ASSERT_VALUES_EQUAL(true, !!ci.StorageConfig);
        UNIT_ASSERT_VALUES_EQUAL(true, ci.StorageConfig->IsBalancerFeatureEnabled(
            "yc.disk-manager.cloud",
            "yc.disk-manager.folder",
            ""));
        UNIT_ASSERT_VALUES_EQUAL(true, ci.StorageConfig->GetMultipartitionVolumesEnabled());
    }

    Y_UNIT_TEST(ShouldIgnoreUnknownFieldsAndComponentsInStaticLogConfig)
    {
        auto configStr = R"(
            Entry {
                Component: "BLOCKSTORE_SERVER"
                Level: 6
            }
            Entry {
                Component: "UNKNOWN_COMPONENT"
                Level: 6
            }
            SysLog: true
            DefaultLevel: 4
            UnknownField: "xxx"
            SysLogService: "NBS_SERVER"
        )";

        TTempDir dir;
        auto configPath = dir.Path() / "component.txt";

        TOFStream(configPath.GetPath()).Write(configStr);

        auto options = CreateOptions();

        // - TConfigInitializerYdbBase
        options->LogConfig = configPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));

        // - TConfigInitializerYdbBase
        UNIT_ASSERT_NO_EXCEPTION(ci.InitKikimrConfig());

        const auto& logConfig = ci.KikimrConfig->GetLogConfig();
        UNIT_ASSERT(logConfig.GetSysLog());
        UNIT_ASSERT(logConfig.GetIgnoreUnknownComponents());
        UNIT_ASSERT_VALUES_EQUAL(4, logConfig.GetDefaultLevel());
        UNIT_ASSERT_VALUES_EQUAL("NBS_SERVER", logConfig.GetSysLogService());
        UNIT_ASSERT_VALUES_EQUAL(2, logConfig.EntrySize());
        UNIT_ASSERT_VALUES_EQUAL(
            "BLOCKSTORE_SERVER",
            logConfig.GetEntry(0).GetComponent());
        UNIT_ASSERT_VALUES_EQUAL(6, logConfig.GetEntry(0).GetLevel());
        UNIT_ASSERT_VALUES_EQUAL(
            "UNKNOWN_COMPONENT",
            logConfig.GetEntry(1).GetComponent());
        UNIT_ASSERT_VALUES_EQUAL(6, logConfig.GetEntry(1).GetLevel());
    }

    Y_UNIT_TEST(ShouldIgnoreUnknownFieldsInStaticNbsConfigs)
    {
        auto configStr = R"(
            NoSuchField: "x"
        )";

        TTempDir dir;
        auto configPath = dir.Path() / "component.txt";

        TOFStream(configPath.GetPath()).Write(configStr);

        auto options = CreateOptions();

        // clang-format off
        // - TConfigInitializerCommon: TOptionsBase, TOptionsCommon
        options->DiagnosticsConfig       =
        options->DiscoveryConfig         =
        options->DiskAgentConfig         =
        options->DiskRegistryProxyConfig =
        options->EndpointConfig          =
        options->ServerConfig            =
        options->RdmaConfig              =
        options->CellsConfig             = configPath.GetPath();
        // - TConfigInitializerYdb: TOptionsYdb
        options->FeaturesConfig     =
        options->LogbrokerConfig    =
        options->NotifyConfig       =
        options->StatsUploadConfig  =
        options->StorageConfig      =
        options->IamConfig          =
        options->KmsConfig          =
        options->RootKmsConfig      =
        options->ComputeConfig      =
        options->LocalNVMeConfig    = configPath.GetPath();
        // clang-format on

        auto ci = TConfigInitializerYdb(std::move(options));

        // - TConfigInitializerCommon
        UNIT_ASSERT_NO_EXCEPTION(ci.InitServerConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitDiagnosticsConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitDiscoveryConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitDiskAgentConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitDiskRegistryProxyConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitEndpointConfig());
        // InitHostPerformanceProfile() - not loaded from file
        // InitSpdkEnvConfig()          - not loaded from file
        UNIT_ASSERT_NO_EXCEPTION(ci.InitRdmaConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitCellsConfig());
        // - TConfigInitializerYdb
        UNIT_ASSERT_NO_EXCEPTION(ci.InitFeaturesConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitLogbrokerConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitNotifyConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitStatsUploadConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitStorageConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitIamClientConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitKmsClientConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitRootKmsConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitComputeClientConfig());
        UNIT_ASSERT_NO_EXCEPTION(ci.InitLocalNVMeConfig());
    }

    Y_UNIT_TEST(ShouldIgnoreUnknownFieldsInCmsConfigs)
    {
        auto configStr = R"(
             NoSuchField: "x"
        )";

        // clang-format off
        // Elements ordered as in TConfigInitializerYdb::ApplyNamedConfigs()
        const TVector<TString> configNames {
            "ActorSystemConfig",
            "AuthConfig",
            "DiagnosticsConfig",
            "DiscoveryServiceConfig",
            "DiskAgentConfig",
            "DiskRegistryProxyConfig",
            "FeaturesConfig",
            "InterconnectConfig",
            "LogbrokerConfig",
            "LogConfig",
            "MonitoringConfig",
            "NotifyConfig",
            "ServerAppConfig",
            "SpdkEnvConfig",
            "StorageServiceConfig",
            "YdbStatsConfig",
            "IamClientConfig",
            "KmsClientConfig",
            "RootKmsConfig",
            "ComputeClientConfig",
            "LocalNVMeConfig",
        };
        // clang-format on

        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);

        ci.KikimrConfig = std::make_shared<NKikimrConfig::TAppConfig>();
        NKikimrConfig::TAppConfig appCfg;
        auto& directFullNamedConfigs = *appCfg.MutableNamedConfigs();

        for (const auto& configName: configNames) {
            auto* namedConfig = directFullNamedConfigs.Add();
            namedConfig->SetName("Cloud.NBS." + configName);
            namedConfig->SetConfig(configStr);
        }

        UNIT_ASSERT_NO_EXCEPTION(ci.ApplyCMSConfigs(appCfg));
    }

    Y_UNIT_TEST(ShouldApplyCmsConfigsInAnyOrder)
    {
        auto configStr = "";

        // clang-format off
        // Elements ordered as in TConfigInitializerYdb::ApplyNamedConfigs()
        const TVector<TString> configNames {
            "ActorSystemConfig",
            "AuthConfig",
            "DiagnosticsConfig",
            "DiscoveryServiceConfig",
            "DiskAgentConfig",
            "DiskRegistryProxyConfig",
            "FeaturesConfig",
            "InterconnectConfig",
            "LogbrokerConfig",
            "LogConfig",
            "MonitoringConfig",
            "NotifyConfig",
            "ServerAppConfig",
            "SpdkEnvConfig",
            "StorageServiceConfig",
            "YdbStatsConfig",
            "IamClientConfig",
            "KmsClientConfig",
            "RootKmsConfig",
            "ComputeClientConfig",
            "LocalNVMeConfig",
        };
        // clang-format on

        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);

        // To detect possible mutual dependencies:
        //  - one at time
        //  - all at once, direct and reverse order

        // 1. One at time
        {
            for (const auto& configName: configNames) {
                ci.KikimrConfig = std::make_shared<NKikimrConfig::TAppConfig>();
                NKikimrConfig::TAppConfig appCfg;
                auto& namedConfigs = *appCfg.MutableNamedConfigs();

                ::NKikimrConfig::TNamedConfig* namedConfig = nullptr;
                for (auto i = 0; i < 3; i++) {
                    // May be several NamedConfigs[] with same name
                    namedConfig = namedConfigs.Add();
                    namedConfig->SetName("Cloud.NBS." + configName);
                    namedConfig->SetConfig(configStr);
                }

                Cerr << Endl << "Apply NamedConfigs['" << namedConfig->GetName()
                     << "']" << Endl;
                UNIT_ASSERT_NO_EXCEPTION(ci.ApplyCMSConfigs(appCfg));
            }
        }

        // 2. All at once, direct order, single entities
        {
            ci.KikimrConfig = std::make_shared<NKikimrConfig::TAppConfig>();
            NKikimrConfig::TAppConfig appCfg;
            auto& namedConfigs = *appCfg.MutableNamedConfigs();

            for (const auto& configName: configNames) {
                auto* namedConfig = namedConfigs.Add();
                namedConfig->SetName("Cloud.NBS." + configName);
                namedConfig->SetConfig(configStr);
            }

            Cerr << Endl << "Apply all NamedConfigs[] in direct order" << Endl;
            UNIT_ASSERT_NO_EXCEPTION(ci.ApplyCMSConfigs(appCfg));
        }

        // 3. All at once, reverse order, multiple entities
        {
            ci.KikimrConfig = std::make_shared<NKikimrConfig::TAppConfig>();
            NKikimrConfig::TAppConfig appCfg;
            auto& namedConfigs = *appCfg.MutableNamedConfigs();

            for (auto i = 0; i < 3; i++) {
                // May be several NamedConfigs[] with same name
                for (auto configName = configNames.rbegin();
                     configName != configNames.rend();
                     configName++)
                {
                    auto* namedConfig = namedConfigs.Add();
                    namedConfig->SetName("Cloud.NBS." + *configName);
                    namedConfig->SetConfig(configStr);
                }
            }

            Cerr << Endl << "Apply all NamedConfigs[] in reverse order" << Endl;
            UNIT_ASSERT_NO_EXCEPTION(ci.ApplyCMSConfigs(appCfg));
        }
    }

    Y_UNIT_TEST(ShouldInitHostPerformanceProfile)
    {
        NClient::THostPerformanceProfile expected = {
            .CpuCount = 60,
            .NetworkMbitThroughput = 20'000,
            .IsTightServiceMemoryPlatform = true,
        };

        TTempDir dir;

        auto throttlingConfigStr = Sprintf(
            R"({
              "interfaces": [{"eth0": {"speed": "%d"}}],
              "compute_cores_num": %d,
              "is_tight_service_memory_platform": %s
            })",
            expected.NetworkMbitThroughput,
            expected.CpuCount,
            expected.IsTightServiceMemoryPlatform ? "true" : "false");

        auto throttlingConfigPath = dir.Path() / "nbs-throttling.txt";
        TOFStream(throttlingConfigPath.GetPath()).Write(throttlingConfigStr);

        auto clientConfigStr = Sprintf(R"(
            ClientConfig {
                ThrottlingConfig {
                    InfraThrottlingConfigPath: "%s"
                }
            })",
            throttlingConfigPath.GetPath().c_str());

        auto clientConfigPath = dir.Path() / "nbs-client.txt";
        TOFStream(clientConfigPath.GetPath()).Write(clientConfigStr);

        auto options = CreateOptions();
        options->EndpointConfig = clientConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitEndpointConfig();
        ci.InitHostPerformanceProfile();

        auto& actual = ci.HostPerformanceProfile;
        UNIT_ASSERT_VALUES_EQUAL(
            expected.CpuCount, actual.CpuCount);
        UNIT_ASSERT_VALUES_EQUAL(
            expected.NetworkMbitThroughput, actual.NetworkMbitThroughput);
        UNIT_ASSERT_VALUES_EQUAL(
            expected.IsTightServiceMemoryPlatform,
            actual.IsTightServiceMemoryPlatform);
    }

    Y_UNIT_TEST(ShouldInitHostPerformanceProfileWithoutThrottlingConfigFile)
    {
        TTempDir dir;
        auto wrongPath = dir.Path() / "nbs-throttling.txt";
        auto clientConfigStr = Sprintf(R"(
            ClientConfig {
                ThrottlingConfig {
                    InfraThrottlingConfigPath: "%s"
                    DefaultHostCpuCount: 42
                    DefaultNetworkMbitThroughput: 325
                }
            })",
            wrongPath.GetPath().c_str());

        auto clientConfigPath = dir.Path() / "nbs-client.txt";
        TOFStream(clientConfigPath.GetPath()).Write(clientConfigStr);

        auto options = CreateOptions();
        options->EndpointConfig = clientConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitEndpointConfig();
        ci.InitHostPerformanceProfile();

        auto& actual = ci.HostPerformanceProfile;
        UNIT_ASSERT_VALUES_EQUAL(42, actual.CpuCount);
        UNIT_ASSERT_VALUES_EQUAL(325, actual.NetworkMbitThroughput);
        UNIT_ASSERT_VALUES_EQUAL(false, actual.IsTightServiceMemoryPlatform);
    }

    Y_UNIT_TEST(ShouldInitHostPerformanceProfileWithInvalidThrottlingConfigFile)
    {
        TTempDir dir;
        auto throttlingConfigStr = R"(
            {"interfaces": [{"eth0": {"speed": "-1"}}], "compute_cores_num": -42, "is_tight_service_memory_platform": 11}
        )";

        auto throttlingConfigPath = dir.Path() / "nbs-throttling.txt";
        TOFStream(throttlingConfigPath.GetPath()).Write(throttlingConfigStr);

        auto clientConfigStr = Sprintf(R"(
            ClientConfig {
                ThrottlingConfig {
                    InfraThrottlingConfigPath: "%s"
                    DefaultHostCpuCount: 42
                    DefaultNetworkMbitThroughput: 325
                }
            })",
            throttlingConfigPath.GetPath().c_str());

        auto clientConfigPath = dir.Path() / "nbs-client.txt";
        TOFStream(clientConfigPath.GetPath()).Write(clientConfigStr);

        auto options = CreateOptions();
        options->EndpointConfig = clientConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitEndpointConfig();
        ci.InitHostPerformanceProfile();

        auto& actual = ci.HostPerformanceProfile;
        UNIT_ASSERT_VALUES_EQUAL(42, actual.CpuCount);
        UNIT_ASSERT_VALUES_EQUAL(325, actual.NetworkMbitThroughput);
        UNIT_ASSERT_VALUES_EQUAL(false, actual.IsTightServiceMemoryPlatform);
    }

    Y_UNIT_TEST(ShouldInitKikimrFeatures)
    {
        TTempDir dir;
        auto configPath = dir.Path() / "kikimr-features.txt";

        {
            TOFStream(configPath.GetPath()).Write("");

            auto options = std::make_shared<TOptionsYdb>();
            options->KikimrFeaturesConfig = configPath.GetPath();

            auto ci = TConfigInitializerYdb(std::move(options));
            ci.InitKikimrConfig();

            UNIT_ASSERT(ci.KikimrConfig->GetFeatureFlags().GetEnableVPatch());
        }

        {
            auto configStr = R"(
                EnableVPatch: false
            )";

            TOFStream(configPath.GetPath()).Write(configStr);

            auto options = CreateOptions();
            options->KikimrFeaturesConfig = configPath.GetPath();

            auto ci = TConfigInitializerYdb(std::move(options));
            ci.InitKikimrConfig();

            UNIT_ASSERT(!ci.KikimrConfig->GetFeatureFlags().GetEnableVPatch());
        }

        {
            auto options = CreateOptions();

            auto ci = TConfigInitializerYdb(std::move(options));
            ci.InitKikimrConfig();

            UNIT_ASSERT(ci.KikimrConfig->GetFeatureFlags().GetEnableVPatch());
        }
    }

    Y_UNIT_TEST(ShouldLoadAllowedKikimrFeaturesFromCms)
    {
        std::vector<std::string> featureNames = {
            "EnableNodeBrokerDeltaProtocol"};

        ShouldLoadKikimrFeaturesFromCms(featureNames, true);
    }

    Y_UNIT_TEST(ShouldNotLoadUnallowedKikimrFeaturesFromCms)
    {
        std::vector<std::string> featureNames = {
            "EnableSchemeBoard",
            "EnableGracefulShutdown"};

        ShouldLoadKikimrFeaturesFromCms(featureNames, false);
    }

    Y_UNIT_TEST(ShouldAdaptNodeRegistrationParams)
    {
        TTempDir dir;

        auto serverConfigPath = dir.Path() / "nbs-server.txt";

        auto serverConfigStr = R"(ServerConfig {
                NodeRegistrationMaxAttempts: 100
                NodeRegistrationTimeout: 200
                NodeRegistrationErrorTimeout: 300
                NodeRegistrationToken: "xyz"
                NodeType: "abc"
            }
        )";

        TOFStream(serverConfigPath.GetPath()).Write(serverConfigStr);

        auto storageConfigPath = dir.Path() / "nbs-storage.txt";

        TOFStream(storageConfigPath.GetPath()).Write("");

        auto options = CreateOptions();
        options->ServerConfig = serverConfigPath.GetPath();
        options->StorageConfig = storageConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitServerConfig();
        ci.InitStorageConfig();

        const auto proto = ci.StorageConfig->GetEffectiveStorageConfigProto();

        UNIT_ASSERT_VALUES_EQUAL(100, proto.GetNodeRegistrationMaxAttempts());
        UNIT_ASSERT_VALUES_EQUAL(200, proto.GetNodeRegistrationTimeout());
        UNIT_ASSERT_VALUES_EQUAL(300, proto.GetNodeRegistrationErrorTimeout());
        UNIT_ASSERT_VALUES_EQUAL("xyz", proto.GetNodeRegistrationToken());
        UNIT_ASSERT_VALUES_EQUAL("abc", proto.GetNodeType());
    }

    Y_UNIT_TEST(ShouldNotReplaceNodeRegistrationParamsInStorageConfig)
    {
        TTempDir dir;

        auto serverConfigPath = dir.Path() / "nbs-server.txt";

        auto serverConfigStr = R"(ServerConfig {
                NodeRegistrationMaxAttempts: 100
                NodeRegistrationTimeout: 200
                NodeRegistrationErrorTimeout: 300
                NodeRegistrationToken: "xyz"
                NodeType: "abc"
            }
        )";

        TOFStream(serverConfigPath.GetPath()).Write(serverConfigStr);

        auto storageConfigPath = dir.Path() / "nbs-storage.txt";

        auto storageConfigStr = R"(
            NodeType: "123"
        )";

        TOFStream(storageConfigPath.GetPath()).Write(storageConfigStr);

        auto options = CreateOptions();
        options->ServerConfig = serverConfigPath.GetPath();
        options->StorageConfig = storageConfigPath.GetPath();

        auto ci = TConfigInitializerYdb(std::move(options));
        ci.InitServerConfig();
        ci.InitStorageConfig();

        const auto proto = ci.StorageConfig->GetEffectiveStorageConfigProto();

        UNIT_ASSERT_VALUES_EQUAL(100, proto.GetNodeRegistrationMaxAttempts());
        UNIT_ASSERT_VALUES_EQUAL(200, proto.GetNodeRegistrationTimeout());
        UNIT_ASSERT_VALUES_EQUAL(300, proto.GetNodeRegistrationErrorTimeout());
        UNIT_ASSERT_VALUES_EQUAL("xyz", proto.GetNodeRegistrationToken());
        UNIT_ASSERT_VALUES_EQUAL("123", proto.GetNodeType());
    }

    Y_UNIT_TEST(ShouldAdaptNodeRegistrationParamsWhenLoadingFromCms)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);

        NKikimrConfig::TAppConfig appCfg;
        auto* serverCfg = appCfg.MutableNamedConfigs()->Add();

        serverCfg->SetName("Cloud.NBS.ServerAppConfig");
        auto serverConfigStr = R"(ServerConfig {
                NodeRegistrationMaxAttempts: 100
                NodeRegistrationTimeout: 200
                NodeRegistrationErrorTimeout: 300
                NodeRegistrationToken: "xyz"
                NodeType: "abc"
            }
        )";
        serverCfg->SetConfig(serverConfigStr);

        auto* storageCfg = appCfg.MutableNamedConfigs()->Add();
        storageCfg->SetName("Cloud.NBS.StorageServiceConfig");
        storageCfg->SetConfig("");

        ci.ApplyCustomCMSConfigs(appCfg);

        const auto proto = ci.StorageConfig->GetEffectiveStorageConfigProto();

        UNIT_ASSERT_VALUES_EQUAL(100, proto.GetNodeRegistrationMaxAttempts());
        UNIT_ASSERT_VALUES_EQUAL(200, proto.GetNodeRegistrationTimeout());
        UNIT_ASSERT_VALUES_EQUAL(300, proto.GetNodeRegistrationErrorTimeout());
        UNIT_ASSERT_VALUES_EQUAL("xyz", proto.GetNodeRegistrationToken());
        UNIT_ASSERT_VALUES_EQUAL("abc", proto.GetNodeType());
    }

    Y_UNIT_TEST(ShouldNotReplaceNodeRegistrationParamsInStorageConfigWithCms)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        InitStaticConfigs(ci);

        NKikimrConfig::TAppConfig appCfg;
        auto* serverCfg = appCfg.MutableNamedConfigs()->Add();

        serverCfg->SetName("Cloud.NBS.ServerAppConfig");
        auto serverConfigStr = R"(ServerConfig {
                NodeRegistrationMaxAttempts: 100
                NodeRegistrationTimeout: 200
                NodeRegistrationErrorTimeout: 300
                NodeRegistrationToken: "xyz"
                NodeType: "abc"
            }
        )";
        serverCfg->SetConfig(serverConfigStr);

        auto* storageCfg = appCfg.MutableNamedConfigs()->Add();
        storageCfg->SetName("Cloud.NBS.StorageServiceConfig");
        auto storageConfigStr = R"(
            NodeType: "123"
        )";
        storageCfg->SetConfig(storageConfigStr);

        ci.ApplyCustomCMSConfigs(appCfg);

        const auto proto = ci.StorageConfig->GetEffectiveStorageConfigProto();

        UNIT_ASSERT_VALUES_EQUAL(100, proto.GetNodeRegistrationMaxAttempts());
        UNIT_ASSERT_VALUES_EQUAL(200, proto.GetNodeRegistrationTimeout());
        UNIT_ASSERT_VALUES_EQUAL(300, proto.GetNodeRegistrationErrorTimeout());
        UNIT_ASSERT_VALUES_EQUAL("xyz", proto.GetNodeRegistrationToken());
        UNIT_ASSERT_VALUES_EQUAL("123", proto.GetNodeType());
    }

    Y_UNIT_TEST(ShouldLoadSystemTabletBackupPathFromFile)
    {
        const TVector<TString> backupPaths = {"", "/var/backup/nbs"};
        for (const auto& backupPath: backupPaths) {
            TTempDir dir;
            const auto configPath = dir.Path() / "nbs-service.txt";
            TOFStream(configPath.GetPath())
                .Write(
                    TStringBuilder()
                    << "SystemTabletBackupDirPath: \"" << backupPath << "\"");

            auto options = CreateOptions();
            options->StorageConfig = configPath.GetPath();
            auto ci = TConfigInitializerYdb(std::move(options));
            ci.InitKikimrConfig();
            ci.InitFeaturesConfig();
            ci.InitStorageConfig();

            UNIT_ASSERT_VALUES_EQUAL(
                backupPath,
                ci.StorageConfig->GetSystemTabletBackupDirPath());
            UNIT_ASSERT_VALUES_EQUAL(
                !backupPath.empty(),
                ci.KikimrConfig->HasSystemTabletBackupConfig());
            UNIT_ASSERT_VALUES_EQUAL(
                backupPath,
                ci.KikimrConfig->GetSystemTabletBackupConfig()
                    .GetFilesystem()
                    .GetPath());
        }
    }

    Y_UNIT_TEST(ShouldApplySystemTabletBackupPathFromCms)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        ci.InitKikimrConfig();
        InitStaticConfigs(ci);

        const TVector<TString> backupPaths = {
            "/var/backup/nbs",
            "/var/backup/nbs-new",
            ""};
        for (const auto& backupPath: backupPaths) {
            NKikimrConfig::TAppConfig appCfg;
            auto* namedConfig = appCfg.AddNamedConfigs();
            namedConfig->SetName("Cloud.NBS.StorageServiceConfig");
            namedConfig->SetConfig(
                TStringBuilder()
                << "SystemTabletBackupDirPath: \"" << backupPath << "\"");
            ci.ApplyCMSConfigs(std::move(appCfg));

            UNIT_ASSERT_VALUES_EQUAL(
                backupPath,
                ci.StorageConfig->GetSystemTabletBackupDirPath());
            UNIT_ASSERT_VALUES_EQUAL(
                !backupPath.empty(),
                ci.KikimrConfig->HasSystemTabletBackupConfig());
            const auto& backupConfig =
                ci.KikimrConfig->GetSystemTabletBackupConfig();
            UNIT_ASSERT_VALUES_EQUAL(
                !backupPath.empty(),
                backupConfig.HasFilesystem());
            UNIT_ASSERT_VALUES_EQUAL(
                backupPath,
                backupConfig.GetFilesystem().GetPath());
        }
    }

    Y_UNIT_TEST(ShouldTakeOtherSystemTabletBackupSettingsFromCms)
    {
        const TVector<TString> localPaths = {"", "/var/backup/local"};
        const TVector<TString> namedPaths = {"/var/backup/named-cms", ""};
        for (const bool useYamlConfig: {false, true}) {
            for (const auto& localPath: localPaths) {
                TTempDir dir;
                const auto configPath = dir.Path() / "nbs-service.txt";
                TString storageText;
                if (localPath) {
                    storageText = TStringBuilder()
                                  << "SystemTabletBackupDirPath: \""
                                  << localPath << "\"";
                }
                TOFStream(configPath.GetPath()).Write(storageText);

                const auto serverPath = dir.Path() / "nbs-server.txt";
                TOFStream(serverPath.GetPath())
                    .Write(
                        TStringBuilder()
                        << "ServerConfig { DynamicYamlConfigurationEnabled: "
                        << (useYamlConfig ? "true" : "false") << " }");

                auto options = CreateOptions();
                options->StorageConfig = configPath.GetPath();
                options->ServerConfig = serverPath.GetPath();
                auto ci = TConfigInitializerYdb(std::move(options));
                ci.InitKikimrConfig();
                InitStaticConfigs(ci);

                for (const auto& namedPath: namedPaths) {
                    NKikimrConfig::TAppConfig appCfg;
                    auto* cmsBackupConfig =
                        appCfg.MutableSystemTabletBackupConfig();
                    cmsBackupConfig->MutableFilesystem()->SetPath(
                        "/var/backup/cms");
                    cmsBackupConfig->SetMaxBackupsLimit(7);
                    cmsBackupConfig->AddExcludeTabletIds(123);
                    auto* namedConfig = appCfg.AddNamedConfigs();
                    namedConfig->SetName("Cloud.NBS.StorageServiceConfig");
                    namedConfig->SetConfig(
                        TStringBuilder() << "SystemTabletBackupDirPath: \""
                                         << namedPath << "\"");

                    ci.ApplyCMSConfigs(std::move(appCfg));

                    TString storagePath = localPath;
                    if (!storagePath && !useYamlConfig) {
                        storagePath = namedPath;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(
                        storagePath,
                        ci.StorageConfig->GetSystemTabletBackupDirPath());
                    UNIT_ASSERT_VALUES_EQUAL(
                        !storagePath.empty(),
                        ci.KikimrConfig->HasSystemTabletBackupConfig());
                    if (!storagePath) {
                        continue;
                    }

                    const auto& backupConfig =
                        ci.KikimrConfig->GetSystemTabletBackupConfig();
                    UNIT_ASSERT_VALUES_EQUAL(
                        storagePath,
                        backupConfig.GetFilesystem().GetPath());
                    UNIT_ASSERT_VALUES_EQUAL(
                        7,
                        backupConfig.GetMaxBackupsLimit());
                    UNIT_ASSERT_VALUES_EQUAL(
                        1,
                        backupConfig.GetExcludeTabletIds().size());
                    UNIT_ASSERT_VALUES_EQUAL(
                        123,
                        backupConfig.GetExcludeTabletIds(0));
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldDisableSystemTabletBackupsForTemporaryServer)
    {
        const TVector<TString> localPaths = {"", "/var/backup/local"};
        const TVector<TString> namedPaths = {"", "/var/backup/named-cms"};
        for (const bool useYamlConfig: {false, true}) {
            for (const auto& localPath: localPaths) {
                TTempDir dir;
                const auto configPath = dir.Path() / "nbs-service.txt";
                TOFStream(configPath.GetPath())
                    .Write(
                        TStringBuilder() << "SystemTabletBackupDirPath: \""
                                         << localPath << "\"");

                const auto serverPath = dir.Path() / "nbs-server.txt";
                TOFStream(serverPath.GetPath())
                    .Write(
                        TStringBuilder()
                        << "ServerConfig { DynamicYamlConfigurationEnabled: "
                        << (useYamlConfig ? "true" : "false") << " }");

                auto options = CreateOptions();
                options->ServerConfig = serverPath.GetPath();
                options->TemporaryServer = true;
                options->StorageConfig = configPath.GetPath();
                auto ci = TConfigInitializerYdb(std::move(options));
                ci.InitKikimrConfig();
                InitStaticConfigs(ci);
                UNIT_ASSERT(!ci.KikimrConfig->HasSystemTabletBackupConfig());

                for (const bool useCmsBackupConfig: {false, true}) {
                    for (const auto& namedPath: namedPaths) {
                        NKikimrConfig::TAppConfig appCfg;
                        if (useCmsBackupConfig) {
                            auto* backupConfig =
                                appCfg.MutableSystemTabletBackupConfig();
                            backupConfig->MutableFilesystem()->SetPath(
                                "/var/backup/cms");
                            backupConfig->SetMaxBackupsLimit(7);
                            backupConfig->AddExcludeTabletIds(123);
                        }
                        auto* namedConfig = appCfg.AddNamedConfigs();
                        namedConfig->SetName("Cloud.NBS.StorageServiceConfig");
                        namedConfig->SetConfig(
                            TStringBuilder() << "SystemTabletBackupDirPath: \""
                                             << namedPath << "\"");

                        ci.ApplyCMSConfigs(std::move(appCfg));

                        UNIT_ASSERT(
                            !ci.KikimrConfig->HasSystemTabletBackupConfig());
                    }
                }
            }
        }
    }

    // Verify that a static VolumeThrottling file populates the aggregate
    // config.
    Y_UNIT_TEST(ShouldLoadVolumeThrottlingConfiguration)
    {
        // Load a static throttling rule for a selected disk.
        TTempDir dir;
        const auto path = dir.Path() / "volume-throttling.txt";
        TOFStream(path.GetPath()).Write(
            "Rules { Disks { DiskIds: \"disk\" } "
            "Coefficients { MaxReadBandwidth: 0.5 } }");
        auto options = CreateOptions();
        options->VolumeThrottlingConfig = path.GetPath();
        TConfigInitializerYdb ci(std::move(options));
        ci.InitVolumeThrottlingConfig();

        // Check that the aggregate contains the rule from the file.
        const auto config = ci.GetCurrentBlockstoreConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            "disk",
            config.GetVolumeThrottling().GetRules(0).GetDisks().GetDiskIds(0));
    }

    // Verify that static VolumeThrottling retains known fields and warns about
    // rules whose selectors are unsupported.
    Y_UNIT_TEST(ShouldIgnoreUnknownStaticVolumeThrottlingFields)
    {
        TTempDir dir;
        const auto path = dir.Path() / "volume-throttling.txt";
        TOFStream(path.GetPath()).Write(
            "Rules { Filter { CloudIds: \"cloud\" FutureZone: \"zone\" } "
            "Coefficients { MaxReadBandwidth: 0.5 FutureCoefficient: 0.25 } }\n"
            "Rules { FutureSelector {} Coefficients { MaxReadBandwidth: 2 } }\n"
            "Rules { Filter {} Coefficients {} }");
        auto options = CreateOptions();
        options->VolumeThrottlingConfig = path.GetPath();
        TStringStream warnings;
        TConfigInitializerYdb ci(std::move(options));
        ci.Log = TLog(MakeHolder<TStreamLogBackend>(&warnings));

        // Retain the known rule and existing static empty-rule behavior.
        ci.InitVolumeThrottlingConfig();
        const auto& config = ci.VolumeThrottlingConfig;
        UNIT_ASSERT_VALUES_EQUAL(2, config.RulesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "cloud", config.GetRules(0).GetFilter().GetCloudIds(0));
        UNIT_ASSERT_VALUES_EQUAL(
            0.5, config.GetRules(0).GetCoefficients().GetMaxReadBandwidth());
        UNIT_ASSERT(config.GetRules(1).HasCoefficients());
        UNIT_ASSERT_STRING_CONTAINS(
            warnings.Str(),
            "Skip VolumeThrottling.Rules[1]: no known selector (Filter or Disks)");
    }

    // Verify that loading a VolumeThrottling file rejects coefficients above
    // one.
    Y_UNIT_TEST(ShouldRejectInvalidStaticVolumeThrottling)
    {
        TTempDir dir;
        const auto path = dir.Path() / "volume-throttling.txt";
        TOFStream(path.GetPath()).Write(
            "Rules { Filter {} Coefficients { MaxReadBandwidth: 2 } }");
        auto options = CreateOptions();
        options->VolumeThrottlingConfig = path.GetPath();
        TConfigInitializerYdb ci(std::move(options));
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ci.InitVolumeThrottlingConfig(),
            yexception,
            "Invalid volume throttling coefficients");
    }

    Y_UNIT_TEST(ShouldLoadStaticLatencySliSectionFromFile)
    {
        TTempDir dir;
        const auto path = dir.Path() / "nbs-latency-sli.txt";
        TOFStream(path.GetPath()).Write(R"(
            Enabled: true

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 0      EndBytes: 16384   ThresholdUs: 1000 },
                  { StartBytes: 16384  EndBytes: 131072  ThresholdUs: 2000 },
                  { StartBytes: 131072 EndBytes: 1048576 ThresholdUs: 4000 }
                ]
              }

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { StartBytes: 0      EndBytes: 16384   ThresholdUs: 1500 },
                  { StartBytes: 16384  EndBytes: 131072  ThresholdUs: 3000 },
                  { StartBytes: 131072 EndBytes: 1048576 ThresholdUs: 6000 }
                ]
              }
            }

            Media {
              MediaKind: STORAGE_MEDIA_HDD

              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 0      EndBytes: 16384   ThresholdUs: 8000  },
                  { StartBytes: 16384  EndBytes: 131072  ThresholdUs: 16000 },
                  { StartBytes: 131072 EndBytes: 1048576 ThresholdUs: 32000 }
                ]
              }

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { StartBytes: 0      EndBytes: 16384   ThresholdUs: 12000 },
                  { StartBytes: 16384  EndBytes: 131072  ThresholdUs: 24000 },
                  { StartBytes: 131072 EndBytes: 1048576 ThresholdUs: 48000 }
                ]
              }
            }
        )");
        auto options = CreateOptions();
        const char* argv[] = {"nbs", "--latency-sli-file", path.c_str()};
        NLastGetopt::TOptsParseResult parsed(&options->Opts, 3, argv);
        UNIT_ASSERT_VALUES_EQUAL(path.GetPath(), options->LatencySliConfigFile);
        auto ci = TConfigInitializerYdb(options);
        ci.InitLatencySliConfig();

        const auto& ssd =
            ci.LatencySliConfig->GetTable(::NCloud::NProto::STORAGE_MEDIA_SSD);
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:0:16384:1000;0:16384:131072:2000;0:131072:1048576:4000"
            ";1:0:16384:1500;1:16384:131072:3000;1:131072:1048576:6000",
            ssd->Serialize());
        const auto& hdd =
            ci.LatencySliConfig->GetTable(::NCloud::NProto::STORAGE_MEDIA_HDD);
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:0:16384:8000;0:16384:131072:16000;0:131072:1048576:32000"
            ";1:0:16384:12000;1:16384:131072:24000;1:131072:1048576:48000",
            hdd->Serialize());

        const auto config = ci.GetCurrentBlockstoreConfig();
        UNIT_ASSERT(config.HasLatencySli());
        UNIT_ASSERT_VALUES_EQUAL(
            ci.LatencySliConfig->GetConfigProto().SerializeAsString(),
            config.GetLatencySli().SerializeAsString());
    }

    Y_UNIT_TEST(ShouldDisableLatencySliWithoutFile)
    {
        auto ci = TConfigInitializerYdb(CreateOptions());
        ci.InitLatencySliConfig();
        UNIT_ASSERT(!ci.LatencySliConfig->GetEnabled());
    }

    Y_UNIT_TEST(ShouldRejectUnreadableOrMalformedLatencySliFiles)
    {
        TTempDir dir;
        const auto path = dir.Path() / "nbs-latency-sli.txt";
        auto options = CreateOptions();
        options->LatencySliConfigFile = path.GetPath();
        auto ci = TConfigInitializerYdb(options);
        UNIT_ASSERT_EXCEPTION(ci.InitLatencySliConfig(), yexception);
        for (const TString text: {
                 "Media {",
                 R"(
            Media {
              MediaKind: UNKNOWN_MEDIA
            }
        )",
                 R"(
            Media {
              Thresholds {
                Ranges: [
                  { ThresholdUs: -1 }
                ]
              }
            }
        )"})
        {
            TOFStream(path.GetPath()).Write(text);
            UNIT_ASSERT_EXCEPTION(ci.InitLatencySliConfig(), yexception);
        }
        // Failed parsing must not cache a partially populated configuration.
        TOFStream(path.GetPath()).Write(R"(
            Enabled: true

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 1 EndBytes: 4097 ThresholdUs: 1000 }
                ]
              }
            }
        )");
        ci.InitLatencySliConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:1:4097:1000",
            ci.LatencySliConfig->GetTable(::NCloud::NProto::STORAGE_MEDIA_SSD)
                ->Serialize());
    }

    Y_UNIT_TEST(ShouldAcceptUnknownLatencySliFields)
    {
        TTempDir dir;
        const auto path = dir.Path() / "nbs-latency-sli.txt";
        TOFStream(path.GetPath()).Write(R"(
            Enabled: true
            FutureSetting: true

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 1 EndBytes: 4097 ThresholdUs: 1000 FutureThresholdSetting: 123 }
                ]
              }
            }
        )");
        auto options = CreateOptions();
        options->LatencySliConfigFile = path.GetPath();
        auto ci = TConfigInitializerYdb(options);
        ci.InitLatencySliConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:1:4097:1000",
            ci.LatencySliConfig->GetTable(::NCloud::NProto::STORAGE_MEDIA_SSD)
                ->Serialize());
    }

    Y_UNIT_TEST(ShouldWarnAboutInvalidLatencySliRows)
    {
        TTempDir dir;
        const auto path = dir.Path() / "nbs-latency-sli.txt";
        TOFStream(path.GetPath()).Write(R"(
            Enabled: true

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 1 EndBytes: 4097 ThresholdUs: 0 }
                ]
              }
            }

            Media {
              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 1 EndBytes: 4097 ThresholdUs: 100 }
                ]
              }
            }

            Media {
              MediaKind: STORAGE_MEDIA_HDD

              Thresholds {
                Ranges: [
                  { StartBytes: 1 EndBytes: 4097 ThresholdUs: 100 }
                ]
              }
            }
        )");
        auto options = CreateOptions();
        options->LatencySliConfigFile = path.GetPath();
        TStringStream messages;
        auto ci = TConfigInitializerYdb(options);
        ci.Log = TLog(MakeHolder<TStreamLogBackend>(&messages));
        ci.InitLatencySliConfig();
        UNIT_ASSERT_STRING_CONTAINS(
            messages.Str(),
            "[LatencySliConfig] MediaKind=STORAGE_MEDIA_SSD, Operation=READ: "
            "invalid or overlapping ranges. "
            "Requests for this operation will be Unknown.");
        UNIT_ASSERT_STRING_CONTAINS(
            messages.Str(),
            "[LatencySliConfig] Media[1]: missing MediaKind. "
            "Ignoring media group.");
        UNIT_ASSERT_STRING_CONTAINS(
            messages.Str(),
            "[LatencySliConfig] Media[2].Thresholds[0] "
            "(MediaKind=STORAGE_MEDIA_HDD): missing Operation. "
            "Ignoring thresholds group.");
        const auto& hdd =
            ci.LatencySliConfig->GetTable(::NCloud::NProto::STORAGE_MEDIA_HDD);
        UNIT_ASSERT_VALUES_EQUAL("1", hdd->Serialize());
    }

    Y_UNIT_TEST(ShouldApplyExistingIntervalValidationToLatencySliFiles)
    {
        using TOp = NProto::TLatencySli;
        using ESli = ELatencySliResult;

        TTempDir dir;
        const auto path = dir.Path() / "nbs-latency-sli.txt";
        for (const TString rows: {
                 "{ StartBytes: 4097 EndBytes: 1 ThresholdUs: 1000 }",
                 "{ StartBytes: 1 EndBytes: 4097 ThresholdUs: 0 }",
                 "{ StartBytes: 1 EndBytes: 4097 }",
                 R"({ StartBytes: 1    EndBytes: 4097 ThresholdUs: 1000 },
                  { StartBytes: 4096 EndBytes: 8193 ThresholdUs: 2000 })"})
        {
            TOFStream(path.GetPath())
                .Write(
                    TStringBuilder()
                    << R"(
            Enabled: true

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  )"
                    << rows << R"(
                ]
              }

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { StartBytes: 1 EndBytes: 4097 ThresholdUs: 2000 }
                ]
              }
            }
        )");
            auto options = CreateOptions();
            options->LatencySliConfigFile = path.GetPath();
            TStringStream messages;
            auto ci = TConfigInitializerYdb(options);
            ci.Log = TLog(MakeHolder<TStreamLogBackend>(&messages));
            ci.InitLatencySliConfig();
            const auto& table = ci.LatencySliConfig->GetTable(
                ::NCloud::NProto::STORAGE_MEDIA_SSD);
            UNIT_ASSERT_VALUES_EQUAL_C(
                "1;1:1:4097:2000", table->Serialize(), rows);
            UNIT_ASSERT_STRING_CONTAINS(messages.Str(), "Operation=READ");
            UNIT_ASSERT_STRING_CONTAINS(messages.Str(), "will be Unknown");
            UNIT_ASSERT(!messages.Str().Contains("Operation=WRITE"));
            UNIT_ASSERT_C(
                table->Classify(TOp::READ, 4096, 1us, false) == ESli::Unknown,
                rows);
            UNIT_ASSERT_C(
                table->Classify(TOp::WRITE, 4096, 2ms, false) == ESli::Good,
                rows);
        }
    }
}

}   // namespace NCloud::NBlockStore::NServer
