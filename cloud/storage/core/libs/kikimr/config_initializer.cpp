#include "config_initializer.h"
#include "options.h"

#include <cloud/storage/core/libs/common/affinity.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <contrib/ydb/core/protos/auth.pb.h>
#include <contrib/ydb/core/protos/blobstorage.pb.h>
#include <contrib/ydb/core/protos/feature_flags.pb.h>
#include <contrib/ydb/core/protos/shared_cache.pb.h>
#include <contrib/ydb/library/actors/util/cpumask.h>

#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

void AdjustActorSystemThreadsAccordingToAvailableCpus(
    NKikimrConfig::TActorSystemConfig& config,
    ui32 availableCpuCoresPercentage,
    size_t availableCores)
{
    if (availableCpuCoresPercentage == 0) {
        // do nothing
        return;
    }

    if (config.GetUseAutoConfig()) {
        // Auto config ignores Executor and derives every pool from CpuCount.
        config.SetCpuCount(static_cast<ui32>(
            std::ceil(availableCores * availableCpuCoresPercentage / 100.0)));
        return;
    }

    using TExecutor = NKikimrConfig::TActorSystemConfig::TExecutor;

    const auto findPool = [&] (const auto& poolName) -> TExecutor* {
        for (auto& executor: *config.MutableExecutor()) {
            if (executor.GetName() == poolName) {
                return &executor;
            }
        }

        return nullptr;
    };

    const TVector<TExecutor*> executors = {
        findPool("System"),
        findPool("User"),
        findPool("IC")
    };
    for (auto* executor: executors) {
        if (!executor) {
            // each pool should be set in actor system config
            return;
        }
    }

    const auto threadCount = executors.front()->GetThreads();
    for (auto* executor: executors) {
        if (executor->GetThreads() != threadCount) {
            // each pool should have equal number of threads
            return;
        }
    }

    const double scalingFactor =
        (1.0 * availableCpuCoresPercentage) / (100 * executors.size());
    const auto newThreadCount = std::ceil(availableCores * scalingFactor);

    for (auto* executor: executors) {
        executor->SetThreads(newThreadCount);
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TConfigInitializerYdbBase::ApplyCMSConfigs(
    NKikimrConfig::TAppConfig cmsConfig)
{
    if (cmsConfig.HasBlobStorageConfig()) {
        KikimrConfig->MutableBlobStorageConfig()
            ->Swap(cmsConfig.MutableBlobStorageConfig());
    }

    if (cmsConfig.HasDomainsConfig()) {
        KikimrConfig->MutableDomainsConfig()
            ->Swap(cmsConfig.MutableDomainsConfig());
    }

    if (cmsConfig.HasNameserviceConfig()) {
        KikimrConfig->MutableNameserviceConfig()
            ->Swap(cmsConfig.MutableNameserviceConfig());
    }

    if (cmsConfig.HasDynamicNameserviceConfig()) {
        KikimrConfig->MutableDynamicNameserviceConfig()
            ->Swap(cmsConfig.MutableDynamicNameserviceConfig());
    }

    if (cmsConfig.HasSystemTabletBackupConfig()) {
        CmsSystemTabletBackupConfig = cmsConfig.GetSystemTabletBackupConfig();
    }

    ApplyCustomCMSConfigs(cmsConfig);

    UpdateSystemTabletBackupConfig();
}

void TConfigInitializerYdbBase::InitKikimrConfig()
{
    KikimrConfig = std::make_shared<NKikimrConfig::TAppConfig>();

    *KikimrConfig->MutableLogConfig() = GetLogConfig();

    auto& sysConfig = *KikimrConfig->MutableActorSystemConfig();
    if (Options->SysConfig) {
        ParseProtoTextFromFileRobust(Options->SysConfig, sysConfig);
    }
    if (Options->ActorSystemAvailableCpuCoresPercentage) {
        AdjustActorSystemThreadsAccordingToAvailableCpus(
            sysConfig,
            Options->ActorSystemAvailableCpuCoresPercentage,
            TAffinity::Current().GetCores().size());
    }

    auto& interconnectConfig = *KikimrConfig->MutableInterconnectConfig();
    if (Options->InterconnectConfig) {
        ParseProtoTextFromFileRobust(
            Options->InterconnectConfig,
            interconnectConfig);
    }
    interconnectConfig.SetStartTcp(true);

    auto& domainsConfig = *KikimrConfig->MutableDomainsConfig();
    if (Options->DomainsConfig) {
        ParseProtoTextFromFileRobust(Options->DomainsConfig, domainsConfig);
    }

    auto& monConfig = *KikimrConfig->MutableMonitoringConfig();
    if (Options->MonitoringConfig) {
        ParseProtoTextFromFileRobust(Options->MonitoringConfig, monConfig);
    }
    SetupMonitoringConfig(monConfig);

    auto& restartsCountConfig = *KikimrConfig->MutableRestartsCountConfig();
    if (Options->RestartsCountFile) {
        restartsCountConfig.SetRestartsCountFile(Options->RestartsCountFile);
    }

    auto& nameServiceConfig = *KikimrConfig->MutableNameserviceConfig();
    if (Options->NameServiceConfig) {
        ParseProtoTextFromFileRobust(
            Options->NameServiceConfig,
            nameServiceConfig);
    }

    if (Options->SuppressVersionCheck) {
        nameServiceConfig.SetSuppressVersionCheck(true);
    }

    auto& dynamicNameServiceConfig =
        *KikimrConfig->MutableDynamicNameserviceConfig();
    if (Options->DynamicNameServiceConfig) {
        ParseProtoTextFromFileRobust(
            Options->DynamicNameServiceConfig,
            dynamicNameServiceConfig);
    }

    if (Options->AuthConfig) {
        auto& authConfig = *KikimrConfig->MutableAuthConfig();
        ParseProtoTextFromFileRobust(Options->AuthConfig, authConfig);
    }

    auto& bsConfig = *KikimrConfig->MutableBlobStorageConfig();
    if (Options->BlobStorageConfig) {
        ParseProtoTextFromFileRobust(
            Options->BlobStorageConfig,
            bsConfig);
    } else {
        bsConfig.MutableServiceSet()->AddAvailabilityDomains(1);
    }

    auto& kikimrFeaturesConfig = *KikimrConfig->MutableFeatureFlags();
    if (Options->KikimrFeaturesConfig) {
        ParseProtoTextFromFileRobust(
            Options->KikimrFeaturesConfig,
            kikimrFeaturesConfig);
    } else {
        // we want to use VPatch by default for EvPatch
        kikimrFeaturesConfig.SetEnableVPatch(true);
    }

    if (Options->SharedCacheConfig) {
        auto& sharedCacheConfig = *KikimrConfig->MutableSharedCacheConfig();
        ParseProtoTextFromFileRobust(
            Options->SharedCacheConfig,
            sharedCacheConfig);
    }

    if (Options->ImmediateControlsConfig) {
        auto& immediateControlsConfig =
            *KikimrConfig->MutableImmediateControlsConfig();
        ParseProtoTextFromFileRobust(
            Options->ImmediateControlsConfig,
            immediateControlsConfig);
    }

    UpdateSystemTabletBackupConfig();
}

void TConfigInitializerYdbBase::ApplySystemTabletBackupPath(
    const TString& path,
    bool enabled)
{
    SystemTabletBackupPath = path;
    SystemTabletBackupEnabled = enabled;
    UpdateSystemTabletBackupConfig();
}

void TConfigInitializerYdbBase::UpdateSystemTabletBackupConfig()
{
    if (!KikimrConfig) {
        return;
    }

    KikimrConfig->ClearSystemTabletBackupConfig();
    if (!SystemTabletBackupEnabled || !SystemTabletBackupPath) {
        return;
    }

    auto& config = *KikimrConfig->MutableSystemTabletBackupConfig();
    if (CmsSystemTabletBackupConfig) {
        config = *CmsSystemTabletBackupConfig;
    }
    // Filesystem is a oneof branch, so the path replaces any other backend.
    config.MutableFilesystem()->SetPath(SystemTabletBackupPath);
}

NKikimrConfig::TLogConfig TConfigInitializerYdbBase::GetLogConfig() const
{
    NKikimrConfig::TLogConfig logConfig;
    if (Options->LogConfig) {
        ParseProtoTextFromFileRobust(Options->LogConfig, logConfig);
    }

    SetupLogLevel(logConfig);
    logConfig.SetIgnoreUnknownComponents(true);
    return logConfig;
}

NKikimrConfig::TMonitoringConfig TConfigInitializerYdbBase::GetMonitoringConfig() const
{
    NKikimrConfig::TMonitoringConfig monConfig;
    if (Options->MonitoringConfig) {
        ParseProtoTextFromFileRobust(Options->MonitoringConfig, monConfig);
    }

    SetupMonitoringConfig(monConfig);
    return monConfig;
}

void TConfigInitializerYdbBase::SetupLogLevel(NKikimrConfig::TLogConfig& logConfig) const
{
    if (Options->VerboseLevel) {
        auto level = GetLogLevel(Options->VerboseLevel);
        Y_ENSURE(level, "unknown log level: " << Options->VerboseLevel.Quote());

        logConfig.SetDefaultLevel(*level);
    }
}

void TConfigInitializerYdbBase::SetupMonitoringConfig(NKikimrConfig::TMonitoringConfig& monConfig) const
{
    if (Options->MonitoringAddress) {
        monConfig.SetMonitoringAddress(Options->MonitoringAddress);
    }
    if (Options->MonitoringPort) {
        monConfig.SetMonitoringPort(Options->MonitoringPort);
    }
    if (Options->MonitoringThreads) {
        monConfig.SetMonitoringThreads(Options->MonitoringThreads);
    }
    if (!monConfig.HasMonitoringThreads()) {
        monConfig.SetMonitoringThreads(1);  // reasonable defaults
    }
}

TString TConfigInitializerYdbBase::GetFullSchemeShardDir() const
{
    return "/" + Options->Domain + "/" + Options->SchemeShardDir;
}

void TConfigInitializerYdbBase::ApplyMonitoringConfig(const TString& text)
{
    auto& monConfig = *KikimrConfig->MutableMonitoringConfig();
    ParseProtoTextFromStringRobust(text, monConfig);

    SetupMonitoringConfig(monConfig);
}

void TConfigInitializerYdbBase::ApplyActorSystemConfig(const TString& text)
{
    ParseProtoTextFromStringRobust(
        text,
        *KikimrConfig->MutableActorSystemConfig());
}

NProto::TError TConfigInitializerYdbBase::ExcludeCpusFromActorSystem(
    const TVector<ui32>& excludedCpus,
    const TVector<ui32>& allowedCpus,
    ui32 minCpusLeft)
{
    if (excludedCpus.empty()) {
        return {};
    }

    TCpuMask allowedCpuMask;
    TCpuMask excludedCpuMask;
    for (ui32 cpu: allowedCpus) {
        allowedCpuMask.Set(cpu);
    }
    for (ui32 cpu: excludedCpus) {
        excludedCpuMask.Set(cpu);
    }

    //
    // Refuse if too few CPUs would stay for the actor system
    //

    const ui32 cpusLeft = (allowedCpuMask - excludedCpuMask).CpuCount();
    if (cpusLeft < minCpusLeft) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "only " << cpusLeft << " CPUs would stay for the actor"
                << " system, need at least " << minCpusLeft);
    }

    auto& config = *KikimrConfig->MutableActorSystemConfig();

    //
    // Refuse the auto config: it makes its executors later. YDB uses it in
    // these three cases
    //

    if (config.GetUseAutoConfig() || config.HasNodeType() ||
        config.HasCpuCount())
    {
        return MakeError(
            E_NOT_IMPLEMENTED,
            "the auto config of the actor system is not supported");
    }

    //
    // Refuse Placement: an executor cannot have both Placement and Affinity
    //

    for (const auto& executor: config.GetExecutor()) {
        if (executor.HasPlacement()) {
            return MakeError(
                E_NOT_IMPLEMENTED,
                TStringBuilder()
                    << "executor " << executor.GetName().Quote()
                    << " with Placement is not supported");
        }
    }

    //
    // Refuse if an executor would have no CPUs left: the actor system does
    // not pin such an executor at all. Count only the CPUs of the daemon
    //

    for (const auto& executor: config.GetExecutor()) {
        const auto& affinity = executor.GetAffinity();

        TCpuMask mask = allowedCpuMask;
        if (affinity.GetCpuList()) {
            mask = TCpuMask(affinity.GetCpuList()) & allowedCpuMask;
        } else if (affinity.XSize()) {
            mask = TCpuMask(affinity.GetX().data(), affinity.XSize())
                & allowedCpuMask;
        }
        if (affinity.GetExcludeCpuList()) {
            mask = mask - TCpuMask(affinity.GetExcludeCpuList());
        }

        if ((mask - excludedCpuMask).IsEmpty()) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "executor " << executor.GetName().Quote()
                    << " would have no CPUs left");
        }
    }

    const auto exclude = [&] (NKikimrConfig::TAffinity& affinity) {
        TStringBuilder cpuList;
        cpuList << affinity.GetExcludeCpuList();
        for (ui32 cpu: excludedCpus) {
            if (cpuList) {
                cpuList << ',';
            }
            cpuList << cpu;
        }
        affinity.SetExcludeCpuList(std::move(cpuList));
    };

    for (auto& executor: *config.MutableExecutor()) {
        exclude(*executor.MutableAffinity());
    }

    //
    // Count the threads again without the excluded CPUs
    //

    AdjustActorSystemThreadsAccordingToAvailableCpus(
        config,
        Options->ActorSystemAvailableCpuCoresPercentage,
        cpusLeft);

    return {};
}

void TConfigInitializerYdbBase::ApplyInterconnectConfig(const TString& text)
{
    auto& interconnectConfig = *KikimrConfig->MutableInterconnectConfig();
    ParseProtoTextFromStringRobust(text, interconnectConfig);

    interconnectConfig.SetStartTcp(true);
}

void TConfigInitializerYdbBase::ApplyLogConfig(const TString& text)
{
    auto& logConfig = *KikimrConfig->MutableLogConfig();
    ParseProtoTextFromStringRobust(text, logConfig);

    SetupLogLevel(logConfig);
    logConfig.SetIgnoreUnknownComponents(true);
}

void TConfigInitializerYdbBase::ApplyAuthConfig(const TString& text)
{
    ParseProtoTextFromStringRobust(text, *KikimrConfig->MutableAuthConfig());
}

ui32 TConfigInitializerYdbBase::GetLogDefaultLevel() const
{
    return GetLogConfig().GetDefaultLevel();
}

ui32 TConfigInitializerYdbBase::GetMonitoringPort() const
{
    return GetMonitoringConfig().GetMonitoringPort();
}

TString TConfigInitializerYdbBase::GetMonitoringAddress() const
{
    return GetMonitoringConfig().GetMonitoringAddress();
}

ui32 TConfigInitializerYdbBase::GetMonitoringThreads() const
{
    return GetMonitoringConfig().GetMonitoringThreads();
}

TString TConfigInitializerYdbBase::GetLogBackendFileName() const
{
    return GetLogConfig().GetBackendFileName();
}

}   // namespace NCloud::NStorage
