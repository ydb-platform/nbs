#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/daemon/config_initializer.h>

#include <contrib/ydb/core/protos/config.pb.h>

#include <util/generic/maybe.h>
#include <util/generic/vector.h>

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TConfigInitializerYdbBase
    : public virtual TConfigInitializerBase
{
    TOptionsYdbBasePtr Options;

    NKikimrConfig::TAppConfigPtr KikimrConfig;

    TConfigInitializerYdbBase(TOptionsYdbBasePtr options) noexcept
        : Options(std::move(options))
    {}

    virtual ~TConfigInitializerYdbBase() = default;

    void InitKikimrConfig();

    void SetupMonitoringConfig(NKikimrConfig::TMonitoringConfig& monConfig) const;
    void SetupLogLevel(NKikimrConfig::TLogConfig& logConfig) const;

    void ApplyCMSConfigs(NKikimrConfig::TAppConfig cmsConfig);

    ui32 GetLogDefaultLevel() const override;
    ui32 GetMonitoringPort() const override;
    TString GetMonitoringAddress() const override;
    ui32 GetMonitoringThreads() const override;
    TString GetLogBackendFileName() const override;

    virtual void ApplyCustomCMSConfigs(const NKikimrConfig::TAppConfig& config) = 0;

    void ApplyActorSystemConfig(const TString& text);

    // Keeps the actor system executors away from excludedCpus. allowedCpus
    // are the CPUs of the daemon. Call it after the last change of the actor
    // system config. Returns an error and changes nothing if fewer than
    // minCpusLeft CPUs would stay, for the auto config, for Placement, and
    // when an executor would have no CPUs left.
    [[nodiscard]] NProto::TError ExcludeCpusFromActorSystem(
        const TVector<ui32>& excludedCpus,
        const TVector<ui32>& allowedCpus,
        ui32 minCpusLeft);

    void ApplyInterconnectConfig(const TString& text);
    void ApplyAuthConfig(const TString& text);
    void ApplyLogConfig(const TString& text);
    void ApplyMonitoringConfig(const TString& text);

protected:
    // Backups are enabled only with a nonempty path. The other settings come
    // from TAppConfig.SystemTabletBackupConfig in CMS, its path is ignored.
    void ApplySystemTabletBackupPath(const TString& path, bool enabled = true);

    NKikimrConfig::TLogConfig GetLogConfig() const;
    NKikimrConfig::TMonitoringConfig GetMonitoringConfig() const;
    TString GetFullSchemeShardDir() const;

private:
    TString SystemTabletBackupPath;
    bool SystemTabletBackupEnabled = true;
    TMaybe<NKikimrConfig::TSystemTabletBackupConfig>
        CmsSystemTabletBackupConfig;

    void UpdateSystemTabletBackupConfig();
};

}   // namespace NCloud::NServer
