#pragma once

#include "public.h"

#include <cloud/filestore/config/rdma.pb.h>
#include <cloud/filestore/libs/diagnostics/public.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/core/public.h>

#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/libs/kikimr/config_initializer.h>
#include <cloud/storage/core/libs/kikimr/node_registration_settings.h>

#include <functional>

namespace NCloud::NFileStore::NDaemon {

////////////////////////////////////////////////////////////////////////////////

class TConfigInitializerCommon
    : public NCloud::NStorage::TConfigInitializerYdbBase
{
protected:
    using TConfigHandlerFn = std::function<void(const TString&)>;
    using TConfigHandlers = THashMap<TString, TConfigHandlerFn>;

    TConfigInitializerCommon(
        TConfigHandlers configHandlers,
        TOptionsCommonPtr options);

private:
    TConfigHandlers ConfigHandlers;
    // Nonempty file value overrides the named CMS storage configuration.
    TString SystemTabletBackupPathFromFile;

public:
    const TOptionsCommonPtr Options;

    TDiagnosticsConfigPtr DiagnosticsConfig;
    NStorage::TStorageConfigPtr StorageConfig;
    NFeatures::TFeaturesConfigPtr FeaturesConfig;
    NProto::TRdmaConfig RdmaConfig;

    virtual void InitAppConfig() = 0;

    void InitDiagnosticsConfig();
    void InitStorageConfig();
    void InitFeaturesConfig();
    void InitRdmaConfig();

    void ApplyCustomCMSConfigs(
        const NKikimrConfig::TAppConfig& config) override;

    NCloud::NStorage::TNodeRegistrationSettings GetNodeRegistrationSettings();

private:
    void ApplyDiagnosticsConfig(const TString& text);
    void ApplyStorageConfig(const TString& text);
    void ApplyFeaturesConfig(const TString& text);

    void ApplyOptionsToStorageConfig(NProto::TStorageConfig& storageConfig);

    void ApplyNamedConfigs(const NKikimrConfig::TAppConfig& config);
    void ApplyAllowedKikimrFeatureFlags(
        const NKikimrConfig::TAppConfig& config);
};

}   // namespace NCloud::NFileStore::NDaemon
