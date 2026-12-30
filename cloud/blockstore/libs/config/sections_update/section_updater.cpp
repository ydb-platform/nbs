#include "section_updater.h"

#include <util/system/compiler.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

NCloud::NProto::TError IConfigSectionUpdater::Prepare(
    NProto::TBlockstoreConfig& dynamicConfigCandidate,
    TVector<TString>& issues,
    NConfig::TConfigPreparationDiagnostics& diagnostics) const
{
    Y_UNUSED(dynamicConfigCandidate);
    Y_UNUSED(diagnostics);
    issues.clear();

    return {};
}

void IConfigSectionUpdater::Merge(
    const NProto::TBlockstoreConfig& staticConfig,
    const NProto::TBlockstoreConfig& dynamicConfig,
    NProto::TBlockstoreConfig& result) const
{
    Y_UNUSED(staticConfig);
    Y_UNUSED(dynamicConfig);
    Y_UNUSED(result);
}

void IConfigSectionUpdater::ApplyRuntimePolicy(
    const NProto::TBlockstoreConfig& startupConfig,
    NProto::TBlockstoreConfig& runtimeConfig,
    NConfig::TConfigPreparationDiagnostics& diagnostics) const
{
    Y_UNUSED(startupConfig);
    Y_UNUSED(runtimeConfig);
    Y_UNUSED(diagnostics);
}

}   // namespace NCloud::NBlockStore
