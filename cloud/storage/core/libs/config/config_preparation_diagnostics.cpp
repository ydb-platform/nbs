#include "config_preparation_diagnostics.h"

namespace NCloud::NConfig {

void TConfigPreparationDiagnostics::Append(
    const TConfigPreparationDiagnostics& source)
{
    // Keep the existing reason when a path is reported more than once.
    for (const auto& [path, reason]: source.IgnoredPaths) {
        IgnoredPaths.emplace(path, reason);
    }

    // Preserve element records, including duplicates from different stages.
    IgnoredElements.insert(
        IgnoredElements.end(),
        source.IgnoredElements.begin(),
        source.IgnoredElements.end());
}

}   // namespace NCloud::NConfig
