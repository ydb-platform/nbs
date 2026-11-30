#pragma once

#include "time_range.h"

namespace NCloud::NFileStore::NProfileTool {

// Exclude paths with unavailable sizes from the estimate when ignoreErrors is set.
TMaybe<ui64> EstimateDumpSize(
    const TVector<TProfileLogFile>& profileLogFiles,
    bool ignoreErrors);

bool HasSpaceForDump(ui64 availableBytes, ui64 estimatedBytes) noexcept;

}   // namespace NCloud::NFileStore::NProfileTool
