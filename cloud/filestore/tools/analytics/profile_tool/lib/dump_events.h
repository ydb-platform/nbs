#pragma once

#include "time_range.h"

namespace NCloud::NFileStore::NProfileTool {

// Drop paths with unavailable file sizes when ignoreErrors is set.
TMaybe<ui64> EstimateDumpSize(
    TVector<TProfileLogFile>& profileLogFiles,
    bool ignoreErrors);

bool HasSpaceForDump(ui64 availableBytes, ui64 estimatedBytes) noexcept;

}   // namespace NCloud::NFileStore::NProfileTool
