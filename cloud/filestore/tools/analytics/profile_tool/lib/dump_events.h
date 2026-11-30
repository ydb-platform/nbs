#pragma once

#include "public.h"
#include "time_range.h"

namespace NCloud::NFileStore::NProfileTool {

using TDiskSpaceReader = TMaybe<ui64> (*)(int outputFd, bool fileOutput);

TCommandPtr NewDumpEventsCommand(int outputFd, TDiskSpaceReader readDiskSpace);

// Exclude paths with unavailable sizes from the estimate when ignoreErrors is set.
TMaybe<ui64> EstimateDumpSize(
    const TVector<TProfileLogFile>& profileLogFiles,
    bool ignoreErrors);

bool HasSpaceForDump(ui64 availableBytes, ui64 estimatedBytes) noexcept;

}   // namespace NCloud::NFileStore::NProfileTool
