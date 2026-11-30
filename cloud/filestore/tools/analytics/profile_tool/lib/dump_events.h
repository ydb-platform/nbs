#pragma once

#include "public.h"
#include "time_range.h"

#include <util/generic/size_literals.h>

#include <algorithm>

namespace NCloud::NFileStore::NProfileTool {

inline constexpr ui64 DumpSizeMultiplier = 20;
inline constexpr ui64 MaxDumpSpaceReserve = 1_GB;

using TDiskSpaceReader = TMaybe<ui64> (*)(int outputFd, bool fileOutput);

TCommandPtr NewDumpEventsCommand(int outputFd, TDiskSpaceReader readDiskSpace);

// Exclude paths with unavailable sizes from the estimate when ignoreErrors is set.
TMaybe<ui64> EstimateDumpSize(
    const TVector<TProfileLogFile>& profileLogFiles,
    bool ignoreErrors);

constexpr ui64 GetDumpSpaceReserve(ui64 estimatedBytes) noexcept
{
    return std::min(MaxDumpSpaceReserve, estimatedBytes / 10);
}

constexpr bool HasSpaceForDump(ui64 availableBytes, ui64 estimatedBytes) noexcept
{
    const ui64 reserveBytes = GetDumpSpaceReserve(estimatedBytes);
    return availableBytes >= reserveBytes &&
           estimatedBytes <= availableBytes - reserveBytes;
}

}   // namespace NCloud::NFileStore::NProfileTool
