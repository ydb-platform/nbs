#pragma once

#include "public.h"
#include "time_range.h"

#include <util/generic/size_literals.h>

#include <algorithm>

namespace NCloud::NFileStore::NProfileTool {

////////////////////////////////////////////////////////////////////////////////

// A sample log expanded about 16x when dumped. Use 20x as a rough estimate.
inline constexpr ui64 DumpSizeMultiplier = 20;
inline constexpr ui64 MaxDumpSpaceReserve = 1_GB;

using TDiskSpaceReader = TMaybe<ui64> (*)();

TCommandPtr NewDumpEventsCommand(TDiskSpaceReader readDiskSpace);

// Estimate the output from regular files. Log processing handles input errors.
TMaybe<ui64> EstimateDumpSize(const TVector<TProfileLogFile>& profileLogFiles);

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
