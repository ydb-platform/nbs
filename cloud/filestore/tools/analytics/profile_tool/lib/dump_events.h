#pragma once

#include "time_range.h"

#include <util/generic/size_literals.h>

#include <algorithm>

namespace NCloud::NFileStore::NProfileTool {

////////////////////////////////////////////////////////////////////////////////

// A sample log expanded about 16x when dumped. Use 20x as a rough estimate.
inline constexpr ui64 DumpSizeMultiplier = 20;
inline constexpr ui64 MaxDumpSpaceReserve = 1_GB;

// Estimate the output from regular files, saturating at the maximum ui64.
// Log processing handles input errors.
ui64 EstimateDumpSize(const TVector<TProfileLogFile>& profileLogFiles);

// Check the filesystem containing path when there are input bytes to dump.
bool CheckDiskSpace(
    const TVector<TProfileLogFile>& profileLogFiles,
    const TString& path);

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
