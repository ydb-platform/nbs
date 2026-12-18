#pragma once

#include <util/system/types.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Both vhost report versions carry cumulative counts. Only version 3 uses
// the current rules for throttling and failures. Version 2 counts as Unknown.
// These versions are independent of the serialized threshold table format.
inline constexpr ui64 LegacyLatencySliReportVersion = 2;
inline constexpr ui64 LatencySliReportVersion = 3;

}   // namespace NCloud::NBlockStore
