#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>
#include <util/system/types.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

// Reads the restarts count stored in the file (0 if the file is missing or
// malformed), writes back the incremented value and returns the value that was
// read. Returns an error if the file can't be written (e.g. no space left on
// device).
TResultOrError<ui32> IncrementRestartsCount(const TString& restartsCountFile);

// Publishes the "utils/RestartsCount" counter and increments the value stored
// in the file. Does nothing if the file path is empty. If the file can't be
// updated the counter is set to 0 and the error is returned.
NProto::TError PublishRestartsCount(
    const TString& restartsCountFile,
    const NMonitoring::TDynamicCountersPtr& rootCounters);

}   // namespace NCloud
