#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/time_provider/monotonic.h>

#include <optional>

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

class TCpuWaitCalculator
{
private:
    struct TMeasurement
    {
        TDuration Value;
        TMonotonic Timestamp;
    };

    std::optional<TMeasurement> Last;
    IStatsFetcherPtr StatsFetcher;

public:
    explicit TCpuWaitCalculator(IStatsFetcherPtr statsFetcher);

    // Returns 100 * delta CPU wait / elapsed time, rounded down.
    // Returns E_INVALID_STATE if data is incomplete or not valid.
    TResultOrError<ui64> CalculateCpuWait(TMonotonic now);
};

}   // namespace NCloud::NStorage
