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
    bool Initialized = false;

public:
    explicit TCpuWaitCalculator(IStatsFetcherPtr statsFetcher);

    // Call before CalculateCpuWait() to record the initial measurement.
    NProto::TError Init(TMonotonic now);

    // Returns 100 * delta CPU wait / elapsed time, rounded down;
    // nullopt if there is no baseline or if time has not advanced;
    // error on invalid stats or read errors.
    TResultOrError<std::optional<ui64>> CalculateCpuWait(TMonotonic now);

private:
    [[nodiscard]] TResultOrError<TDuration> ReadCpuWaitTotal() const;
};

}   // namespace NCloud::NStorage
