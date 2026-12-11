#include "cpu_wait_calculator.h"

#include "stats_fetcher.h"

#include <library/cpp/int128/int128.h>

#include <util/generic/ylimits.h>

#include <utility>

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

TCpuWaitCalculator::TCpuWaitCalculator(IStatsFetcherPtr statsFetcher)
    : StatsFetcher(std::move(statsFetcher))
{}

TResultOrError<ui64> TCpuWaitCalculator::CalculateCpuWait(TMonotonic now)
{
    if (!StatsFetcher) {
        return MakeError(E_INVALID_STATE, "CPU wait stats fetcher is missing");
    }

    auto [value, error] = StatsFetcher->ReadCpuWaitTotal();
    if (HasError(error)) {
        return error;
    }
    if (Last && now <= Last->Timestamp) {
        return MakeError(E_INVALID_STATE, "CPU wait timestamp did not advance");
    }

    const auto previous = std::exchange(Last, TMeasurement{value, now});
    if (!previous) {
        return MakeError(E_INVALID_STATE, "First CPU wait measurement");
    }
    if (value < previous->Value) {
        return MakeError(E_INVALID_STATE, "Cumulative CPU wait decreased");
    }

    const auto waitUs = (value - previous->Value).MicroSeconds();
    const auto elapsedUs = (now - previous->Timestamp).MicroSeconds();
    const auto percent = ui128{waitUs} * 100 / elapsedUs;
    if (percent > Max<ui64>()) {
        return MakeError(E_INVALID_STATE, "CPU wait percentage exceeds ui64");
    }
    return static_cast<ui64>(percent);
}

}   // namespace NCloud::NStorage
