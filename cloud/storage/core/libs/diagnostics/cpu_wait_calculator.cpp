#include "cpu_wait_calculator.h"

#include "stats_fetcher.h"

#include <util/system/yassert.h>

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

TCpuWaitCalculator::TCpuWaitCalculator(IStatsFetcherPtr statsFetcher)
    : StatsFetcher(std::move(statsFetcher))
{}

NProto::TError TCpuWaitCalculator::Init(TMonotonic now)
{
    Initialized = true;
    if (!StatsFetcher) {
        return MakeError(E_INVALID_STATE, "CPU wait stats fetcher is missing");
    }

    auto [value, error] = StatsFetcher->ReadCpuWaitTotal();
    if (HasError(error)) {
        return error;
    }
    Last = TMeasurement{value, now};
    return {};
}

TResultOrError<ui64> TCpuWaitCalculator::CalculateCpuWait(TMonotonic now)
{
    Y_DEBUG_ABORT_UNLESS(Initialized, "Call Init() before CalculateCpuWait()");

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
    return waitUs * 100 / elapsedUs;
}

}   // namespace NCloud::NStorage
