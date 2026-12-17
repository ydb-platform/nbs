#include "cpu_wait_calculator.h"

#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/stats_fetcher.h>

#include <util/system/yassert.h>

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

TCpuWaitCalculator::TCpuWaitCalculator(IStatsFetcherPtr statsFetcher)
    : StatsFetcher(std::move(statsFetcher))
{}

TResultOrError<TCpuWaitCalculator::TMeasurement>
TCpuWaitCalculator::ReadCpuWaitTotal() const
{
    if (!StatsFetcher) {
        return MakeError(E_INVALID_STATE, "CPU wait stats fetcher is missing");
    }
    if (!TimeProvider) {
        return MakeError(E_INVALID_STATE, "Time provider is missing");
    }

    auto [result, error] = StatsFetcher->ReadCpuWaitTotal();
    const auto now = TimeProvider->Now();

    if (HasError(error)) {
        ReportCpuWaitCounterReadError(FormatError(error));
        return error;
    }
    return TMeasurement{.Value = result, .Timestamp = now};
}

NProto::TError TCpuWaitCalculator::Init(
    TIntrusivePtr<IMonotonicTimeProvider> timeProvider)
{
    Initialized = true;
    TimeProvider = std::move(timeProvider);

    auto [current, error] = ReadCpuWaitTotal();
    if (HasError(error)) {
        return error;
    }
    Last = current;
    return {};
}

TResultOrError<std::optional<ui64>> TCpuWaitCalculator::CalculateCpuWait()
{
    Y_DEBUG_ABORT_UNLESS(Initialized, "Call Init() before CalculateCpuWait()");

    auto [current, error] = ReadCpuWaitTotal();
    if (HasError(error)) {
        return error;
    }

    if (Last && current.Timestamp <= Last->Timestamp) {
        return std::optional<ui64>{};
    }

    const auto previous = std::exchange(Last, current);
    if (!previous) {
        return std::optional<ui64>{};
    }
    if (current.Value < previous->Value) {
        return MakeError(E_INVALID_STATE, "Cumulative CPU wait decreased");
    }

    const auto waitUs = (current.Value - previous->Value).MicroSeconds();
    const auto elapsedUs =
        (current.Timestamp - previous->Timestamp).MicroSeconds();
    return std::optional(waitUs * 100 / elapsedUs);
}

}   // namespace NCloud::NStorage
