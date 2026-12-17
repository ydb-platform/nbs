#include "cpu_wait_calculator.h"

#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/stats_fetcher.h>

#include <util/system/yassert.h>

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

TCpuWaitCalculator::TCpuWaitCalculator(IStatsFetcherPtr statsFetcher)
    : StatsFetcher(std::move(statsFetcher))
{}

TResultOrError<TDuration> TCpuWaitCalculator::ReadCpuWaitTotal() const
{
    if (!StatsFetcher) {
        return MakeError(E_INVALID_STATE, "CPU wait stats fetcher is missing");
    }
    if (!TimeProvider) {
        return MakeError(E_INVALID_STATE, "Time provider is missing");
    }

    auto result = StatsFetcher->ReadCpuWaitTotal();
    if (HasError(result)) {
        ReportCpuWaitCounterReadError(FormatError(result.GetError()));
    }
    return result;
}

NProto::TError TCpuWaitCalculator::Init(
    TIntrusivePtr<IMonotonicTimeProvider> timeProvider)
{
    Initialized = true;
    TimeProvider = std::move(timeProvider);

    auto [value, error] = ReadCpuWaitTotal();
    if (HasError(error)) {
        return error;
    }
    Last = TMeasurement{.Value = value, .Timestamp = TimeProvider->Now()};
    return {};
}

TResultOrError<std::optional<ui64>> TCpuWaitCalculator::CalculateCpuWait()
{
    Y_DEBUG_ABORT_UNLESS(Initialized, "Call Init() before CalculateCpuWait()");

    auto [value, error] = ReadCpuWaitTotal();
    if (HasError(error)) {
        return error;
    }

    const auto now = TimeProvider->Now();
    if (Last && now <= Last->Timestamp) {
        return std::optional<ui64>{};
    }

    const auto previous =
        std::exchange(Last, TMeasurement{.Value = value, .Timestamp = now});
    if (!previous) {
        return std::optional<ui64>{};
    }
    if (value < previous->Value) {
        return MakeError(E_INVALID_STATE, "Cumulative CPU wait decreased");
    }

    const auto waitUs = (value - previous->Value).MicroSeconds();
    const auto elapsedUs = (now - previous->Timestamp).MicroSeconds();
    return std::optional(waitUs * 100 / elapsedUs);
}

}   // namespace NCloud::NStorage
