#include "stats_fetcher.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>

#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/system/file.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TCgroupStatsFetcher final
    : public IStatsFetcher
{
private:
    const TString ComponentName;
    const TString StatsFile;

    TDuration Last;

public:
    TCgroupStatsFetcher(
            TString componentName,
            TString statsFile)
        : ComponentName(std::move(componentName))
        , StatsFile(std::move(statsFile))
        , Last(TDuration::Zero())
    {
    }

    TResultOrError<TDuration> ReadCpuWaitTotal() const override
    {
        try {
            TFile cpuAcctWait = TFile(
                StatsFile,
                EOpenModeFlag::OpenExisting | EOpenModeFlag::RdOnly);

            constexpr i64 bufSize = 1024;

            if (cpuAcctWait.GetLength() >= bufSize - 1) {
                return MakeError(E_INVALID_STATE, StatsFile + " is too large");
            }

            char buf[bufSize];

            auto cnt = cpuAcctWait.Read(buf, bufSize - 1);
            if (cnt == 0) {
                return MakeError(E_INVALID_STATE, StatsFile + " is empty");
            }
            if (buf[cnt - 1] == '\n') {
                --cnt;
            }
            buf[cnt] = '\0';
            return TDuration::MicroSeconds(FromString<ui64>(buf) / 1000);
        } catch (...) {
            auto errorMessage = TStringBuilder()
                                << "IO error for " << StatsFile
                                << " with exception "
                                << CurrentExceptionMessage().Quote();

            return MakeError(E_FAIL, std::move(errorMessage));
        }
    }

    TResultOrError<TDuration> GetCpuWait() override
    {
        auto [value, error] = ReadCpuWaitTotal();
        if (HasError(error)) {
            return error;
        }

        const auto previous = std::exchange(Last, value);
        if (value < previous) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder() << StatsFile << " : new value " << value
                                 << " is less than previous " << previous);
        }
        return value - previous;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStatsFetcherPtr CreateCgroupStatsFetcher(
    TString componentName,
    TString statsFile)
{
    return std::make_shared<TCgroupStatsFetcher>(
        std::move(componentName),
        std::move(statsFile));
}

}   // namespace NCloud::NStorage
