#include "stats_fetcher.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/string/printf.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TStatsFetcherStub final
    : public IStatsFetcher
{
    TResultOrError<TDuration> GetCpuWait() override
    {
        return TDuration::Zero();
    }

    TResultOrError<TDuration> ReadCpuWaitTotal() override
    {
        return TDuration::Zero();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStatsFetcherPtr CreateStatsFetcherStub()
{
    return std::make_shared<TStatsFetcherStub>();
}

TString BuildCpuWaitStatsFilename(const TString& serviceName)
{
    static constexpr auto CpuWaitStatsFilenameTemplate =
        "/sys/fs/cgroup/cpu/system.slice/%s.service/cpuacct.wait";
    if (!serviceName.empty()) {
        return Sprintf(CpuWaitStatsFilenameTemplate, serviceName.c_str());
    }
    return {};
}

IStatsFetcherPtr BuildStatsFetcher(
    NProto::EStatsFetcherType statsFetcherType,
    const TString& cpuWaitFilename,
    const TLog& log,
    ITaskQueuePtr netlinkExecutor)
{
    switch (statsFetcherType) {
        case NCloud::NProto::CGROUP: {
            if (cpuWaitFilename.empty()) {
                const auto& Log = log;
                STORAGE_INFO(
                    "CpuWaitFilename is empty, can't build "
                    "CgroupStatsFetcher");
                return CreateStatsFetcherStub();
            }

            return CreateCgroupStatsFetcher(
                "STORAGE_STATS",
                cpuWaitFilename);
        }
        case NCloud::NProto::TASKSTATS:
            return CreateTaskStatsFetcher(
                "STORAGE_STATS",
                getpid(),
                std::move(netlinkExecutor));
    }
}

}   // namespace NCloud::NStorage
