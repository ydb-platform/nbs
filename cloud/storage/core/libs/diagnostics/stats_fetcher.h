#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/protos/diagnostics.pb.h>

#include <util/datetime/base.h>

namespace NMonitoring {

struct TCounterForPtr;

};

namespace NCloud::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct IStatsFetcher
{
    virtual ~IStatsFetcher() = default;

    virtual TResultOrError<TDuration> GetCpuWait() = 0;
    virtual TResultOrError<TDuration> ReadCpuWaitTotal() const;
};

using IStatsFetcherPtr = std::shared_ptr<IStatsFetcher>;

////////////////////////////////////////////////////////////////////////////////

IStatsFetcherPtr CreateCgroupStatsFetcher(
    TString componentName,
    TString statsFile);

IStatsFetcherPtr CreateTaskStatsFetcher(
    TString componentName,
    int pid,
    ITaskQueuePtr netlinkExecutor);

IStatsFetcherPtr CreateStatsFetcherStub();

TString BuildCpuWaitStatsFilename(const TString& serviceName);

IStatsFetcherPtr BuildStatsFetcher(
    NProto::EStatsFetcherType statsFetcherType,
    const TString& cpuWaitFilename,
    const TLog& log,
    ITaskQueuePtr netlinkExecutor);

}   // namespace NCloud::NStorage
