#include "restart_count.h"

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/cast.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

TResultOrError<ui32> IncrementRestartsCount(const TString& restartsCountFile)
{
    ui32 restartsCount = 0;

    // Intentionally mirrors YDB's TRestartsCountPublisher in
    // contrib/ydb/core/driver_lib/run/kikimr_services_initializers.cpp.
    try {
        TUnbufferedFileInput fileInput(restartsCountFile);
        restartsCount = FromString<ui32>(fileInput.ReadAll());
    } catch (const yexception&) {
        restartsCount = 0;
    }

    try {
        TUnbufferedFileOutput fileOutput(restartsCountFile);
        fileOutput.Write(ToString(restartsCount + 1));
    } catch (const yexception&) {
        return MakeError(E_FAIL, CurrentExceptionMessage());
    }

    return restartsCount;
}

NProto::TError PublishRestartsCount(
    const TString& restartsCountFile,
    const NMonitoring::TDynamicCountersPtr& rootCounters)
{
    if (restartsCountFile.empty()) {
        return {};
    }

    auto counter = rootCounters->GetSubgroup("counters", "utils")
                       ->GetCounter("RestartsCount", false);

    auto result = IncrementRestartsCount(restartsCountFile);
    if (HasError(result)) {
        *counter = 0;
        return result.GetError();
    }

    *counter = result.GetResult();
    return {};
}

}   // namespace NCloud
