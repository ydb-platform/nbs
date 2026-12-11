#include "stats_fetcher.h"

#include "cpu_wait_calculator.h"
#include "critical_events.h"

#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>

#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/system/tempfile.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString ComponentName = "STORAGE_STATS";

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TaskStatsFetcherTest)
{
    Y_UNIT_TEST(ShouldGetCpuWait)
    {
        auto fetcher = CreateTaskStatsFetcher(
            ComponentName,
            getpid(),
            CreateLongRunningTaskExecutor("Netlink"));
        auto [cpuWait, error] = fetcher->GetCpuWait();
        UNIT_ASSERT_C(!HasError(error), error);
    }

    Y_UNIT_TEST(ShouldCalculateCpuWaitFromConsecutiveTaskStatsReads)
    {
        TCpuWaitCalculator calculator(BuildStatsFetcher(
            NProto::TASKSTATS,
            {},
            TLog{},
            CreateTaskQueueStub()));

        const auto first = calculator.CalculateCpuWait(TMonotonic::Zero());
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_INVALID_STATE,
            first.GetError().GetCode(),
            first.GetError());

        const auto second =
            calculator.CalculateCpuWait(TMonotonic::Seconds(15));
        UNIT_ASSERT_C(!HasError(second), second.GetError());
    }
}

}   // namespace NCloud::NStorage
