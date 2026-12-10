#include "file_io_stats.h"

#include "file_io_service.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/cputimer.h>

namespace NCloud {

Y_UNIT_TEST_SUITE(TFileIOStatsTest)
{
    Y_UNIT_TEST(ShouldAccountRequests)
    {
        constexpr auto Read = EFileIORequest::Read;
        constexpr auto Write = EFileIORequest::Write;
        const ui64 second = DurationToCycles(TDuration::Seconds(1));

        TFileIOStats stats;

        TFileIOCompletion read1, read2, read3, read4, write;
        stats.RequestStarted(Read, read1);
        stats.RequestStarted(Read, read2);
        stats.RequestStarted(Read, read3);
        stats.RequestStarted(Read, read4);
        stats.RequestStarted(Write, write);

        UNIT_ASSERT_VALUES_EQUAL(4, stats.GetStats(Read).InProgress);
        UNIT_ASSERT_VALUES_EQUAL(1, stats.GetStats(Write).InProgress);

        stats.RequestCompleted(Read, read1.StartCycles, 4096);
        stats.RequestCompleted(Read, read2.StartCycles - second, 8192);
        // failed and rejected operations only count as errors
        stats.RequestFailed(Read);
        stats.RequestRejected(Read);

        const auto reads = stats.GetStats(Read);
        UNIT_ASSERT_VALUES_EQUAL(2, reads.Count);
        UNIT_ASSERT_VALUES_EQUAL(2, reads.Errors);
        UNIT_ASSERT_VALUES_EQUAL(4096 + 8192, reads.RequestBytes);
        UNIT_ASSERT_VALUES_EQUAL(0, reads.InProgress);
        UNIT_ASSERT_LE(1'000'000, reads.Time);
        UNIT_ASSERT_LT(reads.Time, 2'000'000);

        const ui64 maxTime = stats.ResetMaxTime(Read);
        UNIT_ASSERT_LE(1'000'000, maxTime);
        UNIT_ASSERT_LT(maxTime, 2'000'000);
        UNIT_ASSERT_VALUES_EQUAL(0, stats.ResetMaxTime(Read));

        UNIT_ASSERT_VALUES_EQUAL(0, stats.GetStats(Write).Count);
        stats.RequestCompleted(Write, write.StartCycles, 512);

        const auto writes = stats.GetStats(Write);
        UNIT_ASSERT_VALUES_EQUAL(1, writes.Count);
        UNIT_ASSERT_VALUES_EQUAL(0, writes.Errors);
        UNIT_ASSERT_VALUES_EQUAL(512, writes.RequestBytes);
        UNIT_ASSERT_VALUES_EQUAL(0, writes.InProgress);
    }
}

}   // namespace NCloud
