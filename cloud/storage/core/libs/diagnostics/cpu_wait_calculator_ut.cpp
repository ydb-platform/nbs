#include "cpu_wait_calculator.h"

#include "stats_fetcher.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TCpuWaitFixture
{
    TTempDir TempDir;
    const TFsPath StatsFile = TempDir.Path() / "cpuacct.wait";
    const IStatsFetcherPtr Fetcher =
        CreateCgroupStatsFetcher("test", StatsFile.GetPath());
    TCpuWaitCalculator Calculator{Fetcher};

    void SetTotalSeconds(ui64 total)
    {
        TFileOutput(StatsFile.GetPath())
            .Write(ToString(TDuration::Seconds(total).NanoSeconds()));
    }

    void AssertPercentAt(ui64 second, ui64 expected)
    {
        const auto result =
            Calculator.CalculateCpuWait(TMonotonic::Seconds(second));
        UNIT_ASSERT_C(!HasError(result), result.GetError());
        UNIT_ASSERT_VALUES_EQUAL(expected, result.GetResult());
    }

    void AssertErrorAt(ui64 second, ui32 expectedCode)
    {
        const auto result =
            Calculator.CalculateCpuWait(TMonotonic::Seconds(second));
        UNIT_ASSERT_VALUES_EQUAL_C(
            expectedCode,
            result.GetError().GetCode(),
            result.GetError());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCpuWaitCalculatorTest)
{
    Y_UNIT_TEST(ShouldReportMissingFetcher)
    {
        TCpuWaitCalculator calculator(nullptr);
        const auto result = calculator.CalculateCpuWait(TMonotonic::Zero());
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, result.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldPropagateUnsupportedCounterFromDeltaOnlyFetcher)
    {
        struct TDeltaOnlyFetcher final: IStatsFetcher
        {
            TResultOrError<TDuration> GetCpuWait() override
            {
                return TDuration::Seconds(1);
            }
        };

        TCpuWaitCalculator calculator(std::make_shared<TDeltaOnlyFetcher>());
        const auto result = calculator.CalculateCpuWait(TMonotonic::Zero());
        UNIT_ASSERT_VALUES_EQUAL(
            E_NOT_IMPLEMENTED,
            result.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldCalculateCpuWaitBetweenSuccessfulReads)
    {
        TCpuWaitFixture fixture;
        fixture.AssertErrorAt(0, E_FAIL);
        fixture.SetTotalSeconds(600);
        fixture.AssertErrorAt(15, E_INVALID_STATE);
        fixture.SetTotalSeconds(603);
        fixture.AssertPercentAt(30, 20);
        fixture.SetTotalSeconds(615);
        fixture.AssertPercentAt(45, 80);

        fixture.StatsFile.DeleteIfExists();
        fixture.AssertErrorAt(60, E_FAIL);
        TFileOutput(fixture.StatsFile.GetPath()).Finish();
        fixture.AssertErrorAt(65, E_INVALID_STATE);
        fixture.SetTotalSeconds(621);
        fixture.AssertPercentAt(75, 20);
        fixture.AssertPercentAt(90, 0);
        fixture.SetTotalSeconds(641);
        fixture.AssertPercentAt(105, 133);
    }

    Y_UNIT_TEST(ShouldStartNewIntervalWhenCpuWaitCounterResets)
    {
        TCpuWaitFixture fixture;
        fixture.SetTotalSeconds(600);
        fixture.AssertErrorAt(0, E_INVALID_STATE);
        fixture.SetTotalSeconds(5);
        fixture.AssertErrorAt(15, E_INVALID_STATE);
        fixture.SetTotalSeconds(8);
        fixture.AssertPercentAt(30, 20);
    }

    Y_UNIT_TEST(ShouldKeepBaselineWhenTimestampDoesNotAdvance)
    {
        TCpuWaitFixture fixture;
        fixture.SetTotalSeconds(600);
        fixture.AssertErrorAt(20, E_INVALID_STATE);
        fixture.SetTotalSeconds(602);
        fixture.AssertErrorAt(20, E_INVALID_STATE);
        fixture.SetTotalSeconds(603);
        fixture.AssertErrorAt(19, E_INVALID_STATE);
        fixture.SetTotalSeconds(606);
        fixture.AssertPercentAt(35, 40);
    }

    Y_UNIT_TEST(ShouldKeepIndependentBaselinesForDurationAndPercentage)
    {
        TCpuWaitFixture fixture;
        fixture.SetTotalSeconds(600);
        auto delta = fixture.Fetcher->GetCpuWait();
        UNIT_ASSERT_C(!HasError(delta), delta.GetError());
        UNIT_ASSERT_VALUES_EQUAL(TDuration::Seconds(600), delta.GetResult());

        fixture.SetTotalSeconds(601);
        fixture.AssertErrorAt(0, E_INVALID_STATE);
        fixture.SetTotalSeconds(604);
        delta = fixture.Fetcher->GetCpuWait();
        UNIT_ASSERT_C(!HasError(delta), delta.GetError());
        UNIT_ASSERT_VALUES_EQUAL(TDuration::Seconds(4), delta.GetResult());

        fixture.SetTotalSeconds(607);
        fixture.AssertPercentAt(15, 40);
        fixture.SetTotalSeconds(609);
        delta = fixture.Fetcher->GetCpuWait();
        UNIT_ASSERT_C(!HasError(delta), delta.GetError());
        UNIT_ASSERT_VALUES_EQUAL(TDuration::Seconds(5), delta.GetResult());
    }

    Y_UNIT_TEST(ShouldSampleOneFetcherAtIndependentIntervals)
    {
        TCpuWaitFixture fixture;
        TCpuWaitCalculator second(fixture.Fetcher);

        fixture.SetTotalSeconds(600);
        fixture.AssertErrorAt(0, E_INVALID_STATE);
        fixture.SetTotalSeconds(603);
        const auto firstSample =
            second.CalculateCpuWait(TMonotonic::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(
            E_INVALID_STATE,
            firstSample.GetError().GetCode());

        fixture.SetTotalSeconds(606);
        fixture.AssertPercentAt(15, 40);
        fixture.SetTotalSeconds(615);
        const auto result = second.CalculateCpuWait(TMonotonic::Seconds(20));
        UNIT_ASSERT_C(!HasError(result), result.GetError());
        UNIT_ASSERT_VALUES_EQUAL(80, result.GetResult());
    }
}

}   // namespace NCloud::NStorage
