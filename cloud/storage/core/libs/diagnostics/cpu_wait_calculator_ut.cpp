#include "cpu_wait_calculator.h"

#include "stats_fetcher.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>

namespace NCloud::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestTimeProvider final: IMonotonicTimeProvider
{
    ui64 Seconds = 0;
    TMonotonic Now() override
    {
        return TMonotonic::Seconds(Seconds);
    }
};

struct TCpuWaitFixture: public NUnitTest::TBaseFixture
{
    TTempDir TempDir;
    const TFsPath StatsFile = TempDir.Path() / "cpuacct.wait";
    const IStatsFetcherPtr Fetcher =
        CreateCgroupStatsFetcher("test", StatsFile.GetPath());
    const TIntrusivePtr<TTestTimeProvider> TimeProvider =
        MakeIntrusive<TTestTimeProvider>();
    TCpuWaitCalculator Calculator{Fetcher};

    void SetTotal(ui64 total)
    {
        TFileOutput(StatsFile.GetPath())
            .Write(ToString(TDuration::Seconds(total).NanoSeconds()));
    }

    void SetSample(ui64 second, ui64 total)
    {
        SetTotal(total);
        TimeProvider->Seconds = second;
    }

    void InitAt(ui64 second, ui64 total)
    {
        SetSample(second, total);
        const auto error = Calculator.Init(TimeProvider);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), error);
    }

    void CheckAt(ui64 second, ui64 total, std::optional<ui64> expected)
    {
        SetSample(second, total);
        const auto [value, error] = Calculator.CalculateCpuWait();
        UNIT_ASSERT_C(!HasError(error), error);
        UNIT_ASSERT_C(value == expected, "second " << second);
    }

    void CheckErrorAt(ui64 second, ui32 expected)
    {
        TimeProvider->Seconds = second;
        const auto [_, error] = Calculator.CalculateCpuWait();
        UNIT_ASSERT_VALUES_EQUAL_C(expected, error.GetCode(), error);
    }

    void CheckDelta(ui64 total, ui64 expected)
    {
        SetTotal(total);
        const auto [delta, error] = Fetcher->GetCpuWait();
        UNIT_ASSERT_C(!HasError(error), error);
        UNIT_ASSERT_VALUES_EQUAL(TDuration::Seconds(expected), delta);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE_F(TCpuWaitCalculatorTest, TCpuWaitFixture)
{
    Y_UNIT_TEST(ShouldReportMissingFetcher)
    {
        TCpuWaitCalculator calculator(nullptr);
        const auto error = calculator.Init(TimeProvider);
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, error.GetCode());

        const auto result = calculator.CalculateCpuWait();
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, result.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldReportMissingTimeProvider)
    {
        SetTotal(600);
        const auto error = Calculator.Init(nullptr);
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, error.GetCode());
        CheckErrorAt(0, E_INVALID_STATE);
    }

    Y_UNIT_TEST(ShouldCalculateCpuWaitBetweenSuccessfulReads)
    {
        const auto error = Calculator.Init(TimeProvider);
        UNIT_ASSERT_VALUES_EQUAL_C(E_FAIL, error.GetCode(), error);
        CheckAt(15, 600, std::nullopt);
        CheckAt(30, 603, 20);
        CheckAt(45, 615, 80);

        StatsFile.DeleteIfExists();
        CheckErrorAt(60, E_FAIL);
        TFileOutput(StatsFile.GetPath()).Finish();
        CheckErrorAt(65, E_INVALID_STATE);
        CheckAt(75, 621, 20);
        CheckAt(90, 621, 0);
        CheckAt(105, 641, 133);
    }

    Y_UNIT_TEST(ShouldStartNewIntervalWhenCpuWaitCounterResets)
    {
        InitAt(0, 600);
        SetTotal(5);
        CheckErrorAt(15, E_INVALID_STATE);
        CheckAt(30, 8, 20);
    }

    Y_UNIT_TEST(ShouldKeepBaselineWhenTimestampDoesNotAdvance)
    {
        InitAt(20, 600);
        CheckAt(20, 602, std::nullopt);
        CheckAt(19, 603, std::nullopt);
        CheckAt(35, 606, 40);
    }

    Y_UNIT_TEST(ShouldKeepIndependentBaselinesForDurationAndPercentage)
    {
        CheckDelta(600, 600);
        InitAt(0, 601);
        CheckDelta(604, 4);
        CheckAt(15, 607, 40);
        CheckDelta(609, 5);
    }

    Y_UNIT_TEST(ShouldSampleOneFetcherAtIndependentIntervals)
    {
        TCpuWaitCalculator second(Fetcher);
        InitAt(0, 600);
        SetSample(5, 603);
        const auto error = second.Init(TimeProvider);
        UNIT_ASSERT_C(!HasError(error), error);

        CheckAt(15, 606, 40);
        SetSample(20, 615);
        const auto [percent, readError] = second.CalculateCpuWait();
        UNIT_ASSERT_C(!HasError(readError), readError);
        UNIT_ASSERT_VALUES_EQUAL(80, percent.value());
    }
}

}   // namespace NCloud::NStorage
