#include "numeric.h"

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TNumericTest)
{
    Y_UNIT_TEST(ShouldCalculatePercentageWithoutOverflow)
    {
        struct TCase
        {
            ui64 Value;
            ui64 Percent;
            ui64 Expected;
        };

        constexpr ui64 maxValue = std::numeric_limits<ui64>::max();
        const TCase cases[] = {
            {0, 0, 0},
            {0, 100, 0},
            {1, 0, 0},
            {1, 99, 0},
            {1, 100, 1},
            {99, 1, 0},
            {99, 10, 9},
            {99, 99, 98},
            {100, 1, 1},
            {101, 33, 33},
            {199, 50, 99},
            {maxValue, 0, 0},
            {maxValue, 1, 184467440737095516ULL},
            {maxValue, 50, 9223372036854775807ULL},
            {maxValue, 99, 18262276632972456098ULL},
            {maxValue, 100, maxValue}};

        for (const auto& test: cases) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                test.Expected,
                PercentOf(test.Value, test.Percent),
                "value=" << test.Value << ", percent=" << test.Percent);
        }
    }
}

}   // namespace NCloud
