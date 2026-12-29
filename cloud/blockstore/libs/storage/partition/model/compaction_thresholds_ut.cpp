#include "compaction_thresholds.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

Y_UNIT_TEST_SUITE(TCompactionThresholdsTest)
{
    Y_UNIT_TEST(ShouldScaleAndRoundUpPerDiskThreshold)
    {
        constexpr ui32 blockSize = 4096;
        constexpr ui64 allocationUnit = 100 * blockSize;
        UNIT_ASSERT_VALUES_EQUAL(
            0, CalculatePerDiskThreshold(0, blockSize, allocationUnit, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            7, CalculatePerDiskThreshold(100, blockSize, allocationUnit, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            14, CalculatePerDiskThreshold(200, blockSize, allocationUnit, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            8, CalculatePerDiskThreshold(101, blockSize, allocationUnit, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            11, CalculatePerDiskThreshold(150, blockSize, allocationUnit, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            1, CalculatePerDiskThreshold(1, blockSize, allocationUnit, 7));
    }

    Y_UNIT_TEST(ShouldPreserveDisabledThreshold)
    {
        UNIT_ASSERT_VALUES_EQUAL(
            0, CalculatePerDiskThreshold(1000, 4096, 409600, 0));
    }

    Y_UNIT_TEST(ShouldUseAtLeastOneBlockPerAllocationUnit)
    {
        UNIT_ASSERT_VALUES_EQUAL(21, CalculatePerDiskThreshold(3, 4096, 0, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            21, CalculatePerDiskThreshold(3, 4096, 2048, 7));
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
