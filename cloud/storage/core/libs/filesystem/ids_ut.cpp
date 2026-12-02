#include "ids.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileSystem {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TIdsTest)
{
    Y_UNIT_TEST(ShouldCalcCorrectShardedIds)
    {
        constexpr ui64 unit64 = 1;
        constexpr ui64 sixBytesMask = (unit64 << (CHAR_BIT * 6U)) - 1U;

        // shardId <= 255, id uses less than 6 bytes
        ui32 shardNo = 0xfa;
        ui64 id = 0xfb0001;
        ui64 shardedId = ShardedId(id, shardNo);
        UNIT_ASSERT(!IsSeventhByteUsed(shardedId));
        UNIT_ASSERT_EQUAL(shardNo, ExtractShardNo(shardedId));
        UNIT_ASSERT_EQUAL(shardedId & sixBytesMask, id);

        // shardId > 255, id uses less than 6 bytes
        shardNo = 0xfa01;
        id = 0xfc0003;
        shardedId = ShardedId(id, shardNo);
        UNIT_ASSERT(IsSeventhByteUsed(shardedId));
        UNIT_ASSERT_EQUAL(shardNo, ExtractShardNo(shardedId));
        UNIT_ASSERT_EQUAL(shardedId & sixBytesMask, id);

        // shardId <= 255, id uses more than 6 bytes
        shardNo = 0xf1;
        id = 0xdf0000000000fd;
        shardedId = ShardedId(id, shardNo);
        UNIT_ASSERT(!IsSeventhByteUsed(shardedId));
        UNIT_ASSERT_EQUAL(shardNo, ExtractShardNo(shardedId));
        UNIT_ASSERT_EQUAL(shardedId & sixBytesMask, id & sixBytesMask);

        // shardId > 255, id uses more than 6 bytes
        shardNo = 0x1c50;
        id = 0xca0000000000df;
        shardedId = ShardedId(id, shardNo);
        UNIT_ASSERT(IsSeventhByteUsed(shardedId));
        UNIT_ASSERT_EQUAL(shardNo, ExtractShardNo(shardedId));
        UNIT_ASSERT_EQUAL(shardedId & sixBytesMask, id & sixBytesMask);
    }
}

}   // namespace NCloud::NFileSystem
