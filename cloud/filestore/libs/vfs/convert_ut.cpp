#include "convert.h"

#include <cloud/filestore/public/api/protos/fs.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <sys/statvfs.h>

namespace NCloud::NFileStore::NVFS {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 BlockSize = 4096;
constexpr ui64 BlocksCount = 1000;
constexpr ui64 NodesCount = 100;

NProto::TFileStore CreateFileStore()
{
    NProto::TFileStore info;
    info.SetBlockSize(BlockSize);
    info.SetBlocksCount(BlocksCount);
    info.SetNodesCount(NodesCount);
    return info;
}

NProto::TFileStoreStats CreateStats(ui64 usedBlocks, ui64 usedNodes)
{
    NProto::TFileStoreStats stats;
    stats.SetUsedBlocksCount(usedBlocks);
    stats.SetUsedNodesCount(usedNodes);
    return stats;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TConvertTest)
{
    Y_UNIT_TEST(ShouldConvertStat)
    {
        struct statvfs st;
        ConvertStat(CreateFileStore(), CreateStats(300, 40), st);

        UNIT_ASSERT_VALUES_EQUAL(BlockSize, st.f_bsize);
        UNIT_ASSERT_VALUES_EQUAL(BlockSize, st.f_frsize);

        UNIT_ASSERT_VALUES_EQUAL(BlocksCount, st.f_blocks);
        UNIT_ASSERT_VALUES_EQUAL(700, st.f_bfree);
        UNIT_ASSERT_VALUES_EQUAL(700, st.f_bavail);

        UNIT_ASSERT_VALUES_EQUAL(NodesCount, st.f_files);
        UNIT_ASSERT_VALUES_EQUAL(60, st.f_ffree);
        UNIT_ASSERT_VALUES_EQUAL(60, st.f_favail);
    }

    Y_UNIT_TEST(ShouldReportNoFreeResourcesUponExactLimit)
    {
        struct statvfs st;
        ConvertStat(
            CreateFileStore(),
            CreateStats(BlocksCount, NodesCount),
            st);

        UNIT_ASSERT_VALUES_EQUAL(0, st.f_bfree);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_bavail);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_ffree);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_favail);
    }

    Y_UNIT_TEST(ShouldNotUnderflowFreeBlocksUponLimitOverrun)
    {
        struct statvfs st;
        ConvertStat(CreateFileStore(), CreateStats(BlocksCount + 1, 0), st);

        UNIT_ASSERT_VALUES_EQUAL(BlocksCount, st.f_blocks);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_bfree);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_bavail);
    }

    Y_UNIT_TEST(ShouldNotUnderflowFreeNodesUponLimitOverrun)
    {
        struct statvfs st;
        ConvertStat(CreateFileStore(), CreateStats(0, NodesCount + 700), st);

        UNIT_ASSERT_VALUES_EQUAL(NodesCount, st.f_files);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_ffree);
        UNIT_ASSERT_VALUES_EQUAL(0, st.f_favail);
    }
}

}   // namespace NCloud::NFileStore::NVFS
