#include "multi_partition_requests.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TMultiPartitionRequestsTest)
{
    template <typename TMethod>
    void CheckIgnoreBaseDisk()
    {
        using TRequest = typename TMethod::TRequest;
        const TBriefPartitionInfoList partitions(2);
        for (bool ignoreBaseDisk: {false, true}) {
            auto ev = NActors::IEventHandle::Downcast<TRequest>(
                new NActors::IEventHandle({}, {}, new TRequest()));
            ev->Get()->Record.SetBlocksCount(2);
            ev->Get()->Record.SetIgnoreBaseDisk(ignoreBaseDisk);

            TVector<TPartitionRequest<TMethod>> requests;
            TBlockRange64 range;
            const auto error = ToPartitionRequests<TMethod>(
                partitions,
                DefaultBlockSize,
                1,   // blocksPerStripe
                ev,
                &requests,
                &range);

            UNIT_ASSERT_C(!HasError(error), FormatError(error));
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), requests.size());
            for (const auto& request: requests) {
                UNIT_ASSERT_VALUES_EQUAL(
                    ignoreBaseDisk,
                    request.Event->Record.GetIgnoreBaseDisk());
            }
        }
    }

    Y_UNIT_TEST(ShouldForwardIgnoreBaseDiskToEachPartition)
    {
        // Check ToPartitionRequests for fields to forward when either proto
        // changes.
        UNIT_ASSERT_VALUES_EQUAL(
            9,
            NProto::TDescribeBlocksRequest::GetDescriptor()->field_count());
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            NProto::TGetChangedBlocksRequest::GetDescriptor()->field_count());

        CheckIgnoreBaseDisk<TEvVolume::TDescribeBlocksMethod>();
        CheckIgnoreBaseDisk<TEvService::TGetChangedBlocksMethod>();
    }
}

}   // namespace NCloud::NBlockStore::NStorage
