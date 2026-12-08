#include <cloud/blockstore/libs/cells/iface/inbound_activity.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NCells {

Y_UNIT_TEST_SUITE(TCellInboundActivityTest)
{
    Y_UNIT_TEST(ShouldRecordAndSnapshotBySource)
    {
        TCellInboundActivity activity;
        const auto now = TInstant::Seconds(100);

        auto first = activity.Record("peer-a", "disk-1", "client-x", now);
        auto remount = activity.Record("peer-a", "disk-1", "client-x", now);
        auto second = activity.Record("peer-a", "disk-2", "client-x", now);
        UNIT_ASSERT(first == remount);
        UNIT_ASSERT(first != second);

        first->Read.fetch_add(1, std::memory_order_relaxed);
        second->Write.fetch_add(1, std::memory_order_relaxed);

        auto rows = activity.Snapshot(now);
        UNIT_ASSERT_VALUES_EQUAL(2, rows.size());

        const auto* firstRow = FindIfPtr(
            rows, [](const auto& row) { return row.DiskId == "disk-1"; });
        const auto* secondRow = FindIfPtr(
            rows, [](const auto& row) { return row.DiskId == "disk-2"; });
        UNIT_ASSERT(firstRow);
        UNIT_ASSERT(secondRow);
        UNIT_ASSERT_VALUES_EQUAL(1, firstRow->ReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(0, firstRow->WriteRequests);
        UNIT_ASSERT_VALUES_EQUAL(0, secondRow->ReadRequests);
        UNIT_ASSERT_VALUES_EQUAL(1, secondRow->WriteRequests);
    }

    Y_UNIT_TEST(ShouldPruneRowsPastTheTtl)
    {
        TCellInboundActivity activity;
        const auto start = TInstant::Seconds(100);

        auto stats = activity.Record("peer-a", "disk-1", "client-x", start);

        // still within the TTL
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            activity.Snapshot(start + TCellInboundActivity::Ttl).size());

        // just past it
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            activity.Snapshot(
                start + TCellInboundActivity::Ttl + TDuration::Seconds(1))
                .size());
        auto newStats = activity.Record(
            "peer-a",
            "disk-1",
            "client-x",
            start + TCellInboundActivity::Ttl + TDuration::Seconds(1));
        UNIT_ASSERT(stats != newStats);
    }
}

}   // namespace NCloud::NBlockStore::NCells
