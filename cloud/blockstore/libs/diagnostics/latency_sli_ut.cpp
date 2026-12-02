#include <cloud/blockstore/libs/common/latency_sli_fingerprint.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore {

Y_UNIT_TEST_SUITE(TLatencySliTest)
{
    Y_UNIT_TEST(ShouldUseManualSizeBoundariesAndInclusiveThreshold)
    {
        const auto table = TryParseLatencySliTable(
                               "1;0:4097:8193:200;0:1:4097:100;1:1:8193:300")
                               .value();
        UNIT_ASSERT(
            table.Classify(false, 4096, 100, false) == ELatencySliResult::Good);
        UNIT_ASSERT(
            table.Classify(false, 4096, 101, false) == ELatencySliResult::Bad);
        UNIT_ASSERT(
            table.Classify(false, 4097, 200, false) == ELatencySliResult::Good);
        UNIT_ASSERT(table.Classify(false, 8193, 1,
                                   false) == ELatencySliResult::Unknown);
        UNIT_ASSERT(
            table.Classify(true, 4096, 250, false) == ELatencySliResult::Good);
        const auto serialized = SerializeLatencySliTable(table);
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:1:4097:100;0:4097:8193:200;1:1:8193:300",
            serialized);
        const auto parsed = TryParseLatencySliTable(serialized);
        UNIT_ASSERT(parsed);
        UNIT_ASSERT_VALUES_EQUAL(serialized, SerializeLatencySliTable(*parsed));
    }

    Y_UNIT_TEST(ShouldRejectInvalidOrOverlappingTables)
    {
        for (const TString value: {"1;0:5:5:100", "1;0:1:9:0", "1;0:1:9:100;0:8:10:200"}) {
            UNIT_ASSERT_C(!TryParseLatencySliTable(value), value);
        }
    }

    Y_UNIT_TEST(ShouldSelectTableByMediaKindAndRespectEnabled)
    {
        NProto::TLatencySliConfig proto;
        auto* row = proto.AddThresholds();
        row->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_SSD);
        row->SetOperation(NProto::TLatencySliThreshold::READ);
        row->SetStartBytes(1);
        row->SetEndBytes(9);
        row->SetThresholdUs(100);

        for (const bool enabled: {false, true}) {
            proto.SetEnabled(enabled);
            const TLatencySliConfig config(proto);
            UNIT_ASSERT_VALUES_EQUAL(enabled, config.GetEnabled());
            UNIT_ASSERT(config.GetWarnings().empty());

            const auto& ssd =
                config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
            UNIT_ASSERT_VALUES_EQUAL(enabled, ssd.GetEnabled());
            UNIT_ASSERT_VALUES_EQUAL(enabled ? "1;0:1:9:100" : "",
                                     SerializeLatencySliTable(ssd));

            const auto& hdd =
                config.GetTable(NCloud::NProto::STORAGE_MEDIA_HDD);
            UNIT_ASSERT_VALUES_EQUAL(enabled, hdd.GetEnabled());
            UNIT_ASSERT_VALUES_EQUAL(enabled ? "1" : "",
                                     SerializeLatencySliTable(hdd));
        }
    }

    Y_UNIT_TEST(ShouldWarnAboutSkippedRowsAndKeepOtherTables)
    {
        NProto::TLatencySliConfig proto;
        proto.SetEnabled(true);
        proto.AddThresholds()->SetOperation(NProto::TLatencySliThreshold::READ);
        proto.AddThresholds()->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_SSD);
        auto* valid = proto.AddThresholds();
        valid->SetOperation(NProto::TLatencySliThreshold::WRITE);
        valid->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_SSD);
        valid->SetStartBytes(1);
        valid->SetEndBytes(9);
        valid->SetThresholdUs(100);
        auto* invalid = proto.AddThresholds();
        invalid->SetOperation(NProto::TLatencySliThreshold::READ);
        invalid->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_SSD);

        const TLatencySliConfig config(proto);
        UNIT_ASSERT_VALUES_EQUAL(
            4, config.GetConfigProto().GetThresholds().size());
        const auto& warnings = config.GetWarnings();
        UNIT_ASSERT_VALUES_EQUAL(3, warnings.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "Ignoring latency SLI threshold without MediaKind", warnings[0]);
        UNIT_ASSERT_VALUES_EQUAL(
            "Ignoring latency SLI threshold without Operation", warnings[1]);
        UNIT_ASSERT_VALUES_EQUAL(
            "Invalid or overlapping latency SLI thresholds for MediaKind=1, "
            "Operation=READ; requests in this table will be Unknown",
            warnings[2]);

        const auto& table = config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
        UNIT_ASSERT(!table.IsValid(false));
        UNIT_ASSERT(table.IsValid(true));
        UNIT_ASSERT_VALUES_EQUAL("1;1:1:9:100",
                                 SerializeLatencySliTable(table));
    }

    Y_UNIT_TEST(ShouldPreserveChildTableFingerprint)
    {
        const auto table = TryParseLatencySliTable("1;0:1:9:100").value();
        UNIT_ASSERT_VALUES_EQUAL(
            "city128-v1:14511399367245914853:13989758724939815414",
            GetLatencySliTableFingerprint(table));
    }

    Y_UNIT_TEST(ShouldRejectMalformedChildConfigWithoutThrowing)
    {
        for (const TString value: {
                 ";", ";;", ";1", "1;", "1;;0:1:9:100", "2;0:1:9:100",
                 "1;0:1:9", "1;0:1:9:100:200", "1;0::9:100",
                 "1;0:1:9:", "1;2:1:9:100", "1;-1:1:9:100",
                 "1;0:-1:9:100", "1;0:1:9:-1", "1;0:1:9:abc",
                 "1;0:1:9:18446744073709551616"})
        {
            UNIT_ASSERT_C(!TryParseLatencySliTable(value), value);
        }
        const auto disabled = TryParseLatencySliTable("");
        UNIT_ASSERT(disabled);
        UNIT_ASSERT(!disabled->GetEnabled());
        const auto empty = TryParseLatencySliTable("1");
        UNIT_ASSERT(empty);
        UNIT_ASSERT(empty->GetEnabled());
        UNIT_ASSERT_VALUES_EQUAL("1", SerializeLatencySliTable(*empty));
    }

    Y_UNIT_TEST(ShouldLeaveRequestsWithoutThresholdsUnjudged)
    {
        auto table = TryParseLatencySliTable("1;0:1:8193:100").value();
        for (bool failed: {false, true}) {
            const auto expected = ELatencySliResult::Unknown;
            UNIT_ASSERT(table.Classify(true, 4096, 100, failed) == expected);
        }
        UNIT_ASSERT(
            table.Classify(false, 4096, 1000, false) == ELatencySliResult::Bad);
        UNIT_ASSERT(
            table.Classify(false, 4096, 1, true) == ELatencySliResult::Bad);
    }
}

}   // namespace NCloud::NBlockStore
