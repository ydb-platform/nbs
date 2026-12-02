#include "config.h"

#include <cloud/storage/core/libs/common/media.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore {

Y_UNIT_TEST_SUITE(TLatencySliTest)
{
    Y_UNIT_TEST(ShouldUseManualSizeBoundariesAndInclusiveThreshold)
    {
        const auto config = TryParseLatencySliConfig(
            "1;0:4097:8193:200;0:1:4097:100;1:1:8193:300").value();
        UNIT_ASSERT(
            ClassifyLatencySli(config, false, 4096, 100, false) ==
            ELatencySliResult::Good);
        UNIT_ASSERT(
            ClassifyLatencySli(config, false, 4096, 101, false) ==
            ELatencySliResult::Bad);
        UNIT_ASSERT(
            ClassifyLatencySli(config, false, 4097, 200, false) ==
            ELatencySliResult::Good);
        UNIT_ASSERT(
            ClassifyLatencySli(config, false, 8193, 1, false) ==
            ELatencySliResult::Unknown);
        UNIT_ASSERT(
            ClassifyLatencySli(config, true, 4096, 250, false) ==
            ELatencySliResult::Good);
        const auto serialized = SerializeLatencySliConfig(config);
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:1:4097:100;0:4097:8193:200;1:1:8193:300",
            serialized);
        const auto parsed = TryParseLatencySliConfig(serialized);
        UNIT_ASSERT(parsed);
        UNIT_ASSERT_VALUES_EQUAL(serialized, SerializeLatencySliConfig(*parsed));
    }

    Y_UNIT_TEST(ShouldRejectInvalidOrOverlappingTables)
    {
        for (const TString value: {"1;0:5:5:100", "1;0:1:9:0", "1;0:1:9:100;0:8:10:200"}) {
            UNIT_ASSERT_C(!TryParseLatencySliConfig(value), value);
        }
        NProto::TDiagnosticsConfig proto;
        proto.SetEnableLatencySli(true);
        auto* row = proto.AddLatencySliThresholds();
        row->SetMediaKind(::NCloud::NProto::STORAGE_MEDIA_SSD);
        row->SetOperation(NProto::TLatencySliThreshold::READ);
        row->SetStartBytes(1);
        row->SetEndBytes(8193);
        row->SetThresholdUs(100);
        TDiagnosticsConfig config(proto);
        const auto hdd = config.GetLatencySliConfig(::NCloud::NProto::STORAGE_MEDIA_HDD);
        UNIT_ASSERT(hdd.GetThresholds(false).empty());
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
            UNIT_ASSERT_C(!TryParseLatencySliConfig(value), value);
        }
        const auto disabled = TryParseLatencySliConfig("");
        UNIT_ASSERT(disabled);
        UNIT_ASSERT(!disabled->GetEnabled());
        const auto empty = TryParseLatencySliConfig("1");
        UNIT_ASSERT(empty);
        UNIT_ASSERT(empty->GetEnabled());
        UNIT_ASSERT_VALUES_EQUAL("1", SerializeLatencySliConfig(*empty));
    }

    Y_UNIT_TEST(ShouldLeaveRequestsWithoutThresholdsUnjudged)
    {
        auto config = TryParseLatencySliConfig("1;0:1:8193:100").value();
        for (bool failed: {false, true}) {
            const auto expected = ELatencySliResult::Unknown;
            UNIT_ASSERT(ClassifyLatencySli(config, true, 4096, 100, failed) == expected);
        }
        UNIT_ASSERT(
            ClassifyLatencySli(config, false, 4096, 1000, false) ==
            ELatencySliResult::Bad);
        UNIT_ASSERT(
            ClassifyLatencySli(config, false, 4096, 1, true) ==
            ELatencySliResult::Bad);
    }
}

}   // namespace NCloud::NBlockStore
