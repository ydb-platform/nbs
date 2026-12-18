#include "latency_sli.h"

#include <cloud/storage/core/libs/common/proto_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/builder.h>

#include <chrono>
#include <optional>
#include <type_traits>
#include <utility>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

using namespace std::chrono_literals;

Y_UNIT_TEST_SUITE(TLatencySliTest)
{
    using TOp = NProto::TLatencySli;
    using ESli = ELatencySliResult;

    Y_UNIT_TEST(ShouldDefaultToDisabledEmptyTable)
    {
        const TLatencySliConfig config;
        UNIT_ASSERT(!config.GetEnabled());
        UNIT_ASSERT(config.GetValidationErrors().empty());

        const TLatencySliTable table;
        const auto& fallback =
            config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
        UNIT_ASSERT(fallback);
        for (const auto* current: {&table, fallback.get()}) {
            UNIT_ASSERT(!current->GetEnabled());
            UNIT_ASSERT(current->IsValid());
            UNIT_ASSERT(current->Serialize().empty());
            UNIT_ASSERT(
                current->Classify(TOp::READ, 4096, 1us, false) ==
                ESli::Unknown);
        }
    }

    Y_UNIT_TEST(ShouldUseManualSizeBoundariesAndInclusiveThreshold)
    {
        const TLatencySliTablePtr table = TLatencySliTable::Deserialize(
            "1;0:4097:8193:200;0:1:4097:100;1:1:8193:300");
        UNIT_ASSERT(table);
        UNIT_ASSERT(table->Classify(TOp::READ, 4096, 100us, false) == ESli::Good);
        UNIT_ASSERT(table->Classify(TOp::READ, 4096, 101us, false) == ESli::Bad);
        UNIT_ASSERT(table->Classify(TOp::READ, 4097, 200us, false) == ESli::Good);
        UNIT_ASSERT(
            table->Classify(TOp::READ, 8193, 1us, false) == ESli::Unknown);
        UNIT_ASSERT(
            table->Classify(TOp::WRITE, 4096, 250us, false) == ESli::Good);
        const auto serialized = table->Serialize();
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:1:4097:100;0:4097:8193:200;1:1:8193:300",
            serialized);
        const auto parsed = TLatencySliTable::Deserialize(serialized);
        UNIT_ASSERT(parsed);
        UNIT_ASSERT_VALUES_EQUAL(serialized, parsed->Serialize());
    }

    Y_UNIT_TEST(ShouldRejectInvalidOrOverlappingTables)
    {
        for (const TString value:
             {"1;0:5:5:100",
              "1;0:1:9:0",
              "1;0:1:9:100;0:8:10:200",
              "1;0:1:9:100;1:5:5:100"})
        {
            UNIT_ASSERT_C(!TLatencySliTable::Deserialize(value), value);
        }
    }

    Y_UNIT_TEST(ShouldSelectTableByMediaKindAndRespectEnabled)
    {
        NProto::TLatencySliConfig proto;
        auto* media = proto.AddMedia();
        media->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_SSD);
        auto* thresholds = media->AddThresholds();
        thresholds->SetOperation(TOp::READ);
        auto* row = thresholds->AddRanges();
        row->SetStartBytes(1);
        row->SetEndBytes(9);
        row->SetThresholdUs(100);

        for (const bool enabled: {false, true}) {
            proto.SetEnabled(enabled);
            const TLatencySliConfig config(proto);
            UNIT_ASSERT_VALUES_EQUAL(enabled, config.GetEnabled());
            UNIT_ASSERT(config.GetValidationErrors().empty());

            const auto& ssd =
                config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
            UNIT_ASSERT(ssd);
            UNIT_ASSERT(ssd->IsValid());
            UNIT_ASSERT_VALUES_EQUAL(enabled, ssd->GetEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                enabled ? "1;0:1:9:100" : "",
                ssd->Serialize());

            // Check that unconfigured media kinds inherit the enabled flag.
            for (const auto kind:
                 {NCloud::NProto::STORAGE_MEDIA_HDD,
                  NCloud::NProto::STORAGE_MEDIA_DEFAULT})
            {
                const auto& table = config.GetTable(kind);
                UNIT_ASSERT(table);
                UNIT_ASSERT(table->IsValid());
                UNIT_ASSERT_VALUES_EQUAL(enabled, table->GetEnabled());
                UNIT_ASSERT_VALUES_EQUAL(
                    enabled ? "1" : "",
                    table->Serialize());
            }
        }
    }

    // Verify that Enabled controls READ/WRITE classification and that the
    // results remain unchanged after serialization and deserialization.
    Y_UNIT_TEST(ShouldRespectEnabledDuringClassification)
    {
        // Configure valid ranges independently of the Enabled flag.
        NProto::TLatencySliConfig proto;
        auto* media = proto.AddMedia();
        media->SetMediaKind(NCloud::NProto::STORAGE_MEDIA_SSD);
        for (const auto operation: {TOp::READ, TOp::WRITE}) {
            auto* thresholds = media->AddThresholds();
            thresholds->SetOperation(operation);
            auto* row = thresholds->AddRanges();
            row->SetEndBytes(8192);
            row->SetThresholdUs(100);
        }

        // Exercise the default, explicitly disabled and enabled configurations.
        for (const auto enabled:
             {std::optional<bool>{}, std::optional{false}, std::optional{true}})
        {
            auto configProto = proto;
            if (enabled) {
                configProto.SetEnabled(*enabled);
            }
            const TLatencySliConfig config(std::move(configProto));
            const auto table =
                config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
            const auto restored =
                TLatencySliTable::Deserialize(table->Serialize());
            UNIT_ASSERT(restored);

            // Preserve classification for successes and failures across the
            // serialization boundary, including the disabled configurations.
            const auto good =
                enabled.value_or(false) ? ESli::Good : ESli::Unknown;
            const auto bad =
                enabled.value_or(false) ? ESli::Bad : ESli::Unknown;
            for (const auto& current: {table, restored}) {
                for (const auto operation: {TOp::READ, TOp::WRITE}) {
                    UNIT_ASSERT(
                        current->Classify(operation, 4096, 100us, false) == good);
                    UNIT_ASSERT(
                        current->Classify(operation, 4096, 101us, false) == bad);
                    UNIT_ASSERT(
                        current->Classify(operation, 4096, 100us, true) == bad);
                    UNIT_ASSERT(
                        current->Classify(operation, 8192, 1us, false) ==
                        ESli::Unknown);
                }
            }
        }
    }

    // Verify lookup at both media kind bounds and outside the supported range.
    Y_UNIT_TEST(ShouldHandleMediaKindBoundaries)
    {
        using NCloud::NProto::EStorageMediaKind;
        using NCloud::NProto::EStorageMediaKind_MAX;
        using NCloud::NProto::EStorageMediaKind_MIN;

        // Give the first and last media kinds distinct thresholds.
        NProto::TLatencySliConfig proto;
        proto.SetEnabled(true);
        for (const auto kind: {EStorageMediaKind_MIN, EStorageMediaKind_MAX}) {
            auto* media = proto.AddMedia();
            media->SetMediaKind(kind);
            auto* thresholds = media->AddThresholds();
            thresholds->SetOperation(TOp::READ);
            auto* row = thresholds->AddRanges();
            row->SetEndBytes(4096);
            row->SetThresholdUs(kind == EStorageMediaKind_MIN ? 100 : 200);
        }
        const TLatencySliConfig config(std::move(proto));

        // Check that each bound resolves to its own table.
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:0:4096:100",
            config.GetTable(EStorageMediaKind_MIN)->Serialize());
        UNIT_ASSERT_VALUES_EQUAL(
            "1;0:0:4096:200",
            config.GetTable(EStorageMediaKind_MAX)->Serialize());

        // Expect an enabled table without thresholds for each out-of-range
        // kind.
        for (const int value:
             {EStorageMediaKind_MIN - 1, EStorageMediaKind_MAX + 1})
        {
            const auto kind = static_cast<EStorageMediaKind>(value);
            const auto& table = config.GetTable(kind);
            UNIT_ASSERT(table);
            UNIT_ASSERT_VALUES_EQUAL("1", table->Serialize());
        }
    }

    // Verify that a retained table outlives its configuration.
    Y_UNIT_TEST(ShouldKeepTableAfterConfigDestruction)
    {
        const auto mediaKind = NCloud::NProto::STORAGE_MEDIA_SSD;
        TLatencySliTablePtr table;
        {
            // Retain a table with one read range before destroying its config.
            NProto::TLatencySliConfig proto;
            proto.SetEnabled(true);
            auto* media = proto.AddMedia();
            media->SetMediaKind(mediaKind);
            auto* thresholds = media->AddThresholds();
            thresholds->SetOperation(TOp::READ);
            auto* row = thresholds->AddRanges();
            row->SetEndBytes(8192);
            row->SetThresholdUs(100);
            const TLatencySliConfig config(std::move(proto));
            table = config.GetTable(mediaKind);
        }

        // Check that the retained table still uses the original threshold.
        UNIT_ASSERT_VALUES_EQUAL("1;0:0:8192:100", table->Serialize());
        UNIT_ASSERT(table->Classify(TOp::READ, 4096, 100us, false) == ESli::Good);
    }

    Y_UNIT_TEST(ShouldReportValidationErrorsAndKeepOtherTables)
    {
        NProto::TLatencySliConfig proto;
        ParseProtoTextFromString(
            R"(
            Enabled: true

            Media {
              Thresholds {
                Operation: READ
              }

              Thresholds {
                Operation: WRITE
              }
            }

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  {}
                ]
              }

              Thresholds {
                Ranges: [
                  {},
                  {}
                ]
              }

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { StartBytes: 1 EndBytes: 9 ThresholdUs: 100 }
                ]
              }
            }
        )",
            proto);

        const TLatencySliConfig config(proto);
        UNIT_ASSERT_VALUES_EQUAL(
            proto.SerializeAsString(),
            config.GetConfigProto().SerializeAsString());
        const auto& errors = config.GetValidationErrors();
        UNIT_ASSERT_VALUES_EQUAL(3, errors.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "Media[0]: missing MediaKind. Ignoring media group.",
            errors[0]);
        UNIT_ASSERT_VALUES_EQUAL(
            "Media[1].Thresholds[1] (MediaKind=STORAGE_MEDIA_SSD): "
            "missing Operation. Ignoring thresholds group.",
            errors[1]);
        UNIT_ASSERT_VALUES_EQUAL(
            "MediaKind=STORAGE_MEDIA_SSD, Operation=READ: "
            "invalid or overlapping ranges. "
            "Requests for this operation will be Unknown.",
            errors[2]);

        const auto& table = config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
        UNIT_ASSERT(!table->IsValid());
        UNIT_ASSERT(!table->IsValid(TOp::READ));
        UNIT_ASSERT(table->IsValid(TOp::WRITE));
        UNIT_ASSERT_VALUES_EQUAL("1;1:1:9:100", table->Serialize());
    }

    // Verify that repeated groups share one set of ranges per operation.
    Y_UNIT_TEST(ShouldMergeRangesAcrossRepeatedGroups)
    {
        // Split disjoint writes and overlapping reads across two SSD blocks.
        NProto::TLatencySliConfig proto;
        ParseProtoTextFromString(
            R"(
            Enabled: true

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { StartBytes: 8 EndBytes: 16 ThresholdUs: 300 }
                ]
              }

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { EndBytes: 4 ThresholdUs: 100 }
                ]
              }

              Thresholds {
                Operation: READ
                Ranges: [
                  { EndBytes: 8 ThresholdUs: 100 }
                ]
              }
            }

            Media {
              MediaKind: STORAGE_MEDIA_SSD

              Thresholds {
                Operation: READ
                Ranges: [
                  { StartBytes: 4 EndBytes: 16 ThresholdUs: 200 }
                ]
              }

              Thresholds {
                Operation: WRITE
                Ranges: [
                  { StartBytes: 4 EndBytes: 8 ThresholdUs: 200 }
                ]
              }

              Thresholds {
                Operation: WRITE
              }
            }
        )",
            proto);

        // Both orders must reject only the reads and retain every write range.
        for (const bool reverse: {false, true}) {
            if (reverse) {
                proto.MutableMedia()->SwapElements(0, 1);
            }
            const TLatencySliConfig config(proto);
            const auto& table =
                config.GetTable(NCloud::NProto::STORAGE_MEDIA_SSD);
            UNIT_ASSERT_VALUES_EQUAL(1, config.GetValidationErrors().size());
            UNIT_ASSERT(!table->IsValid(TOp::READ));
            UNIT_ASSERT(table->IsValid(TOp::WRITE));
            UNIT_ASSERT_VALUES_EQUAL(
                "1;1:0:4:100;1:4:8:200;1:8:16:300",
                table->Serialize());
        }
    }

    Y_UNIT_TEST(ShouldPreserveChildTableFingerprint)
    {
        const auto table = TLatencySliTable::Deserialize("1;0:1:9:100");
        UNIT_ASSERT(table);
        UNIT_ASSERT_VALUES_EQUAL(
            "city128-v1:14511399367245914853:13989758724939815414",
            table->GetFingerprint());
    }

    Y_UNIT_TEST(ShouldRejectMalformedChildConfigWithoutThrowing)
    {
        for (const TString value:
             {";",
              ";;",
              ";1",
              "1;",
              "1;;0:1:9:100",
              "2;0:1:9:100",
              "1;0:1:9",
              "1;0:1:9:100:200",
              "1;0::9:100",
              "1;0:1:9:",
              "1;0:-1:9:100",
              "1;0:1:9:-1",
              "1;0:1:9:abc",
              "1;0:1:9:18446744073709551616"})
        {
            UNIT_ASSERT_C(!TLatencySliTable::Deserialize(value), value);
        }
        const auto disabled = TLatencySliTable::Deserialize("");
        UNIT_ASSERT(disabled);
        UNIT_ASSERT(!disabled->GetEnabled());
        const auto empty = TLatencySliTable::Deserialize("1");
        UNIT_ASSERT(empty);
        UNIT_ASSERT(empty->GetEnabled());
        UNIT_ASSERT_VALUES_EQUAL("1", empty->Serialize());
    }

    Y_UNIT_TEST(ShouldLeaveRequestsWithoutThresholdsUnjudged)
    {
        const auto table = TLatencySliTable::Deserialize("1;0:1:8193:100");
        UNIT_ASSERT(table);
        for (bool failed: {false, true}) {
            const auto expected = ESli::Unknown;
            UNIT_ASSERT(
                table->Classify(TOp::WRITE, 4096, 100us, failed) == expected);
        }
        UNIT_ASSERT(table->Classify(TOp::READ, 4096, 1ms, false) == ESli::Bad);
        UNIT_ASSERT(table->Classify(TOp::READ, 4096, 1us, true) == ESli::Bad);
    }

    // Verify that unknown operations fail to deserialize and classify as
    // Unknown.
    Y_UNIT_TEST(ShouldLeaveUnsupportedOperationsUnjudged)
    {
        const auto table =
            TLatencySliTable::Deserialize("1;0:0:8192:100;1:0:8192:100");
        UNIT_ASSERT(table);

        for (const int value:
             {TOp::EOperation_MIN - 1, TOp::EOperation_MAX + 1})
        {
            const TString serialized = TStringBuilder()
                                       << "1;" << value << ":0:8192:100";
            UNIT_ASSERT_C(
                !TLatencySliTable::Deserialize(serialized),
                serialized);

            const auto operation = static_cast<TOp::EOperation>(value);
            UNIT_ASSERT(!table->IsValid(operation));
            UNIT_ASSERT(
                table->Classify(operation, 4096, 100us, false) == ESli::Unknown);
        }
    }
}

}   // namespace NCloud::NBlockStore
