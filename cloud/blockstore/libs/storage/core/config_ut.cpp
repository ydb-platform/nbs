#include "config.h"

#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/core/control/immediate_control_board_impl.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>
#include <util/string/cast.h>

#include <barrier>
#include <cmath>
#include <functional>
#include <latch>
#include <limits>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>

namespace NCloud::NBlockStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

using TStorageProto = NProto::TStorageServiceConfig;

// Create feature rules that enable UseRdma only for 'diskId'.
NFeatures::TFeaturesConfigPtr MakeRdmaFeaturesConfig(const TString& diskId)
{
    NCloud::NProto::TFeaturesConfig proto;
    auto* feature = proto.AddFeatures();
    feature->SetName("UseRdma");
    feature->MutableWhitelist()->AddEntityIds(diskId);
    return std::make_shared<NFeatures::TFeaturesConfig>(proto);
}

// Check that a field has an applicable override with the expected value.
void AssertOverrideValue(
    const TStorageConfigControls& controls,
    TStringBuf name,
    i64 expected)
{
    const auto info = controls.GetOverrideInfo(name);
    UNIT_ASSERT_C(info && info->IsValid, name);
    UNIT_ASSERT_VALUES_EQUAL_C(expected, info->Value, name);
}

// Check selective override reset through typed getters, including removal to
// the compiled fallback and preservation on repeated or unrelated updates.
template <typename TValue, typename TSetter, typename TGetter>
void CheckUpdateDefaults(
    const TString& name,
    TSetter setter,
    TGetter getter,
    TValue initialValue,
    std::optional<TValue> updatedValue,
    i64 overrideValue)
{
    // Retain the original raw value while sharing the registered controls.
    NProto::TStorageServiceConfig proto;
    std::invoke(setter, proto, initialValue);
    auto controls = std::make_shared<TStorageConfigControls>(proto);
    const TStorageConfig retained(proto, nullptr, controls);
    NKikimr::TControlBoard board;
    controls->Register(board);
    const TString controlName = "BlockStore_" + name;
    TAtomic previousValue = {};
    board.SetValue(controlName, overrideValue, previousValue);
    AssertOverrideValue(*controls, name, overrideValue);

    // Keep the override when this field's configured value does not change.
    controls->UpdateDefaults(proto);
    AssertOverrideValue(*controls, name, overrideValue);
    proto.SetMaxMigrationIoDepth(7);
    controls->UpdateDefaults(proto);
    AssertOverrideValue(*controls, name, overrideValue);

    // Replace or remove this field and expose each snapshot's own raw value.
    NProto::TStorageServiceConfig nextProto;
    if (updatedValue) {
        std::invoke(setter, nextProto, *updatedValue);
    }
    const TStorageConfig defaults({}, nullptr);
    const auto expectedValue = updatedValue.value_or((defaults.*getter)());
    controls->UpdateDefaults(nextProto);
    const TStorageConfig updated(nextProto, nullptr, controls);
    if constexpr (std::is_enum_v<TValue>) {
        UNIT_ASSERT_EQUAL(expectedValue, (updated.*getter)());
    } else {
        UNIT_ASSERT_VALUES_EQUAL(expectedValue, (updated.*getter)());
    }
    UNIT_ASSERT(!controls->GetOverrideInfo(name));
    UNIT_ASSERT_EQUAL(initialValue, (retained.*getter)());

    // Preserve a new override on repetition of the last accepted baseline.
    // A bool has only two values, so override it with the original baseline.
    i64 nextOverrideValue = overrideValue;
    if constexpr (std::is_same_v<TValue, bool>) {
        nextOverrideValue = initialValue;
    }
    board.SetValue(controlName, nextOverrideValue, previousValue);
    AssertOverrideValue(*controls, name, nextOverrideValue);
    controls->UpdateDefaults(nextProto);
    AssertOverrideValue(*controls, name, nextOverrideValue);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStorageConfigTest)
{
    // Verify that every TStorageConfig RW parameter has AllowRuntimeUpdate=true
    // and every RO parameter has no AllowRuntimeUpdate=true proto marker.
    Y_UNIT_TEST(ShouldAllowRuntimeUpdateForRwParameters)
    {
        const auto error = TStorageConfig::VerifyParameterMarkers();
        UNIT_ASSERT_C(!HasError(error), error.GetMessage());
    }

    // Verify the value sources, initial Features and control ownership in all
    // constructors, including copying from an RW proto with different RO
    // fields.
    Y_UNIT_TEST(ShouldInitializeRawValuesFeaturesAndControlsInAllConstructors)
    {
        const auto featuresConfig = MakeRdmaFeaturesConfig("disk");

        TStorageProto initialProto;
        initialProto.SetSchemeShardDir("/initial");
        initialProto.SetCleanupThreshold(100);

        // TStorageConfig(NProto::TStorageServiceConfig,
        //                NFeatures::TFeaturesConfigPtr)
        // Check initial values, Features and independently created controls.
        {
            const TStorageConfig config(initialProto, featuresConfig);
            const TStorageConfig anotherConfig(initialProto, featuresConfig);

            UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(100, config.GetCleanupThreshold());

            UNIT_ASSERT(config.IsUseRdmaFeatureEnabled({}, {}, "disk"));
            UNIT_ASSERT(!config.IsUseRdmaFeatureEnabled({}, {}, "other"));

            UNIT_ASSERT(config.GetControls());
            UNIT_ASSERT(anotherConfig.GetControls());
            UNIT_ASSERT(config.GetControls() != anotherConfig.GetControls());

            // Preserve absent feature rules in the consistent configuration.
            const TStorageConfig configWithoutFeatures(initialProto, nullptr);
            UNIT_ASSERT(!configWithoutFeatures.GetFeaturesConfig());
            UNIT_ASSERT(!configWithoutFeatures.GetConsistentConfig()
                             ->GetFeaturesConfig());
        }

        // TStorageConfig(NProto::TStorageServiceConfig,
        //                NFeatures::TFeaturesConfigPtr,
        //                TStorageConfigControlsPtr)
        // Check explicit control sharing and disabled ICB for a null parameter.
        {
            const auto controls =
                std::make_shared<TStorageConfigControls>(initialProto);

            TStorageProto configProto = initialProto;
            configProto.SetSchemeShardDir("/shared-controls");
            configProto.SetCleanupThreshold(300);

            const TStorageConfig config(configProto, featuresConfig, controls);

            const TStorageConfig configWithoutControls(
                configProto,
                featuresConfig,
                nullptr);

            UNIT_ASSERT_VALUES_EQUAL(
                "/shared-controls",
                config.GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(300, config.GetCleanupThreshold());

            UNIT_ASSERT(config.IsUseRdmaFeatureEnabled({}, {}, "disk"));

            UNIT_ASSERT(config.GetControls() == controls);
            UNIT_ASSERT(!configWithoutControls.GetControls());
            UNIT_ASSERT(
                !configWithoutControls.GetConsistentConfig()->GetControls());

            UNIT_ASSERT_VALUES_EQUAL(
                300,
                configWithoutControls.GetCleanupThreshold());

            UNIT_ASSERT(
                configWithoutControls.IsUseRdmaFeatureEnabled({}, {}, "disk"));

            // Keep the raw proto when defaults are refreshed without ICB.
            configWithoutControls.UpdateControlsDefaults();
            UNIT_ASSERT_VALUES_EQUAL(
                configProto.SerializeAsString(),
                configWithoutControls.GetEffectiveStorageConfigProto()
                    .SerializeAsString());

            // Preserve disabled ICB while copying and applying a patch.
            const auto copy =
                std::make_shared<TStorageConfig>(configWithoutControls);
            UNIT_ASSERT(!copy->GetControls());
            UNIT_ASSERT_VALUES_EQUAL(300, copy->GetCleanupThreshold());
            TStorageProto patch;
            patch.SetCleanupThreshold(400);
            const auto patched = TStorageConfig::Merge(copy, patch);
            UNIT_ASSERT(!patched->GetControls());
            UNIT_ASSERT_VALUES_EQUAL(400, patched->GetCleanupThreshold());
            UNIT_ASSERT(patched->IsUseRdmaFeatureEnabled({}, {}, "disk"));
        }

        // TStorageConfig(const TStorageConfig&, NProto::TStorageServiceConfig)
        // Check replacement values, inherited Features and shared controls.
        {
            const TStorageConfig initialConfig(initialProto, featuresConfig);

            TStorageProto replacementProto;
            replacementProto.SetSchemeShardDir("/replacement");
            replacementProto.SetCleanupThreshold(400);

            const TStorageConfig config(
                initialConfig,
                std::move(replacementProto));

            UNIT_ASSERT_VALUES_EQUAL(
                "/replacement",
                config.GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(400, config.GetCleanupThreshold());

            UNIT_ASSERT(config.IsUseRdmaFeatureEnabled({}, {}, "disk"));

            UNIT_ASSERT(config.GetControls() == initialConfig.GetControls());

            UNIT_ASSERT_VALUES_EQUAL(
                "/initial",
                initialConfig.GetSchemeShardDir());

            UNIT_ASSERT_VALUES_EQUAL(
                100,
                initialConfig.GetCleanupThreshold());
        }

        // TStorageConfig(const TStorageConfig&)
        // Check construction-time RO values and current RW values.
        {
            TStorageConfig initialConfig(initialProto, featuresConfig);

            TStorageProto updatedRwProto;
            updatedRwProto.SetSchemeShardDir("/updated-rw");
            updatedRwProto.SetCleanupThreshold(200);

            initialConfig.SetRwStorageConfig(std::move(updatedRwProto));

            const TStorageConfig config(initialConfig);

            UNIT_ASSERT_VALUES_EQUAL(
                "/initial",
                initialConfig.GetSchemeShardDir());

            UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(200, config.GetCleanupThreshold());

            UNIT_ASSERT_VALUES_EQUAL(
                "/initial",
                config.GetRoStorageConfigProto()->GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(
                100,
                config.GetRoStorageConfigProto()->GetCleanupThreshold());
            UNIT_ASSERT_VALUES_EQUAL(
                "/updated-rw",
                config.GetRwStorageConfigProto()->GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(
                200,
                config.GetRwStorageConfigProto()->GetCleanupThreshold());

            UNIT_ASSERT_VALUES_EQUAL(
                initialConfig.GetStorageConfigProto()->SerializeAsString(),
                config.GetStorageConfigProto()->SerializeAsString());

            UNIT_ASSERT(config.IsUseRdmaFeatureEnabled({}, {}, "disk"));

            UNIT_ASSERT(config.GetControls() == initialConfig.GetControls());
        }
    }

    // Verify that construction copies both RO and RW fields from the input
    // proto.
    Y_UNIT_TEST(ShouldCopyInputProtoOnConstruction)
    {
        // Create a configuration while retaining mutable access to its input.
        const TStorageConfig source({}, nullptr);
        TStorageProto proto;
        proto.SetCleanupThreshold(100);
        proto.SetSchemeShardDir("/initial");
        const TStorageConfig config(source, proto);
        const auto retained = config.GetRwStorageConfigProto();

        // Change the input and keep both getters and the stored proto
        // unchanged.
        proto.SetCleanupThreshold(200);
        proto.SetSchemeShardDir("/changed");
        UNIT_ASSERT_VALUES_EQUAL(100, config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());
        UNIT_ASSERT_VALUES_EQUAL(100, retained->GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL("/initial", retained->GetSchemeShardDir());
    }

    // Verify that copying preserves RO values when the current RW proto
    // omits the corresponding fields.
    Y_UNIT_TEST(ShouldPreserveRoValuesWhenCopiedRwProtoOmitsRoFields)
    {
        // Keep an explicit RO value in the original construction-time proto.
        TStorageProto initialProto;
        initialProto.SetSchemeShardDir("/initial");
        initialProto.SetCleanupThreshold(100);

        TStorageConfig initialConfig(initialProto, nullptr);

        // Omit that RO field from the RW proto used to construct the copy.
        TStorageProto updatedRwProto;
        updatedRwProto.SetCleanupThreshold(200);

        initialConfig.SetRwStorageConfig(std::move(updatedRwProto));

        const TStorageConfig copiedConfig(initialConfig);

        // Preserve the original RO value and its absence in the RW proto.
        UNIT_ASSERT_VALUES_EQUAL("/initial", initialConfig.GetSchemeShardDir());

        UNIT_ASSERT(
            !initialConfig.GetRwStorageConfigProto()->HasSchemeShardDir());
        UNIT_ASSERT(
            copiedConfig.GetRoStorageConfigProto()->HasSchemeShardDir());
        UNIT_ASSERT(
            !copiedConfig.GetRwStorageConfigProto()->HasSchemeShardDir());

        UNIT_ASSERT_VALUES_EQUAL("/initial", copiedConfig.GetSchemeShardDir());

        UNIT_ASSERT_VALUES_EQUAL(200, copiedConfig.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(
            200,
            copiedConfig.GetRwStorageConfigProto()->GetCleanupThreshold());
    }

    // Verify exact scalar values on RW replacement and compiled defaults for
    // fields absent from the replacement proto.
    Y_UNIT_TEST(ShouldPreserveScalarPrecisionWhenReplacingRwConfig)
    {
        // Retain the initial empty proto before setting exact scalar values.
        TStorageConfig config({}, nullptr);

        const auto initialRwProto = config.GetRwStorageConfigProto();

        TStorageProto updatedRwProto;
        updatedRwProto.SetNonReplicatedAgentTimeoutGrowthFactor(2.75);
        updatedRwProto.SetMaxReadWriteRangeSize(Max<ui64>());
        updatedRwProto.SetHiveLockExpireTimeout(123);

        config.SetRwStorageConfig(std::move(updatedRwProto));

        // Preserve fractional doubles, full unsigned values and duration units.
        UNIT_ASSERT_VALUES_EQUAL(
            2.75,
            config.GetNonReplicatedAgentTimeoutGrowthFactor());

        UNIT_ASSERT_VALUES_EQUAL(
            Max<ui64>(),
            config.GetMaxReadWriteRangeSize());

        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(123),
            config.GetHiveLockExpireTimeout());

        UNIT_ASSERT(!initialRwProto->HasMaxReadWriteRangeSize());

        // Restore compiled defaults by replacing all RW fields with absence.
        config.SetRwStorageConfig(*initialRwProto);

        const TStorageConfig defaults({}, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetNonReplicatedAgentTimeoutGrowthFactor(),
            config.GetNonReplicatedAgentTimeoutGrowthFactor());

        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetMaxReadWriteRangeSize(),
            config.GetMaxReadWriteRangeSize());

        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetHiveLockExpireTimeout(),
            config.GetHiveLockExpireTimeout());

        UNIT_ASSERT(
            !config.GetRwStorageConfigProto()->HasMaxReadWriteRangeSize());
    }

    // Verify that RW updates copy their input and preserve previously read
    // protos.
    Y_UNIT_TEST(ShouldCopyInputProtoOnRwUpdate)
    {
        // Apply an update while retaining mutable access to its input.
        TStorageConfig config({}, nullptr);
        TStorageProto proto;
        proto.SetCleanupThreshold(100);
        config.SetRwStorageConfig(proto);
        const auto retained = config.GetRwStorageConfigProto();

        // Keep the accepted values until the modified input is applied again.
        proto.SetCleanupThreshold(200);
        UNIT_ASSERT_VALUES_EQUAL(100, config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(
            100,
            config.GetRwStorageConfigProto()->GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(100, retained->GetCleanupThreshold());

        // Reuse and then clear the input without changing either stored
        // version.
        config.SetRwStorageConfig(proto);
        proto.Clear();
        UNIT_ASSERT_VALUES_EQUAL(200, config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(
            200,
            config.GetRwStorageConfigProto()->GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(100, retained->GetCleanupThreshold());
    }

    // Verify that RO and RW proto getters retain their separate input versions.
    Y_UNIT_TEST(ShouldKeepRoProtoWhileReplacingRwProto)
    {
        // Retain both input views before applying a runtime update.
        TStorageProto initial;
        initial.SetSchemeShardDir("/initial");
        initial.SetCleanupThreshold(100);
        TStorageConfig config(initial, nullptr);
        const auto roProto = config.GetRoStorageConfigProto();
        const auto rwProto = config.GetRwStorageConfigProto();

        // Supply a different RO value and omit the RW field in the new input.
        TStorageProto update;
        update.SetSchemeShardDir("/updated");
        config.SetRwStorageConfig(std::move(update));

        // Keep the initial RO proto and its original RW field unchanged.
        UNIT_ASSERT_VALUES_EQUAL(
            "/initial",
            config.GetRoStorageConfigProto()->GetSchemeShardDir());
        UNIT_ASSERT_VALUES_EQUAL(
            100,
            config.GetRoStorageConfigProto()->GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL("/initial", roProto->GetSchemeShardDir());
        UNIT_ASSERT_VALUES_EQUAL(100, rwProto->GetCleanupThreshold());

        // Check the new RW input and the unchanged construction-time RO values.
        const auto updatedRwProto = config.GetRwStorageConfigProto();
        UNIT_ASSERT_VALUES_EQUAL(
            "/updated",
            updatedRwProto->GetSchemeShardDir());
        UNIT_ASSERT(!updatedRwProto->HasCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());
        const TStorageConfig defaults({}, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetCleanupThreshold(),
            config.GetCleanupThreshold());
    }

    // Verify that replacing RW values in any configuration changes neither
    // the getters nor the RW protos of configurations sharing other parts.
    Y_UNIT_TEST(ShouldUpdateRwConfigOnlyInTargetInstance)
    {
        // Create configurations through all constructors with shared controls.
        TStorageProto initialProto;
        initialProto.SetCleanupThreshold(100);

        TStorageConfig initialConfig(initialProto, nullptr);

        TStorageProto sharedControlsProto;
        sharedControlsProto.SetCleanupThreshold(300);

        TStorageConfig configWithSharedControls(
            sharedControlsProto,
            nullptr,
            initialConfig.GetControls());

        TStorageProto replacementProto;
        replacementProto.SetCleanupThreshold(400);

        TStorageConfig configWithNewProto(
            initialConfig,
            std::move(replacementProto));

        TStorageConfig copiedConfig(initialConfig);
        const TVector<TStorageConfig*> configs = {
            &initialConfig,
            &configWithSharedControls,
            &configWithNewProto,
            &copiedConfig};
        TVector<ui32> expectedValues = {100, 300, 400, 100};

        // Update each instance and keep every other instance's values
        // unchanged.
        for (ui32 i = 0; i != configs.size(); ++i) {
            TStorageProto updatedRwProto;
            updatedRwProto.SetCleanupThreshold(1000 + i);

            configs[i]->SetRwStorageConfig(std::move(updatedRwProto));

            expectedValues[i] = 1000 + i;

            for (size_t j = 0; j != configs.size(); ++j) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    expectedValues[j],
                    configs[j]->GetCleanupThreshold(),
                    j);

                UNIT_ASSERT_VALUES_EQUAL_C(
                    expectedValues[j],
                    configs[j]
                        ->GetRwStorageConfigProto()
                        ->GetCleanupThreshold(),
                    j);
            }
        }
    }

    // Verify that retained RO/RW protos preserve values and field presence
    // after the configuration that returned them is destroyed.
    Y_UNIT_TEST(ShouldKeepReturnedProtosAfterConfigDestruction)
    {
        TStorageServiceConfigPtr roProto;
        TStorageServiceConfigPtr initialRwProto;
        TStorageServiceConfigPtr rwProto;

        // Retain the original protos and a replacement with an absent RO field.
        {
            TStorageProto initialProto;
            initialProto.SetSchemeShardDir("/initial");
            initialProto.SetCleanupThreshold(100);

            TStorageConfig config(initialProto, nullptr);
            roProto = config.GetRoStorageConfigProto();
            initialRwProto = config.GetRwStorageConfigProto();

            TStorageProto replacementProto;
            replacementProto.SetCleanupThreshold(200);

            config.SetRwStorageConfig(std::move(replacementProto));

            rwProto = config.GetRwStorageConfigProto();
        }

        // Read both original versions and the replacement without their owner.
        for (const auto& proto: {roProto, initialRwProto}) {
            UNIT_ASSERT(proto->HasSchemeShardDir());
            UNIT_ASSERT(proto->HasCleanupThreshold());

            UNIT_ASSERT_VALUES_EQUAL("/initial", proto->GetSchemeShardDir());
            UNIT_ASSERT_VALUES_EQUAL(100, proto->GetCleanupThreshold());
        }

        UNIT_ASSERT(!rwProto->HasSchemeShardDir());
        UNIT_ASSERT(rwProto->HasCleanupThreshold());

        UNIT_ASSERT_VALUES_EQUAL(200, rwProto->GetCleanupThreshold());
    }

    // Verify independent feature updates in the original configuration and
    // copies.
    Y_UNIT_TEST(ShouldReplaceFeaturesIndependentlyInCopies)
    {
        // Give the original and its copies the same initial feature rules.
        TStorageConfig original({}, MakeRdmaFeaturesConfig("initial"));
        TStorageConfig copy(original);
        TStorageConfig copyWithNewProto(original, TStorageProto{});
        UNIT_ASSERT_EQUAL(
            original.GetFeaturesConfig(),
            copy.GetFeaturesConfig());
        UNIT_ASSERT_EQUAL(original.GetControls(), copy.GetControls());

        // Replace the source rules without changing either copy.
        original.SetFeaturesConfig(MakeRdmaFeaturesConfig("original"));
        UNIT_ASSERT(original.IsUseRdmaFeatureEnabled({}, {}, "original"));
        UNIT_ASSERT(copy.IsUseRdmaFeatureEnabled({}, {}, "initial"));
        UNIT_ASSERT(
            copyWithNewProto.IsUseRdmaFeatureEnabled({}, {}, "initial"));

        // Replace a copy's rules without changing its source or sibling.
        copy.SetFeaturesConfig(MakeRdmaFeaturesConfig("copy"));
        UNIT_ASSERT(copy.IsUseRdmaFeatureEnabled({}, {}, "copy"));
        UNIT_ASSERT(original.IsUseRdmaFeatureEnabled({}, {}, "original"));
        UNIT_ASSERT(
            copyWithNewProto.IsUseRdmaFeatureEnabled({}, {}, "initial"));
    }

    // Verify that RW updates preserve feature rules and feature updates
    // preserve each instance's RO/RW values and complete protos.
    Y_UNIT_TEST(ShouldUpdateFeaturesAndRwConfigIndependently)
    {
        // Create a configuration and a copy with the same initial values.
        TStorageProto initialProto;
        initialProto.SetSchemeShardDir("/initial");
        initialProto.SetCleanupThreshold(100);

        TStorageConfig initialConfig(
            initialProto,
            MakeRdmaFeaturesConfig("initial"));

        TStorageConfig copiedConfig(initialConfig);

        // Change RW values without clearing the existing feature rules.
        TStorageProto updatedRwProto;
        updatedRwProto.SetSchemeShardDir("/updated-rw");
        updatedRwProto.SetCleanupThreshold(200);

        initialConfig.SetRwStorageConfig(std::move(updatedRwProto));

        for (const auto* config: {&initialConfig, &copiedConfig}) {
            UNIT_ASSERT(config->IsUseRdmaFeatureEnabled({}, {}, "initial"));
            UNIT_ASSERT(!config->IsUseRdmaFeatureEnabled({}, {}, "updated"));
        }
        const auto roProto = *initialConfig.GetRoStorageConfigProto();

        const auto rwProto = *initialConfig.GetRwStorageConfigProto();

        const auto copiedRoProto = *copiedConfig.GetRoStorageConfigProto();

        const auto copiedRwProto = *copiedConfig.GetRwStorageConfigProto();

        // Replace the copy's feature rules without changing RO/RW values.
        copiedConfig.SetFeaturesConfig(MakeRdmaFeaturesConfig("updated"));

        for (const auto* config: {&initialConfig, &copiedConfig}) {
            UNIT_ASSERT_VALUES_EQUAL("/initial", config->GetSchemeShardDir());
        }
        UNIT_ASSERT(initialConfig.IsUseRdmaFeatureEnabled({}, {}, "initial"));
        UNIT_ASSERT(!initialConfig.IsUseRdmaFeatureEnabled({}, {}, "updated"));
        UNIT_ASSERT(copiedConfig.IsUseRdmaFeatureEnabled({}, {}, "updated"));
        UNIT_ASSERT(!copiedConfig.IsUseRdmaFeatureEnabled({}, {}, "initial"));
        UNIT_ASSERT_VALUES_EQUAL(200, initialConfig.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(100, copiedConfig.GetCleanupThreshold());

        UNIT_ASSERT_VALUES_EQUAL(
            roProto.SerializeAsString(),
            initialConfig.GetRoStorageConfigProto()->SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(
            rwProto.SerializeAsString(),
            initialConfig.GetRwStorageConfigProto()->SerializeAsString());

        UNIT_ASSERT_VALUES_EQUAL(
            copiedRoProto.SerializeAsString(),
            copiedConfig.GetRoStorageConfigProto()->SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(
            copiedRwProto.SerializeAsString(),
            copiedConfig.GetRwStorageConfigProto()->SerializeAsString());
    }

    // Verify that consistent configurations remain unchanged after updates.
    Y_UNIT_TEST(ShouldRetainConsistentConfigAcrossUpdates)
    {
        // Retain the initial consistent configuration.
        const auto makeConfig = [](const TString& storageRoString,
                                   ui32 storageRwNum,
                                   const TString& featureEntityId,
                                   TDuration featureDuration,
                                   const TString& featureString)
        {
            TStorageProto storageProto;
            storageProto.SetSchemeShardDir(storageRoString);
            storageProto.SetCleanupThreshold(storageRwNum);

            auto proto =
                MakeRdmaFeaturesConfig(featureEntityId)->GetConfigProto();

            auto* durationFeature = proto.AddFeatures();
            durationFeature->SetName("MaxTimedOutDeviceStateDuration");
            durationFeature->MutableWhitelist()->AddEntityIds(featureEntityId);
            durationFeature->SetValue(featureDuration.ToString());

            auto* poolFeature = proto.AddFeatures();
            poolFeature->SetName("SSDSystemChannelPoolKind");
            poolFeature->MutableWhitelist()->AddEntityIds(featureEntityId);
            poolFeature->SetValue(featureString);

            return std::pair<TStorageProto, NFeatures::TFeaturesConfigPtr>{
                std::move(storageProto),
                std::make_shared<NFeatures::TFeaturesConfig>(std::move(proto))};
        };

        auto [initial, initialFeatures] = makeConfig(
            "/initial",
            100,
            "initial",
            TDuration::Seconds(1),
            "ssd-initial");
        TStorageConfig config(std::move(initial), initialFeatures);
        const auto first = config.GetConsistentConfig();
        UNIT_ASSERT(first);
        UNIT_ASSERT_EQUAL(first, config.GetConsistentConfig());
        UNIT_ASSERT_EQUAL(first, first->GetConsistentConfig());
        UNIT_ASSERT_EQUAL(config.GetControls(), first->GetControls());
        UNIT_ASSERT_EQUAL(initialFeatures, first->GetFeaturesConfig());

        // Publish both new parts while keeping construction-time RO values.
        auto [update, updatedFeatures] = makeConfig(
            "/ignored",
            200,
            "updated",
            TDuration::Seconds(2),
            "ssd-updated");
        config.SetRwStorageAndFeaturesConfig(
            std::move(update),
            updatedFeatures);
        const auto second = config.GetConsistentConfig();
        UNIT_ASSERT(second != first);
        UNIT_ASSERT_EQUAL(second, config.GetConsistentConfig());
        UNIT_ASSERT_VALUES_EQUAL("/initial", second->GetSchemeShardDir());

        for (const auto* current: {&std::as_const(config), second.get()}) {
            UNIT_ASSERT_VALUES_EQUAL(200, current->GetCleanupThreshold());
            UNIT_ASSERT_EQUAL(updatedFeatures, current->GetFeaturesConfig());
            UNIT_ASSERT(current->IsUseRdmaFeatureEnabled({}, {}, "updated"));
            UNIT_ASSERT_VALUES_EQUAL(
                TDuration::Seconds(2),
                current->GetMaxTimedOutDeviceStateDurationFeatureValue(
                    {},
                    {},
                    "updated"));
            UNIT_ASSERT_VALUES_EQUAL(
                "ssd-updated",
                current->GetSSDSystemChannelPoolKindFeatureValue(
                    {},
                    {},
                    "updated"));
        }

        UNIT_ASSERT_VALUES_EQUAL(100, first->GetCleanupThreshold());
        UNIT_ASSERT(first->IsUseRdmaFeatureEnabled({}, {}, "initial"));
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(1),
            first->GetMaxTimedOutDeviceStateDurationFeatureValue(
                {},
                {},
                "initial"));
        UNIT_ASSERT_VALUES_EQUAL(
            "ssd-initial",
            first->GetSSDSystemChannelPoolKindFeatureValue({}, {}, "initial"));

        // Keep the consistent configuration unchanged when a copy is updated.
        TStorageConfig copy(*first);
        copy.SetFeaturesConfig(MakeRdmaFeaturesConfig("copy"));
        UNIT_ASSERT(first->IsUseRdmaFeatureEnabled({}, {}, "initial"));
        UNIT_ASSERT(copy.IsUseRdmaFeatureEnabled({}, {}, "copy"));

        // Clear live rules while preserving both retained configurations.
        config.SetFeaturesConfig(nullptr);
        UNIT_ASSERT(!config.GetFeaturesConfig());
        UNIT_ASSERT(!config.GetConsistentConfig()->GetFeaturesConfig());
        UNIT_ASSERT_EQUAL(initialFeatures, first->GetFeaturesConfig());
        UNIT_ASSERT_EQUAL(updatedFeatures, second->GetFeaturesConfig());
    }

    // Verify that snapshots and copies captured during concurrent joint updates
    // contain complete states and remain unchanged after later updates.
    Y_UNIT_TEST(ShouldKeepSnapshotsAndCopiesConsistentDuringConcurrentUpdates)
    {
        // Disable ICB. Only raw Storage and Features must be compared.
        constexpr ui32 Iterations = 1000;
        TStorageProto initialProto;
        initialProto.SetCleanupThreshold(0);
        TStorageConfig config(
            std::move(initialProto),
            MakeRdmaFeaturesConfig("0"),
            nullptr);

        // Retain captured states. Their values must be preserved through all
        // subsequent updates, including the initial state.
        TVector<std::pair<TStorageConfigPtr, ui32>> retained;
        retained.reserve(2 * (Iterations + 1));
        retained.emplace_back(config.GetConsistentConfig(), 0);
        retained.emplace_back(std::make_shared<TStorageConfig>(config), 0);

        const auto checkState =
            [](const TStorageConfig& captured, ui32 generation)
        {
            UNIT_ASSERT_VALUES_EQUAL(
                generation,
                captured.GetCleanupThreshold());
            UNIT_ASSERT(
                captured.IsUseRdmaFeatureEnabled({}, {}, ToString(generation)));
        };

        // Publish correlated values concurrently with capture. Each observed
        // pair must be taken from one complete configuration state.
        std::latch start{2};
        std::thread writer(
            [&]
            {
                start.arrive_and_wait();
                for (ui32 i = 1; i <= Iterations; ++i) {
                    TStorageProto update;
                    update.SetCleanupThreshold(i);
                    config.SetRwStorageAndFeaturesConfig(
                        std::move(update),
                        MakeRdmaFeaturesConfig(ToString(i)));
                }
            });

        Y_DEFER
        {
            if (writer.joinable()) {
                writer.join();
            }
        };

        start.arrive_and_wait();
        for (ui32 i = 0; i < Iterations; ++i) {
            const auto snapshot = config.GetConsistentConfig();
            UNIT_ASSERT(snapshot);
            const auto snapshotGeneration = snapshot->GetCleanupThreshold();
            checkState(*snapshot, snapshotGeneration);
            retained.emplace_back(snapshot, snapshotGeneration);

            auto copy = std::make_shared<TStorageConfig>(config);
            const auto copyGeneration = copy->GetCleanupThreshold();
            checkState(*copy, copyGeneration);
            retained.emplace_back(std::move(copy), copyGeneration);
        }

        // Every captured state must still match its original values.
        writer.join();
        for (const auto& [captured, generation]: retained) {
            checkState(*captured, generation);
        }
        checkState(*config.GetConsistentConfig(), Iterations);
    }

    // Verify that changes to both Storage and Features are preserved after
    // independent concurrent updates.
    Y_UNIT_TEST(ShouldKeepConcurrentStorageAndFeaturesUpdates)
    {
        // Disable ICB. Each completed round must retain both raw updates.
        constexpr ui32 Iterations = 1000;
        TStorageProto initial;
        initial.SetCleanupThreshold(0);
        TStorageConfig config(
            std::move(initial),
            MakeRdmaFeaturesConfig("0"),
            nullptr);

        // Start independent updates together. Their changes must be preserved
        // regardless of which writer finishes first.
        std::barrier round{3};
        std::thread storageWriter(
            [&]
            {
                for (ui32 i = 1; i <= Iterations; ++i) {
                    round.arrive_and_wait();
                    TStorageProto update;
                    update.SetCleanupThreshold(i);
                    config.SetRwStorageConfig(std::move(update));
                    round.arrive_and_wait();
                }
            });
        std::thread featuresWriter(
            [&]
            {
                for (ui32 i = 1; i <= Iterations; ++i) {
                    round.arrive_and_wait();
                    config.SetFeaturesConfig(
                        MakeRdmaFeaturesConfig(ToString(i)));
                    round.arrive_and_wait();
                }
            });

        // Observe each round after both writers finish. Both updates must be
        // retained before either writer can start the next round.
        std::optional<ui32> failedIteration;
        for (ui32 i = 1; i <= Iterations; ++i) {
            round.arrive_and_wait();
            round.arrive_and_wait();
            const auto snapshot = config.GetConsistentConfig();
            if (!snapshot || snapshot->GetCleanupThreshold() != i ||
                !snapshot->IsUseRdmaFeatureEnabled({}, {}, ToString(i)))
            {
                failedIteration = failedIteration.value_or(i);
            }
        }

        // Join both writers. Changes from both updates must be preserved.
        storageWriter.join();
        featuresWriter.join();
        UNIT_ASSERT_C(
            !failedIteration,
            "Lost an independent update at iteration " +
                ToString(failedIteration.value_or(0)));
    }

    // Verify RO/RW composition and field presence after updates.
    // Check that previously returned protos remain unchanged.
    Y_UNIT_TEST(ShouldPrepareCurrentStorageConfigProto)
    {
        // Give the initial proto both RO and RW fields.
        TStorageProto initial;
        initial.SetSchemeShardDir("/initial");
        initial.SetCleanupThreshold(100);
        initial.SetHiveLockExpireTimeout(123);
        TStorageConfig config(initial, MakeRdmaFeaturesConfig("initial"));
        const auto first = config.GetStorageConfigProto();

        // Ignore incoming RO, preserve explicit zero and clear absent RW.
        TStorageProto update;
        update.SetSchemeShardDir("/ignored");
        update.SetCleanupThreshold(0);
        config.SetRwStorageConfig(update);
        const auto second = config.GetStorageConfigProto();
        UNIT_ASSERT_VALUES_EQUAL("/initial", second->GetSchemeShardDir());
        UNIT_ASSERT(second->HasCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(0, second->GetCleanupThreshold());
        UNIT_ASSERT(!second->HasHiveLockExpireTimeout());
        UNIT_ASSERT_VALUES_EQUAL(100, first->GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(123, first->GetHiveLockExpireTimeout());

        // Reuse the Storage proto when only Features change.
        config.SetFeaturesConfig(MakeRdmaFeaturesConfig("updated"));
        UNIT_ASSERT_EQUAL(second, config.GetStorageConfigProto());
        const auto consistent = config.GetConsistentConfig();
        UNIT_ASSERT_VALUES_EQUAL(0, consistent->GetCleanupThreshold());
        UNIT_ASSERT(consistent->IsUseRdmaFeatureEnabled({}, {}, "updated"));
        UNIT_ASSERT_EQUAL(second, consistent->GetStorageConfigProto());

        // Check that later input changes do not affect the configuration.
        update.SetCleanupThreshold(300);
        UNIT_ASSERT_VALUES_EQUAL(0, config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(0, second->GetCleanupThreshold());
    }

    // Verify that a consistent configuration remains usable after its source
    // TStorageConfig is destroyed. Check that releasing the last shared pointer
    // destroys the consistent configuration (no self-reference).
    Y_UNIT_TEST(ShouldReleaseConsistentConfigWithItsLastOwner)
    {
        TStorageConfigPtr retained;
        std::weak_ptr<const TStorageConfig> weak;

        // Keep a consistent configuration after destroying its live source.
        {
            TStorageProto proto;
            proto.SetCleanupThreshold(100);
            TStorageConfig config(proto, nullptr);
            retained = config.GetConsistentConfig();
            weak = retained;
        }
        UNIT_ASSERT_VALUES_EQUAL(100, retained->GetCleanupThreshold());
        UNIT_ASSERT_EQUAL(retained, retained->GetConsistentConfig());

        // Release the last reference and check that the configuration is freed.
        retained.reset();
        UNIT_ASSERT(weak.expired());
    }

    // Check changed and unchanged ui32 defaults, including an explicit zero.
    Y_UNIT_TEST(ShouldUpdateDefaultsForUint32)
    {
        CheckUpdateDefaults<ui32>(
            "CleanupThreshold",
            &TStorageProto::SetCleanupThreshold,
            &TStorageConfig::GetCleanupThreshold,
            100,
            0,
            300);
    }

    // Check ui64 defaults above the range of ui32 without losing high bits.
    Y_UNIT_TEST(ShouldUpdateDefaultsForUint64)
    {
        CheckUpdateDefaults<ui64>(
            "TargetCompactionBytesPerOp",
            &TStorageProto::SetTargetCompactionBytesPerOp,
            &TStorageConfig::GetTargetCompactionBytesPerOp,
            1ULL << 33,
            (1ULL << 33) + 1,
            1LL << 34);
    }

    // Check that a changed bool clears an override equal to the new baseline.
    Y_UNIT_TEST(ShouldUpdateDefaultsForBool)
    {
        CheckUpdateDefaults<bool>(
            "HiveProxyFallbackMode",
            &TStorageProto::SetHiveProxyFallbackMode,
            &TStorageConfig::GetHiveProxyFallbackMode,
            true,
            false,
            0);
    }

    // Check duration defaults with millisecond precision and explicit zero.
    Y_UNIT_TEST(ShouldUpdateDefaultsForDuration)
    {
        CheckUpdateDefaults<TDuration>(
            "HiveLockExpireTimeout",
            [](auto& proto, TDuration value)
            {
                proto.SetHiveLockExpireTimeout(value.MilliSeconds());
            },
            &TStorageConfig::GetHiveLockExpireTimeout,
            TDuration::MilliSeconds(4321),
            TDuration::Zero(),
            7654);
    }

    // Check enum defaults without treating an operator value as the baseline.
    Y_UNIT_TEST(ShouldUpdateDefaultsForEnum)
    {
        CheckUpdateDefaults<NProto::EVolumePreemptionType>(
            "VolumePreemptionType",
            &TStorageProto::SetVolumePreemptionType,
            &TStorageConfig::GetVolumePreemptionType,
            NProto::PREEMPTION_NONE,
            NProto::PREEMPTION_MOVE_MOST_HEAVY,
            NProto::PREEMPTION_MOVE_LEAST_HEAVY);
    }

    // Ignore invalid enum overrides while preserving raw values and presence.
    Y_UNIT_TEST(ShouldIgnoreInvalidEnumOverrides)
    {
        for (const bool hasRawValue: {false, true}) {
            // Exercise both an explicit raw value and the compiled fallback.
            TStorageProto proto;
            if (hasRawValue) {
                proto.SetSSDCompactionType(NProto::CT_LOAD);
            }
            auto controls = std::make_shared<TStorageConfigControls>(proto);
            const TStorageConfig config(proto, nullptr, controls);
            NKikimr::TControlBoard board;
            controls->Register(board);
            const auto fallback =
                hasRawValue ? NProto::CT_LOAD : NProto::CT_DEFAULT;
            TAtomic previous = 0;

            // Reject unknown enum numbers before any narrowing conversion.
            for (const i64 value:
                 {
                     i64{-1},
                     i64{2},
                     i64{std::numeric_limits<int>::min()} - 1,
                     i64{std::numeric_limits<int>::max()} + 1,
                     (i64{1} << 32) + 1,
                     std::numeric_limits<i64>::min(),
                     std::numeric_limits<i64>::max(),
                 })
            {
                board.SetValue("BlockStore_SSDCompactionType", value, previous);
                const auto info =
                    controls->GetOverrideInfo("SSDCompactionType");
                UNIT_ASSERT(info);
                UNIT_ASSERT_VALUES_EQUAL(value, info->Value);
                UNIT_ASSERT(!info->IsValid);
                UNIT_ASSERT_EQUAL(fallback, config.GetSSDCompactionType());
                const auto effective = config.GetEffectiveStorageConfigProto();
                UNIT_ASSERT_EQUAL(
                    hasRawValue,
                    effective.HasSSDCompactionType());
                UNIT_ASSERT_EQUAL(
                    proto.GetSSDCompactionType(),
                    effective.GetSSDCompactionType());
            }

            // Apply a valid override and recover the fallback after a reset.
            const auto valid =
                hasRawValue ? NProto::CT_DEFAULT : NProto::CT_LOAD;
            board.SetValue("BlockStore_SSDCompactionType", valid, previous);
            const auto info = controls->GetOverrideInfo("SSDCompactionType");
            UNIT_ASSERT(info && info->IsValid);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i64>(valid), info->Value);
            UNIT_ASSERT_EQUAL(valid, config.GetSSDCompactionType());
            UNIT_ASSERT_EQUAL(
                valid,
                config.GetEffectiveStorageConfigProto().GetSSDCompactionType());
            board.RestoreDefault("BlockStore_SSDCompactionType");
            UNIT_ASSERT(!controls->GetOverrideInfo("SSDCompactionType"));
            UNIT_ASSERT_EQUAL(fallback, config.GetSSDCompactionType());
        }
    }

    // Check selective override reset for raw double defaults, including
    // fractional changes, saturation, NaN and compiled fallback.
    Y_UNIT_TEST(ShouldUpdateDefaultsForDouble)
    {
        // Reset the override when only the fractional part changes.
        CheckUpdateDefaults<double>(
            "NonReplicatedAgentTimeoutGrowthFactor",
            &TStorageProto::SetNonReplicatedAgentTimeoutGrowthFactor,
            &TStorageConfig::GetNonReplicatedAgentTimeoutGrowthFactor,
            2.5,
            2.9,
            10);

        // Check negative values that share the same integer ICB default.
        CheckUpdateDefaults<double>(
            "NonReplicatedAgentTimeoutGrowthFactor",
            &TStorageProto::SetNonReplicatedAgentTimeoutGrowthFactor,
            &TStorageConfig::GetNonReplicatedAgentTimeoutGrowthFactor,
            -2.5,
            -2.9,
            -10);

        // Check the same fractional change with another double field.
        CheckUpdateDefaults<double>(
            "DiskRegistryInitialAgentRejectionThreshold",
            &TStorageProto::SetDiskRegistryInitialAgentRejectionThreshold,
            &TStorageConfig::GetDiskRegistryInitialAgentRejectionThreshold,
            50.5,
            50.9,
            80);

        // Reset overrides on removal even if the ICB default stays the same.
        CheckUpdateDefaults<double>(
            "NonReplicatedAgentTimeoutGrowthFactor",
            &TStorageProto::SetNonReplicatedAgentTimeoutGrowthFactor,
            &TStorageConfig::GetNonReplicatedAgentTimeoutGrowthFactor,
            2.5,
            std::nullopt,
            10);
        CheckUpdateDefaults<double>(
            "DiskRegistryInitialAgentRejectionThreshold",
            &TStorageProto::SetDiskRegistryInitialAgentRejectionThreshold,
            &TStorageConfig::GetDiskRegistryInitialAgentRejectionThreshold,
            50.5,
            std::nullopt,
            80);

        // Start with an absent field and override its compiled default.
        constexpr TStringBuf name = "NonReplicatedAgentTimeoutGrowthFactor";
        auto controls = std::make_shared<TStorageConfigControls>();
        NKikimr::TControlBoard board;
        controls->Register(board);
        const TStorageConfig defaults({}, nullptr);
        TAtomic previousValue = {};
        board.SetValue(
            "BlockStore_NonReplicatedAgentTimeoutGrowthFactor",
            10,
            previousValue);

        // Preserve the override when the same default becomes explicit.
        NProto::TStorageServiceConfig proto;
        proto.SetNonReplicatedAgentTimeoutGrowthFactor(
            defaults.GetNonReplicatedAgentTimeoutGrowthFactor());
        controls->UpdateDefaults(proto);
        AssertOverrideValue(*controls, name, 10);

        // Preserve it when removal returns to the same compiled fallback.
        controls->UpdateDefaults({});
        AssertOverrideValue(*controls, name, 10);

        // Preserve an override on repeated NaN defaults, including a sign
        // change.
        proto.SetNonReplicatedAgentTimeoutGrowthFactor(
            std::numeric_limits<double>::quiet_NaN());
        controls->UpdateDefaults(proto);
        board.SetValue(
            "BlockStore_NonReplicatedAgentTimeoutGrowthFactor",
            10,
            previousValue);
        proto.SetNonReplicatedAgentTimeoutGrowthFactor(
            -std::numeric_limits<double>::quiet_NaN());
        controls->UpdateDefaults(proto);
        AssertOverrideValue(*controls, name, 10);

        // Reset overrides on NaN-to-zero and zero-to-NaN transitions even
        // though both defaults have the same integer representation.
        proto.SetNonReplicatedAgentTimeoutGrowthFactor(0);
        controls->UpdateDefaults(proto);
        UNIT_ASSERT(!controls->GetOverrideInfo(name));
        board.SetValue(
            "BlockStore_NonReplicatedAgentTimeoutGrowthFactor",
            10,
            previousValue);
        proto.SetNonReplicatedAgentTimeoutGrowthFactor(
            std::numeric_limits<double>::quiet_NaN());
        controls->UpdateDefaults(proto);
        UNIT_ASSERT(!controls->GetOverrideInfo(name));

        // Reset overrides for distinct raw values that saturate to one limit.
        CheckUpdateDefaults<double>(
            "NonReplicatedAgentTimeoutGrowthFactor",
            &TStorageProto::SetNonReplicatedAgentTimeoutGrowthFactor,
            &TStorageConfig::GetNonReplicatedAgentTimeoutGrowthFactor,
            1e100,
            2e100,
            10);
        CheckUpdateDefaults<double>(
            "DiskRegistryInitialAgentRejectionThreshold",
            &TStorageProto::SetDiskRegistryInitialAgentRejectionThreshold,
            &TStorageConfig::GetDiskRegistryInitialAgentRejectionThreshold,
            -1e100,
            -2e100,
            -10);
    }

    // Check saturated native defaults and raw getters for both double fields
    // on construction and update, including operator writes and Restore.
    Y_UNIT_TEST(ShouldSaturateDoubleControls)
    {
        // Cover integer boundaries, adjacent doubles, infinities and NaN.
        const auto min = Min<TAtomicBase>();
        const auto max = Max<TAtomicBase>();
        const double infinity = std::numeric_limits<double>::infinity();
        const double upper =
            std::ldexp(1.0, std::numeric_limits<TAtomicBase>::digits);
        const double belowUpper = std::nextafter(upper, 0.0);
        const double aboveLower = std::nextafter(-upper, 0.0);
        const std::pair<double, TAtomicBase> cases[] = {
            {2.9, 2},
            {-2.9, -2},
            {0.0, 0},
            {-0.0, 0},
            {1e100, max},
            {-1e100, min},
            {std::numeric_limits<double>::max(), max},
            {std::numeric_limits<double>::lowest(), min},
            {infinity, max},
            {-infinity, min},
            {std::numeric_limits<double>::quiet_NaN(), 0},
            {upper, max},
            {belowUpper, static_cast<TAtomicBase>(belowUpper)},
            {std::nextafter(upper, infinity), max},
            {-upper, min},
            {aboveLower, static_cast<TAtomicBase>(aboveLower)},
            {std::nextafter(-upper, -infinity), min},
        };

        // Exercise each entry point with fresh controls and an independent
        // board.
        const auto checkField =
            [&](const TString& name, auto setter, auto getter)
        {
            for (const auto& [rawValue, nativeDefault]: cases) {
                for (const bool initializeFromProto: {true, false}) {
                    TStorageProto proto;
                    std::invoke(setter, proto, rawValue);
                    auto controls = std::make_shared<TStorageConfigControls>(
                        initializeFromProto ? proto : TStorageProto());
                    NKikimr::TControlBoard board;
                    controls->Register(board);
                    const TString controlName = "BlockStore_" + name;
                    NKikimr::TControlWrapper control;
                    UNIT_ASSERT(
                        !board.RegisterSharedControl(control, controlName));
                    if (!initializeFromProto) {
                        controls->UpdateDefaults(proto);
                    }
                    const TStorageConfig config(proto, nullptr, controls);

                    // Expose the integer representation while retaining the raw
                    // double, including NaN and the sign of zero.
                    UNIT_ASSERT_VALUES_EQUAL(
                        nativeDefault,
                        control.GetDefault());
                    UNIT_ASSERT_VALUES_EQUAL(
                        nativeDefault,
                        static_cast<TAtomicBase>(control));
                    UNIT_ASSERT(!controls->GetOverrideInfo(name));
                    const double actual = (config.*getter)();
                    if (std::isnan(rawValue)) {
                        UNIT_ASSERT(std::isnan(actual));
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(rawValue, actual);
                        UNIT_ASSERT_VALUES_EQUAL(
                            std::signbit(rawValue),
                            std::signbit(actual));
                    }

                    // Preserve an operator override on the same raw default.
                    TAtomic previousValue = {};
                    board.SetValue(controlName, 123, previousValue);
                    controls->UpdateDefaults(proto);
                    UNIT_ASSERT_VALUES_EQUAL(123, (config.*getter)());

                    // Restore the native default and resume reading raw double.
                    board.RestoreDefault(controlName);
                    UNIT_ASSERT_VALUES_EQUAL(
                        nativeDefault,
                        control.GetDefault());
                    UNIT_ASSERT_VALUES_EQUAL(
                        nativeDefault,
                        static_cast<TAtomicBase>(control));
                    UNIT_ASSERT(!controls->GetOverrideInfo(name));
                    if (std::isnan(rawValue)) {
                        UNIT_ASSERT(std::isnan((config.*getter)()));
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(rawValue, (config.*getter)());
                    }
                }
            }
        };
        checkField(
            "NonReplicatedAgentTimeoutGrowthFactor",
            &TStorageProto::SetNonReplicatedAgentTimeoutGrowthFactor,
            &TStorageConfig::GetNonReplicatedAgentTimeoutGrowthFactor);
        checkField(
            "DiskRegistryInitialAgentRejectionThreshold",
            &TStorageProto::SetDiskRegistryInitialAgentRejectionThreshold,
            &TStorageConfig::GetDiskRegistryInitialAgentRejectionThreshold);
    }

    // Check that shared controls expose compiled defaults on the native board
    // and treat an explicit equal-to-default value as no override.
    Y_UNIT_TEST(ShouldUseCompiledDefaultsForSharedControls)
    {
        // Observe the registered control through another wrapper on the board.
        auto controls = std::make_shared<TStorageConfigControls>();
        NKikimr::TControlBoard controlBoard;
        controls->Register(controlBoard);
        NKikimr::TControlWrapper control;
        UNIT_ASSERT(!controlBoard.RegisterSharedControl(
            control,
            "BlockStore_CleanupThreshold"));
        const TStorageConfig defaultConfig({}, nullptr);
        const auto defaultValue = defaultConfig.GetCleanupThreshold();
        UNIT_ASSERT_VALUES_EQUAL(defaultValue, control.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(defaultValue, static_cast<i64>(control));

        // Keep a distinct raw value to expose the equal-to-default limitation.
        NProto::TStorageServiceConfig proto;
        proto.SetCleanupThreshold(defaultValue + 1);
        const TStorageConfig config(proto, nullptr, controls);
        TAtomic previousValue = {};
        controlBoard.SetValue(
            "BlockStore_CleanupThreshold",
            defaultValue,
            previousValue);
        UNIT_ASSERT(!controls->GetOverrideInfo("CleanupThreshold"));
        UNIT_ASSERT_VALUES_EQUAL(
            defaultValue + 1,
            config.GetCleanupThreshold());
    }

    // Check native defaults, explicit zero and false, compiled fallback, and
    // Restore while retaining a snapshot with its own raw values.
    Y_UNIT_TEST(ShouldUpdateDefaultsWithoutChangingRetainedProto)
    {
        // Initialize the shared controls from a startup configuration.
        auto controls = std::make_shared<TStorageConfigControls>();
        NProto::TStorageServiceConfig proto;
        proto.SetCleanupThreshold(100);
        proto.SetHiveLockExpireTimeout(4321);
        proto.SetHiveProxyFallbackMode(true);
        controls->UpdateDefaults(proto);
        const TStorageConfig retained(proto, nullptr, controls);
        NKikimr::TControlBoard board;
        controls->Register(board);
        NKikimr::TControlWrapper threshold;
        NKikimr::TControlWrapper timeout;
        NKikimr::TControlWrapper fallbackMode;
        UNIT_ASSERT(!board.RegisterSharedControl(
            threshold,
            "BlockStore_CleanupThreshold"));
        UNIT_ASSERT(!board.RegisterSharedControl(
            timeout,
            "BlockStore_HiveLockExpireTimeout"));
        UNIT_ASSERT(!board.RegisterSharedControl(
            fallbackMode,
            "BlockStore_HiveProxyFallbackMode"));
        UNIT_ASSERT_VALUES_EQUAL(100, threshold.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(4321, timeout.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(1, fallbackMode.GetDefault());

        // Update Default even when the operator already selected the new base.
        TAtomic previousValue = {};
        board.SetValue("BlockStore_CleanupThreshold", 200, previousValue);
        proto.SetCleanupThreshold(200);
        controls->UpdateDefaults(proto);
        UNIT_ASSERT_VALUES_EQUAL(200, threshold.GetDefault());
        UNIT_ASSERT(!controls->GetOverrideInfo("CleanupThreshold"));
        UNIT_ASSERT_VALUES_EQUAL(100, retained.GetCleanupThreshold());

        // Preserve an override on an unchanged base, then restore only Value.
        board.SetValue("BlockStore_CleanupThreshold", 300, previousValue);
        controls->UpdateDefaults(proto);
        UNIT_ASSERT_VALUES_EQUAL(300, retained.GetCleanupThreshold());
        board.RestoreDefault("BlockStore_CleanupThreshold");
        UNIT_ASSERT_VALUES_EQUAL(200, threshold.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(200, static_cast<i64>(threshold));
        UNIT_ASSERT_VALUES_EQUAL(100, retained.GetCleanupThreshold());

        // Honor explicit zero and false instead of compiled defaults.
        proto.SetCleanupThreshold(0);
        proto.SetHiveLockExpireTimeout(0);
        proto.SetHiveProxyFallbackMode(false);
        controls->UpdateDefaults(proto);
        UNIT_ASSERT_VALUES_EQUAL(0, threshold.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(0, timeout.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(0, fallbackMode.GetDefault());

        // Recover compiled defaults when the raw configuration omits fields.
        controls->UpdateDefaults({});
        const TStorageConfig defaults({}, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetCleanupThreshold(),
            threshold.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetHiveLockExpireTimeout().MilliSeconds(),
            timeout.GetDefault());
        UNIT_ASSERT_VALUES_EQUAL(100, retained.GetCleanupThreshold());
    }

    Y_UNIT_TEST(ShouldUpdateHiveProxyFallbackModeViaImmediateControlBoard)
    {
        auto config = std::make_shared<TStorageConfig>(
            NProto::TStorageServiceConfig{},
            std::make_shared<NFeatures::TFeaturesConfig>());
        NKikimr::TControlBoard controlBoard;
        config->GetControls()->Register(controlBoard);

        UNIT_ASSERT(!config->GetHiveProxyFallbackMode());

        TAtomic previousValue = {};
        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_HiveProxyFallbackMode",
            1,
            previousValue));
        UNIT_ASSERT_VALUES_EQUAL(0, AtomicGet(previousValue));
        UNIT_ASSERT(config->GetHiveProxyFallbackMode());
    }

    // Verify that shared ICB overrides affect all configurations and resetting
    // them exposes each configuration's own raw values.
    Y_UNIT_TEST(ShouldShareIcbOverridesAndReadOwnRawValuesAfterReset)
    {
        const TStorageConfig defaults({}, nullptr);

        for (const bool useExplicitControls: {false, true}) {
            // Register supplied controls before construction, or reuse controls
            // created from the first configuration's initial values.
            TStorageProto firstProto;
            firstProto.SetCleanupThreshold(100);

            NKikimr::TControlBoard board;

            auto controls = useExplicitControls
                                ? std::make_shared<TStorageConfigControls>()
                                : nullptr;

            if (controls) {
                controls->Register(board);
                controls->Register(board);
            }
            const TStorageConfig first =
                useExplicitControls
                    ? TStorageConfig(firstProto, nullptr, controls)
                    : TStorageConfig(firstProto, nullptr);
            controls = first.GetControls();

            TStorageProto secondProto;
            secondProto.SetCleanupThreshold(200);

            const TStorageConfig second(secondProto, nullptr, controls);

            TStorageProto thirdProto;
            thirdProto.SetCleanupThreshold(300);

            const TStorageConfig third(thirdProto, nullptr, controls);

            UNIT_ASSERT(second.GetControls() == controls);
            UNIT_ASSERT(third.GetControls() == controls);

            UNIT_ASSERT(!controls->GetOverrideInfo("CleanupThreshold"));

            UNIT_ASSERT_VALUES_EQUAL(100, first.GetCleanupThreshold());
            UNIT_ASSERT_VALUES_EQUAL(200, second.GetCleanupThreshold());
            UNIT_ASSERT_VALUES_EQUAL(300, third.GetCleanupThreshold());

            // Keep registration idempotent and apply an override equal to one
            // instance's raw value while the other two raw values differ.
            controls->Register(board);
            second.GetControls()->Register(board);
            third.GetControls()->Register(board);

            TAtomic previousValue = {};
            UNIT_ASSERT(!board.SetValue(
                "BlockStore_CleanupThreshold",
                200,
                previousValue));

            UNIT_ASSERT_VALUES_EQUAL(
                useExplicitControls ? defaults.GetCleanupThreshold() : 100,
                AtomicGet(previousValue));
            AssertOverrideValue(*controls, "CleanupThreshold", 200);

            for (const auto* config: {&first, &second, &third}) {
                UNIT_ASSERT_VALUES_EQUAL(200, config->GetCleanupThreshold());
            }

            // Read the unchanged per-instance raw values after the shared
            // reset.
            board.RestoreDefault("BlockStore_CleanupThreshold");

            UNIT_ASSERT(!controls->GetOverrideInfo("CleanupThreshold"));

            UNIT_ASSERT_VALUES_EQUAL(100, first.GetCleanupThreshold());
            UNIT_ASSERT_VALUES_EQUAL(200, second.GetCleanupThreshold());
            UNIT_ASSERT_VALUES_EQUAL(300, third.GetCleanupThreshold());
        }
    }

    // Check that concurrent registration of the same controls is idempotent.
    Y_UNIT_TEST(ShouldRegisterSharedControlsConcurrently)
    {
        auto controls = std::make_shared<TStorageConfigControls>();
        NKikimr::TControlBoard controlBoard;

        constexpr int ThreadCount = 4;
        std::latch start{ThreadCount + 1};
        TVector<std::thread> threads;
        for (int i = 0; i != ThreadCount; ++i) {
            threads.emplace_back(
                [&]
                {
                    start.arrive_and_wait();
                    controls->Register(controlBoard);
                });
        }

        start.arrive_and_wait();
        for (auto& thread: threads) {
            thread.join();
        }

        TAtomic previousValue = {};
        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_CleanupThreshold",
            100,
            previousValue));

        AssertOverrideValue(*controls, "CleanupThreshold", 100);
    }

    // Verify that both copying constructors retain Features and ICB controls
    // after the original configuration and external configuration owners are
    // gone.
    Y_UNIT_TEST(ShouldKeepFeaturesAndControlsAfterOriginalConfigDestruction)
    {
        for (const bool useExplicitControls: {false, true}) {
            for (const bool useReplacementProto: {false, true}) {
                const TString caseName =
                    TString(
                        useReplacementProto ? "(other, proto)" : "(other)") +
                    (useExplicitControls ? ", supplied ICB"
                                         : ", automatic ICB");

                NKikimr::TControlBoard board;
                TStorageConfigMutablePtr copiedConfig;
                const ui32 expectedRawValue = useReplacementProto ? 150 : 100;

                // Construct a copy under an active override, with every owner
                // except the copy confined to this scope.
                {
                    TStorageProto initialProto;
                    initialProto.SetCleanupThreshold(100);
                    initialProto.SetVolumePreemptionType(
                        NProto::PREEMPTION_NONE);

                    auto controls =
                        useExplicitControls
                            ? std::make_shared<TStorageConfigControls>()
                            : nullptr;

                    TStorageConfig originalConfig =
                        useExplicitControls
                            ? TStorageConfig(
                                  initialProto,
                                  MakeRdmaFeaturesConfig("initial"),
                                  std::move(controls))
                            : TStorageConfig(
                                  initialProto,
                                  MakeRdmaFeaturesConfig("initial"));
                    originalConfig.GetControls()->Register(board);

                    TAtomic previousValue = {};
                    UNIT_ASSERT(!board.SetValue(
                        "BlockStore_CleanupThreshold",
                        200,
                        previousValue));

                    if (useReplacementProto) {
                        auto replacementProto = initialProto;
                        replacementProto.SetCleanupThreshold(
                            expectedRawValue);
                        copiedConfig = std::make_shared<TStorageConfig>(
                            originalConfig,
                            std::move(replacementProto));
                    } else {
                        copiedConfig =
                            std::make_shared<TStorageConfig>(originalConfig);
                    }
                    UNIT_ASSERT_C(
                        copiedConfig->GetControls() ==
                            originalConfig.GetControls(),
                        caseName);
                    UNIT_ASSERT_VALUES_EQUAL_C(
                        200,
                        copiedConfig->GetCleanupThreshold(),
                        caseName);

                    UNIT_ASSERT_VALUES_EQUAL_C(
                        expectedRawValue,
                        copiedConfig->GetRwStorageConfigProto()
                            ->GetCleanupThreshold(),
                        caseName);

                    UNIT_ASSERT(
                        copiedConfig->GetVolumePreemptionType() ==
                        NProto::PREEMPTION_NONE);
                }

                // Observe a later ICB write through either kind of surviving
                // copy, without an external owner keeping its controls alive.
                TAtomic previousValue = {};
                UNIT_ASSERT(!board.SetValue(
                    "BlockStore_CleanupThreshold",
                    300,
                    previousValue));

                UNIT_ASSERT_VALUES_EQUAL(200, AtomicGet(previousValue));
                UNIT_ASSERT_VALUES_EQUAL_C(
                    300,
                    copiedConfig->GetCleanupThreshold(),
                    caseName);

                UNIT_ASSERT_C(
                    copiedConfig->IsUseRdmaFeatureEnabled({}, {}, "initial"),
                    caseName);

                // Replace retained Features, then reset ICB so getters read the
                // copy's raw value, which differs for the two constructors.
                copiedConfig->SetFeaturesConfig(
                    MakeRdmaFeaturesConfig("updated"));

                UNIT_ASSERT(
                    copiedConfig->IsUseRdmaFeatureEnabled({}, {}, "updated"));
                UNIT_ASSERT(
                    !copiedConfig->IsUseRdmaFeatureEnabled({}, {}, "initial"));
                board.RestoreDefault("BlockStore_CleanupThreshold");

                UNIT_ASSERT_VALUES_EQUAL_C(
                    expectedRawValue,
                    copiedConfig->GetCleanupThreshold(),
                    caseName);
            }
        }
    }

    // Verify that explicit ICB default updates use the current RW proto and
    // compiled defaults for absent fields, while RW replacement alone does not.
    Y_UNIT_TEST(ShouldUpdateIcbDefaultsFromCurrentRwProto)
    {
        // Observe native defaults while two configurations share the controls.
        TStorageProto initialProto;
        initialProto.SetSchemeShardDir("/initial");
        initialProto.SetCleanupThreshold(100);

        TStorageConfig config(initialProto, nullptr);

        const TStorageConfig copiedConfig(config);

        const TStorageConfig defaults({}, nullptr);

        NKikimr::TControlBoard board;
        config.GetControls()->Register(board);

        NKikimr::TControlWrapper threshold;
        UNIT_ASSERT(!board.RegisterSharedControl(
            threshold,
            "BlockStore_CleanupThreshold"));

        TAtomic previousValue = {};
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_CleanupThreshold",
            300,
            previousValue));

        // Replace RW data without changing the existing ICB default or
        // override.
        TStorageProto updatedRwProto;
        updatedRwProto.SetSchemeShardDir("/updated-rw");
        updatedRwProto.SetCleanupThreshold(200);

        config.SetRwStorageConfig(std::move(updatedRwProto));

        UNIT_ASSERT_VALUES_EQUAL(100, threshold.GetDefault());

        AssertOverrideValue(*config.GetControls(), "CleanupThreshold", 300);
        UNIT_ASSERT_VALUES_EQUAL(300, config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(300, copiedConfig.GetCleanupThreshold());

        // Update the shared default from RW while preserving RO and copied raw
        // values; using the construction-time RO proto would yield 100 instead.
        config.UpdateControlsDefaults();

        UNIT_ASSERT_VALUES_EQUAL(200, threshold.GetDefault());

        UNIT_ASSERT(
            !config.GetControls()->GetOverrideInfo("CleanupThreshold"));

        UNIT_ASSERT_VALUES_EQUAL(200, config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(100, copiedConfig.GetCleanupThreshold());

        UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());

        // Remove the RW field and recover its compiled ICB default explicitly.
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_CleanupThreshold",
            400,
            previousValue));

        config.SetRwStorageConfig({});

        UNIT_ASSERT_VALUES_EQUAL(200, threshold.GetDefault());

        AssertOverrideValue(*config.GetControls(), "CleanupThreshold", 400);

        config.UpdateControlsDefaults();

        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetCleanupThreshold(),
            threshold.GetDefault());

        UNIT_ASSERT(
            !config.GetControls()->GetOverrideInfo("CleanupThreshold"));

        UNIT_ASSERT_VALUES_EQUAL(
            defaults.GetCleanupThreshold(),
            config.GetCleanupThreshold());
        UNIT_ASSERT_VALUES_EQUAL(100, copiedConfig.GetCleanupThreshold());
    }

    // Check that patches use current RW values and construction-time RO values.
    Y_UNIT_TEST(ShouldOverrideConfigFields)
    {
        // Start with distinct RO and RW fields.
        NProto::TStorageServiceConfig globalConfigProto;
        globalConfigProto.SetSchemeShardDir("/initial");
        globalConfigProto.SetMaxMigrationBandwidth(100);
        globalConfigProto.SetMaxMigrationIoDepth(4);

        auto globalConfig = std::make_shared<TStorageConfig>(
            globalConfigProto,
            std::make_shared<NFeatures::TFeaturesConfig>());

        // Ignore an incoming RO change while accepting the new RW value.
        auto updatedRwProto = globalConfigProto;
        updatedRwProto.SetSchemeShardDir("/ignored");
        updatedRwProto.SetMaxMigrationIoDepth(8);
        globalConfig->SetRwStorageConfig(updatedRwProto);

        // Override one RW field without changing the other current values.
        NProto::TStorageServiceConfig patch;
        patch.SetMaxMigrationBandwidth(400);
        auto config = TStorageConfig::Merge(globalConfig, patch);
        UNIT_ASSERT_UNEQUAL(config, globalConfig);

        UNIT_ASSERT_VALUES_EQUAL(
            patch.GetMaxMigrationBandwidth(),
            config->GetMaxMigrationBandwidth());

        UNIT_ASSERT_VALUES_EQUAL(
            updatedRwProto.GetMaxMigrationIoDepth(),
            config->GetMaxMigrationIoDepth());

        UNIT_ASSERT_VALUES_EQUAL("/initial", config->GetSchemeShardDir());
    }

    Y_UNIT_TEST(ShouldIgnoreEmptyPatch)
    {
        NProto::TStorageServiceConfig globalConfigProto;
        globalConfigProto.SetMaxMigrationBandwidth(100);

        NProto::TStorageServiceConfig patch;

        auto globalConfig = std::make_shared<TStorageConfig>(
            globalConfigProto,
            std::make_shared<NFeatures::TFeaturesConfig>());

        auto config = TStorageConfig::Merge(globalConfig, patch);
        UNIT_ASSERT_EQUAL(globalConfig, config);

        UNIT_ASSERT_VALUES_EQUAL(
            globalConfigProto.GetMaxMigrationBandwidth(),
            config->GetMaxMigrationBandwidth());

        UNIT_ASSERT_VALUES_EQUAL("/Root", config->GetSchemeShardDir());
    }

    // Verify that effective proto copies contain current ICB overrides over RW
    // fields without modifying stored RO/RW protos or adding compiled defaults.
    Y_UNIT_TEST(ShouldReturnCurrentProtoWithIcbOverridesApplied)
    {
        // Keep different RO fields and raw RW values in the two stored protos.
        TStorageProto initialProto;
        initialProto.SetSchemeShardDir("/initial");
        initialProto.SetMaxMigrationBandwidth(100);
        initialProto.SetMaxMigrationIoDepth(4);

        TStorageConfig config(initialProto, nullptr);

        auto updatedRwProto = initialProto;
        updatedRwProto.SetSchemeShardDir("/updated-rw");
        updatedRwProto.SetMaxMigrationIoDepth(1);
        updatedRwProto.SetExpectedDiskAgentSize(100);

        config.SetRwStorageConfig(std::move(updatedRwProto));

        const auto roProto = *config.GetRoStorageConfigProto();

        const auto rwProto = *config.GetRwStorageConfigProto();

        NKikimr::TControlBoard board;
        config.GetControls()->Register(board);

        // Override two present fields and one absent duration field.
        TAtomic previousValue = {};
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_MaxMigrationBandwidth",
            400,
            previousValue));

        UNIT_ASSERT_VALUES_EQUAL(100, AtomicGet(previousValue));
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_MaxMigrationIoDepth",
            8,
            previousValue));

        UNIT_ASSERT_VALUES_EQUAL(4, AtomicGet(previousValue));
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_HiveLockExpireTimeout",
            1234,
            previousValue));

        const auto effectiveProto = config.GetEffectiveStorageConfigProto();

        // Keep effective RO fields consistent with the RO getters.
        UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());
        UNIT_ASSERT_VALUES_EQUAL(
            "/initial",
            effectiveProto.GetSchemeShardDir());

        UNIT_ASSERT_VALUES_EQUAL(
            400,
            effectiveProto.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(8, effectiveProto.GetMaxMigrationIoDepth());
        UNIT_ASSERT_VALUES_EQUAL(
            100,
            effectiveProto.GetExpectedDiskAgentSize());
        UNIT_ASSERT_VALUES_EQUAL(100, config.GetExpectedDiskAgentSize());

        UNIT_ASSERT(effectiveProto.HasHiveLockExpireTimeout());
        UNIT_ASSERT_VALUES_EQUAL(
            1234,
            effectiveProto.GetHiveLockExpireTimeout());

        UNIT_ASSERT(!effectiveProto.HasFlushThresholdHDD());

        UNIT_ASSERT_VALUES_EQUAL(
            roProto.SerializeAsString(),
            config.GetRoStorageConfigProto()->SerializeAsString());

        UNIT_ASSERT_VALUES_EQUAL(
            rwProto.SerializeAsString(),
            config.GetRwStorageConfigProto()->SerializeAsString());

        // Restore current raw values, including construction-time RO fields.
        board.RestoreDefaults();

        const auto restoredProto = config.GetEffectiveStorageConfigProto();
        UNIT_ASSERT_VALUES_EQUAL(100, restoredProto.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(1, restoredProto.GetMaxMigrationIoDepth());

        UNIT_ASSERT(!restoredProto.HasHiveLockExpireTimeout());

        auto expectedProto = initialProto;
        expectedProto.SetMaxMigrationIoDepth(1);
        expectedProto.SetExpectedDiskAgentSize(100);
        UNIT_ASSERT_VALUES_EQUAL(
            expectedProto.SerializeAsString(),
            restoredProto.SerializeAsString());
    }

    // Verify that ICB overrides take priority over both explicitly configured
    // RW fields and compiled defaults of absent RW fields.
    Y_UNIT_TEST(ShouldApplyIcbOverridesToProtoValuesAndCompiledDefaults)
    {
        // Read configured values and absent-field defaults before registration.
        TStorageProto proto;
        proto.SetMaxMigrationBandwidth(400);
        proto.SetDefaultTabletVersion(1);

        const TStorageConfig config(proto, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(400, config.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(1, config.GetMaxMigrationIoDepth());
        UNIT_ASSERT_VALUES_EQUAL(1, config.GetDefaultTabletVersion());

        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Minutes(1),
            config.GetNonReplicatedAgentDisconnectRecoveryInterval());

        UNIT_ASSERT_EQUAL(
            NCloud::NProto::AUTHORIZATION_IGNORE,
            config.GetAuthorizationMode());

        // Register without changing raw values and override both field sources.
        NKikimr::TControlBoard board;
        config.GetControls()->Register(board);

        UNIT_ASSERT_VALUES_EQUAL(400, config.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(1, config.GetDefaultTabletVersion());

        TAtomic previousValue = {};
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_MaxMigrationBandwidth",
            600,
            previousValue));

        UNIT_ASSERT_VALUES_EQUAL(400, AtomicGet(previousValue));

        UNIT_ASSERT(!board.SetValue(
            "BlockStore_MaxMigrationIoDepth",
            8,
            previousValue));

        UNIT_ASSERT_VALUES_EQUAL(1, AtomicGet(previousValue));

        UNIT_ASSERT_VALUES_EQUAL(600, config.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(8, config.GetMaxMigrationIoDepth());
        UNIT_ASSERT_VALUES_EQUAL(1, config.GetDefaultTabletVersion());
    }

    // Verify that ICB can override explicit zero and false proto values and
    // reset to them without losing their field presence.
    Y_UNIT_TEST(ShouldApplyIcbOverridesToExplicitZeroAndFalseValues)
    {
        // Retain explicit zero/false fields and an absent field with default 0.
        TStorageProto proto;
        proto.SetMaxMigrationBandwidth(0);
        proto.SetHiveProxyFallbackMode(false);
        proto.SetAuthorizationMode(NCloud::NProto::AUTHORIZATION_ACCEPT);

        const TStorageConfig config(proto, nullptr);

        NKikimr::TControlBoard board;
        config.GetControls()->Register(board);

        UNIT_ASSERT_VALUES_EQUAL(0, config.GetMaxMigrationBandwidth());

        UNIT_ASSERT_VALUES_EQUAL(0, config.GetDefaultTabletVersion());

        UNIT_ASSERT(!config.GetHiveProxyFallbackMode());

        UNIT_ASSERT_EQUAL(
            NCloud::NProto::AUTHORIZATION_ACCEPT,
            config.GetAuthorizationMode());

        // Override explicit raw values and the absent field's compiled default.
        TAtomic previousValue = {};
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_MaxMigrationBandwidth",
            100,
            previousValue));

        UNIT_ASSERT(!board.SetValue(
            "BlockStore_DefaultTabletVersion",
            1,
            previousValue));

        UNIT_ASSERT(!board.SetValue(
            "BlockStore_HiveProxyFallbackMode",
            1,
            previousValue));

        UNIT_ASSERT(
            !board.SetValue("BlockStore_AuthorizationMode", 2, previousValue));

        UNIT_ASSERT_VALUES_EQUAL(100, config.GetMaxMigrationBandwidth());

        UNIT_ASSERT_VALUES_EQUAL(1, config.GetDefaultTabletVersion());

        UNIT_ASSERT(config.GetHiveProxyFallbackMode());

        UNIT_ASSERT_EQUAL(
            NCloud::NProto::AUTHORIZATION_REQUIRE,
            config.GetAuthorizationMode());

        // Reset a native zero default by assigning zero, then reset the rest.
        UNIT_ASSERT(board.SetValue(
            "BlockStore_MaxMigrationBandwidth",
            0,
            previousValue));

        UNIT_ASSERT_VALUES_EQUAL(100, AtomicGet(previousValue));
        UNIT_ASSERT_VALUES_EQUAL(0, config.GetMaxMigrationBandwidth());

        board.RestoreDefaults();

        UNIT_ASSERT_VALUES_EQUAL(0, config.GetDefaultTabletVersion());

        UNIT_ASSERT(!config.GetHiveProxyFallbackMode());

        UNIT_ASSERT_EQUAL(
            NCloud::NProto::AUTHORIZATION_ACCEPT,
            config.GetAuthorizationMode());

        const auto rawProto = config.GetRwStorageConfigProto();

        UNIT_ASSERT(rawProto->HasMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(0, rawProto->GetMaxMigrationBandwidth());

        UNIT_ASSERT(rawProto->HasHiveProxyFallbackMode());
        UNIT_ASSERT(!rawProto->GetHiveProxyFallbackMode());

        UNIT_ASSERT(!rawProto->HasDefaultTabletVersion());
    }

    // Verify that zero numeric overrides and valid enum overrides take priority
    // over different raw values and disappear on reset.
    Y_UNIT_TEST(ShouldApplyZeroAndEnumIcbOverrides)
    {
        // Use nonzero numeric defaults and the compiled authorization default.
        TStorageProto proto;
        proto.SetMaxMigrationBandwidth(400);
        proto.SetDefaultTabletVersion(1);

        const TStorageConfig config(proto, nullptr);

        NKikimr::TControlBoard board;
        config.GetControls()->Register(board);

        // Keep zero as an active override when the native default is nonzero.
        TAtomic previousValue = {};
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_MaxMigrationBandwidth",
            0,
            previousValue));

        UNIT_ASSERT(!board.SetValue(
            "BlockStore_DefaultTabletVersion",
            0,
            previousValue));

        UNIT_ASSERT(
            !board.SetValue("BlockStore_AuthorizationMode", 2, previousValue));

        UNIT_ASSERT_VALUES_EQUAL(0, config.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(0, config.GetDefaultTabletVersion());

        UNIT_ASSERT_EQUAL(
            NCloud::NProto::AUTHORIZATION_REQUIRE,
            config.GetAuthorizationMode());

        // Resume raw values and compiled defaults after resetting the
        // overrides.
        board.RestoreDefaults();

        UNIT_ASSERT_VALUES_EQUAL(400, config.GetMaxMigrationBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(1, config.GetDefaultTabletVersion());

        UNIT_ASSERT_EQUAL(
            NCloud::NProto::AUTHORIZATION_IGNORE,
            config.GetAuthorizationMode());
    }

    // Verify that RO getters use present construction-time fields or compiled
    // defaults when the fields are absent.
    Y_UNIT_TEST(ShouldReadRoValuesFromProtoOrCompiledDefaults)
    {
        TStorageProto proto;
        proto.SetSchemeShardDir("foo");
        proto.SetServiceVersionInfo("bar");

        const TStorageConfig config(proto, nullptr);

        const TStorageConfig defaults({}, nullptr);

        UNIT_ASSERT_VALUES_EQUAL("foo", config.GetSchemeShardDir());
        UNIT_ASSERT_VALUES_EQUAL("bar", config.GetServiceVersionInfo());

        UNIT_ASSERT_VALUES_EQUAL("", config.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL("/Root", defaults.GetSchemeShardDir());
    }

    // Verify that named lookups preserve current raw RO/RW values and field
    // presence without applying ICB overrides.
    Y_UNIT_TEST(ShouldReadNamedRawValuesWithoutApplyingIcbOverrides)
    {
        using TStatus = TStorageConfig::TValueByName::ENameStatus;

        // Keep different construction-time RO values and current RW proto
        // fields.
        TStorageProto initialProto;
        initialProto.SetSchemeShardDir("/initial");
        initialProto.SetCleanupThreshold(100);

        TStorageConfig config(initialProto, nullptr);

        TStorageProto updatedRwProto;
        updatedRwProto.SetSchemeShardDir("/updated-rw");
        updatedRwProto.SetCleanupThreshold(200);
        updatedRwProto.SetMaxMigrationBandwidth(0);

        config.SetRwStorageConfig(std::move(updatedRwProto));

        NKikimr::TControlBoard board;
        config.GetControls()->Register(board);

        TAtomic previousValue = {};
        UNIT_ASSERT(!board.SetValue(
            "BlockStore_CleanupThreshold",
            300,
            previousValue));

        UNIT_ASSERT(!board.SetValue(
            "BlockStore_HiveLockExpireTimeout",
            1234,
            previousValue));

        // Read raw values and their presence rather than effective getter
        // values.
        const auto namedValue = config.GetValueByName("CleanupThreshold");

        UNIT_ASSERT_EQUAL(TStatus::FoundInProto, namedValue.Status);
        UNIT_ASSERT_VALUES_EQUAL("200", namedValue.Value);
        UNIT_ASSERT_VALUES_EQUAL(300, config.GetCleanupThreshold());

        const auto namedZero = config.GetValueByName("MaxMigrationBandwidth");

        UNIT_ASSERT_EQUAL(TStatus::FoundInProto, namedZero.Status);
        UNIT_ASSERT_VALUES_EQUAL("0", namedZero.Value);

        const auto namedRo = config.GetValueByName("SchemeShardDir");

        UNIT_ASSERT_EQUAL(TStatus::FoundInProto, namedRo.Status);
        UNIT_ASSERT_VALUES_EQUAL(R"("/initial")", namedRo.Value);
        UNIT_ASSERT_VALUES_EQUAL("/initial", config.GetSchemeShardDir());

        UNIT_ASSERT_EQUAL(
            TStatus::FoundInDefaults,
            config.GetValueByName("HiveLockExpireTimeout").Status);
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(1234),
            config.GetHiveLockExpireTimeout());

        UNIT_ASSERT_EQUAL(
            TStatus::NotFound,
            config.GetValueByName("UnknownSetting").Status);
    }

    Y_UNIT_TEST(ShouldOverrideDoublesViaImmediateControlBoard)
    {
        NProto::TStorageServiceConfig overriddenProto = []
        {
            NProto::TStorageServiceConfig proto;
            proto.SetNonReplicatedAgentTimeoutGrowthFactor(2.5);
            return proto;
        }();
        const auto overriddenConfig = std::make_shared<TStorageConfig>(
            std::move(overriddenProto),
            std::make_shared<NFeatures::TFeaturesConfig>());

        UNIT_ASSERT_VALUES_EQUAL(
            2.5,
            overriddenConfig->GetNonReplicatedAgentTimeoutGrowthFactor());
        UNIT_ASSERT_VALUES_EQUAL(
            50,
            overriddenConfig->GetDiskRegistryInitialAgentRejectionThreshold());

        NKikimr::TControlBoard controlBoard;
        overriddenConfig->GetControls()->Register(controlBoard);

        UNIT_ASSERT_VALUES_EQUAL(
            2.5,
            overriddenConfig->GetNonReplicatedAgentTimeoutGrowthFactor());
        UNIT_ASSERT_VALUES_EQUAL(
            50,
            overriddenConfig->GetDiskRegistryInitialAgentRejectionThreshold());

        TAtomic prevValue{};
        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_NonReplicatedAgentTimeoutGrowthFactor",
            123,
            prevValue));
        UNIT_ASSERT_VALUES_EQUAL(
            123,
            overriddenConfig->GetNonReplicatedAgentTimeoutGrowthFactor());

        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_DiskRegistryInitialAgentRejectionThreshold",
            456,
            prevValue));
        UNIT_ASSERT_VALUES_EQUAL(
            456,
            overriddenConfig->GetDiskRegistryInitialAgentRejectionThreshold());
    }

    Y_UNIT_TEST(ShouldOverrideNegativeValuesViaImmediateControlBoard)
    {
        NProto::TStorageServiceConfig overriddenProto = []
        {
            NProto::TStorageServiceConfig proto;
            proto.SetNonReplicatedAgentTimeoutGrowthFactor(-2.5);
            return proto;
        }();
        const auto overriddenConfig = std::make_shared<TStorageConfig>(
            std::move(overriddenProto),
            std::make_shared<NFeatures::TFeaturesConfig>());

        UNIT_ASSERT_VALUES_EQUAL(
            -2.5,
            overriddenConfig->GetNonReplicatedAgentTimeoutGrowthFactor());
        UNIT_ASSERT_VALUES_EQUAL(
            50,
            overriddenConfig->GetDiskRegistryInitialAgentRejectionThreshold());

        NKikimr::TControlBoard controlBoard;
        overriddenConfig->GetControls()->Register(controlBoard);

        UNIT_ASSERT_VALUES_EQUAL(
            -2.5,
            overriddenConfig->GetNonReplicatedAgentTimeoutGrowthFactor());
        UNIT_ASSERT_VALUES_EQUAL(
            50,
            overriddenConfig->GetDiskRegistryInitialAgentRejectionThreshold());

        TAtomic prevValue{};
        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_NonReplicatedAgentTimeoutGrowthFactor",
            -123,
            prevValue));
        UNIT_ASSERT_VALUES_EQUAL(
            -123,
            overriddenConfig->GetNonReplicatedAgentTimeoutGrowthFactor());

        UNIT_ASSERT(!controlBoard.SetValue(
            "BlockStore_DiskRegistryInitialAgentRejectionThreshold",
            -456,
            prevValue));
        UNIT_ASSERT_VALUES_EQUAL(
            -456,
            overriddenConfig->GetDiskRegistryInitialAgentRejectionThreshold());
    }

    Y_UNIT_TEST(ShouldAdaptNodeRegistrationParams)
    {
        NProto::TServerConfig serverConfig;
        serverConfig.SetNodeRegistrationMaxAttempts(10);
        serverConfig.SetNodeRegistrationErrorTimeout(20);
        serverConfig.SetVhostDiscardEnabled(true);

        NProto::TStorageServiceConfig storageConfigProto = []
        {
            NProto::TStorageServiceConfig proto;
            proto.SetNodeRegistrationMaxAttempts(30);
            proto.SetNodeRegistrationTimeout(40);
            return proto;
        }();

        AdaptNodeRegistrationParams("foobar", serverConfig, storageConfigProto);

        const auto storageConfig = std::make_shared<TStorageConfig>(
            std::move(storageConfigProto),
            std::make_shared<NFeatures::TFeaturesConfig>());

        UNIT_ASSERT_VALUES_EQUAL(
            30,
            storageConfig->GetNodeRegistrationMaxAttempts());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(20),
            storageConfig->GetNodeRegistrationErrorTimeout());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(40),
            storageConfig->GetNodeRegistrationTimeout());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            storageConfig->GetEnableVhostDiscardForNewVolumes());
        UNIT_ASSERT_VALUES_EQUAL(
            "root@builtin",
            storageConfig->GetNodeRegistrationToken());
        UNIT_ASSERT_VALUES_EQUAL("foobar", storageConfig->GetNodeType());
    }

    Y_UNIT_TEST(ShouldAdaptNodeRegistrationParamsWhileZeroOverridden)
    {
        NProto::TServerConfig serverConfig;
        serverConfig.SetNodeRegistrationMaxAttempts(10);

        NProto::TStorageServiceConfig storageConfigProto = []
        {
            NProto::TStorageServiceConfig proto;
            proto.SetNodeRegistrationMaxAttempts(0);
            return proto;
        }();

        AdaptNodeRegistrationParams("", serverConfig, storageConfigProto);

        const auto storageConfig = std::make_shared<TStorageConfig>(
            std::move(storageConfigProto),
            std::make_shared<NFeatures::TFeaturesConfig>());

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            storageConfig->GetNodeRegistrationMaxAttempts());
        UNIT_ASSERT_VALUES_EQUAL("", storageConfig->GetNodeType());
    }

    Y_UNIT_TEST(ShouldCalcLinkedDisksBandwidthWithoutConfig)
    {
        using EStorageMediaKind = NCloud::NProto::EStorageMediaKind;
        NProto::TStorageServiceConfig globalConfigProto;
        auto globalConfig = std::make_shared<TStorageConfig>(
            globalConfigProto,
            std::make_shared<NFeatures::TFeaturesConfig>());
        auto ssdToSsd = GetLinkedDiskFillBandwidth(
            *globalConfig,
            EStorageMediaKind::STORAGE_MEDIA_SSD,
            EStorageMediaKind::STORAGE_MEDIA_SSD);

        UNIT_ASSERT_VALUES_EQUAL(100, ssdToSsd.Bandwidth);
        UNIT_ASSERT_VALUES_EQUAL(1, ssdToSsd.IoDepth);
    }

    Y_UNIT_TEST(ShouldCalcLinkedDisksBandwidthWithDefault)
    {
        using EStorageMediaKind = NCloud::NProto::EStorageMediaKind;
        NProto::TStorageServiceConfig globalConfigProto;
        {
            NProto::TLinkedDiskFillBandwidth defaultBandwidth;
            defaultBandwidth.SetReadBandwidth(200);
            defaultBandwidth.SetReadIoDepth(2);
            defaultBandwidth.SetWriteBandwidth(300);
            defaultBandwidth.SetWriteIoDepth(3);
            globalConfigProto.MutableLinkedDiskFillBandwidth()->Add(
                std::move(defaultBandwidth));
        }

        auto globalConfig = std::make_shared<TStorageConfig>(
            globalConfigProto,
            std::make_shared<NFeatures::TFeaturesConfig>());

        auto ssdToSsd = GetLinkedDiskFillBandwidth(
            *globalConfig,
            EStorageMediaKind::STORAGE_MEDIA_SSD,
            EStorageMediaKind::STORAGE_MEDIA_SSD);
        UNIT_ASSERT_VALUES_EQUAL(200, ssdToSsd.Bandwidth);
        UNIT_ASSERT_VALUES_EQUAL(2, ssdToSsd.IoDepth);

        auto ssdToHdd = GetLinkedDiskFillBandwidth(
            *globalConfig,
            EStorageMediaKind::STORAGE_MEDIA_SSD,
            EStorageMediaKind::STORAGE_MEDIA_HDD);
        UNIT_ASSERT_VALUES_EQUAL(200, ssdToHdd.Bandwidth);
        UNIT_ASSERT_VALUES_EQUAL(2, ssdToHdd.IoDepth);
    }

    Y_UNIT_TEST(ShouldCalcLinkedDisksBandwidth)
    {
        using EStorageMediaKind = NCloud::NProto::EStorageMediaKind;
        NProto::TStorageServiceConfig globalConfigProto;
        {
            NProto::TLinkedDiskFillBandwidth defaultBandwidth;
            defaultBandwidth.SetReadBandwidth(150);
            defaultBandwidth.SetReadIoDepth(2);
            defaultBandwidth.SetWriteBandwidth(200);
            defaultBandwidth.SetWriteIoDepth(2);
            globalConfigProto.MutableLinkedDiskFillBandwidth()->Add(
                std::move(defaultBandwidth));
        }
        {
            NProto::TLinkedDiskFillBandwidth ssdBandwidth;
            ssdBandwidth.SetMediaKind(EStorageMediaKind::STORAGE_MEDIA_SSD);
            ssdBandwidth.SetReadBandwidth(300);
            ssdBandwidth.SetReadIoDepth(3);
            ssdBandwidth.SetWriteBandwidth(300);
            ssdBandwidth.SetWriteIoDepth(2);
            globalConfigProto.MutableLinkedDiskFillBandwidth()->Add(
                std::move(ssdBandwidth));
        }
        {
            NProto::TLinkedDiskFillBandwidth nrdBandwidth;
            nrdBandwidth.SetMediaKind(
                EStorageMediaKind::STORAGE_MEDIA_SSD_NONREPLICATED);
            nrdBandwidth.SetReadBandwidth(500);
            nrdBandwidth.SetReadIoDepth(4);
            nrdBandwidth.SetWriteBandwidth(400);
            nrdBandwidth.SetWriteIoDepth(4);
            globalConfigProto.MutableLinkedDiskFillBandwidth()->Add(
                std::move(nrdBandwidth));
        }

        auto globalConfig = std::make_shared<TStorageConfig>(
            globalConfigProto,
            std::make_shared<NFeatures::TFeaturesConfig>());

        {
            auto bandwidth = GetLinkedDiskFillBandwidth(
                *globalConfig,
                EStorageMediaKind::STORAGE_MEDIA_SSD,
                EStorageMediaKind::STORAGE_MEDIA_SSD);
            UNIT_ASSERT_VALUES_EQUAL(300, bandwidth.Bandwidth);
            UNIT_ASSERT_VALUES_EQUAL(2, bandwidth.IoDepth);
        }

        {
            auto bandwidth = GetLinkedDiskFillBandwidth(
                *globalConfig,
                EStorageMediaKind::STORAGE_MEDIA_SSD,
                EStorageMediaKind::STORAGE_MEDIA_SSD_NONREPLICATED);
            UNIT_ASSERT_VALUES_EQUAL(300, bandwidth.Bandwidth);
            UNIT_ASSERT_VALUES_EQUAL(3, bandwidth.IoDepth);
        }

        {
            auto bandwidth = GetLinkedDiskFillBandwidth(
                *globalConfig,
                EStorageMediaKind::STORAGE_MEDIA_SSD_NONREPLICATED,
                EStorageMediaKind::STORAGE_MEDIA_HDD);
            UNIT_ASSERT_VALUES_EQUAL(200, bandwidth.Bandwidth);
            UNIT_ASSERT_VALUES_EQUAL(2, bandwidth.IoDepth);
        }
        {
            auto bandwidth = GetLinkedDiskFillBandwidth(
                *globalConfig,
                EStorageMediaKind::STORAGE_MEDIA_HDD,
                EStorageMediaKind::STORAGE_MEDIA_SSD_NONREPLICATED);
            UNIT_ASSERT_VALUES_EQUAL(150, bandwidth.Bandwidth);
            UNIT_ASSERT_VALUES_EQUAL(2, bandwidth.IoDepth);
        }
    }

    Y_UNIT_TEST(ShouldUseFixedFlushThresholdByDefault)
    {
        using namespace NCloud::NProto;

        const TStorageConfig defaults({}, nullptr);
        for (const auto mediaKind:
             {STORAGE_MEDIA_SSD, STORAGE_MEDIA_HDD, STORAGE_MEDIA_HYBRID})
        {
            for (const ui64 partitionByteCount: {0_GB, 1_GB, 10_TB}) {
                UNIT_ASSERT_VALUES_EQUAL(
                    4_MB,
                    GetFlushThreshold(defaults, mediaKind, partitionByteCount));
            }
        }

        NProto::TStorageServiceConfig proto;
        proto.SetFlushThresholdHDD(3_MB);
        proto.SetFlushThresholdSSD(5_MB);
        proto.SetMaxFlushThresholdHDD(1_MB);
        proto.SetMaxFlushThresholdSSD(1_MB);
        const TStorageConfig config(proto, nullptr);
        for (const ui64 partitionByteCount: {0_GB, 1_GB, 10_TB}) {
            UNIT_ASSERT_VALUES_EQUAL(
                5_MB,
                GetFlushThreshold(
                    config,
                    STORAGE_MEDIA_SSD,
                    partitionByteCount));
            UNIT_ASSERT_VALUES_EQUAL(
                3_MB,
                GetFlushThreshold(
                    config,
                    STORAGE_MEDIA_HDD,
                    partitionByteCount));
            UNIT_ASSERT_VALUES_EQUAL(
                3_MB,
                GetFlushThreshold(
                    config,
                    STORAGE_MEDIA_HYBRID,
                    partitionByteCount));
        }
    }

    Y_UNIT_TEST(ShouldScaleFlushThresholdByAllocationUnits)
    {
        using namespace NCloud::NProto;

        NProto::TStorageServiceConfig proto;
        proto.SetFlushThresholdHDD(100_MB);
        proto.SetFlushThresholdSSD(100_MB);
        proto.SetAllocationUnitHDD(256);
        proto.SetAllocationUnitSSD(32);
        proto.SetFlushThresholdPerAllocationUnitHDD(2_MB);
        proto.SetFlushThresholdPerAllocationUnitSSD(1_MB);
        proto.SetMaxFlushThresholdHDD(7_MB);
        proto.SetMaxFlushThresholdSSD(3_MB);
        const TStorageConfig config(proto, nullptr);

        for (const auto mediaKind: {STORAGE_MEDIA_HDD, STORAGE_MEDIA_HYBRID}) {
            const auto getThreshold = [&](ui64 partitionByteCount)
            {
                return GetFlushThreshold(config, mediaKind, partitionByteCount);
            };
            UNIT_ASSERT_VALUES_EQUAL(2_MB, getThreshold(0));
            UNIT_ASSERT_VALUES_EQUAL(2_MB, getThreshold(100_GB));
            UNIT_ASSERT_VALUES_EQUAL(2_MB, getThreshold(256_GB));
            UNIT_ASSERT_VALUES_EQUAL(2560_KB, getThreshold(320_GB));
            UNIT_ASSERT_VALUES_EQUAL(3_MB, getThreshold(384_GB));
            UNIT_ASSERT_VALUES_EQUAL(6_MB, getThreshold(768_GB));
            UNIT_ASSERT_VALUES_EQUAL(7_MB, getThreshold(1_TB));
            UNIT_ASSERT_VALUES_EQUAL(7_MB, getThreshold(1_PB));
        }

        const auto getSSDThreshold = [&](ui64 partitionByteCount)
        {
            return GetFlushThreshold(
                config,
                STORAGE_MEDIA_SSD,
                partitionByteCount);
        };
        UNIT_ASSERT_VALUES_EQUAL(1_MB, getSSDThreshold(16_GB));
        UNIT_ASSERT_VALUES_EQUAL(1_MB, getSSDThreshold(32_GB));
        UNIT_ASSERT_VALUES_EQUAL(1536_KB, getSSDThreshold(48_GB));
        UNIT_ASSERT_VALUES_EQUAL(3_MB, getSSDThreshold(96_GB));
        UNIT_ASSERT_VALUES_EQUAL(3_MB, getSSDThreshold(1_TB));
    }

    Y_UNIT_TEST(ShouldUseFixedFlushThresholdWithoutMax)
    {
        using namespace NCloud::NProto;

        NProto::TStorageServiceConfig proto;
        proto.SetFlushThresholdHDD(3_MB);
        proto.SetFlushThresholdSSD(5_MB);
        proto.SetAllocationUnitHDD(1);
        proto.SetAllocationUnitSSD(1);
        proto.SetFlushThresholdPerAllocationUnitHDD(1_MB);
        proto.SetFlushThresholdPerAllocationUnitSSD(1_MB);
        const TStorageConfig config(proto, nullptr);

        for (const ui64 partitionByteCount: {0_GB, 1_GB, 1000_GB, 1_PB}) {
            UNIT_ASSERT_VALUES_EQUAL(
                5_MB,
                GetFlushThreshold(
                    config,
                    STORAGE_MEDIA_SSD,
                    partitionByteCount));
            UNIT_ASSERT_VALUES_EQUAL(
                3_MB,
                GetFlushThreshold(
                    config,
                    STORAGE_MEDIA_HDD,
                    partitionByteCount));
            UNIT_ASSERT_VALUES_EQUAL(
                3_MB,
                GetFlushThreshold(
                    config,
                    STORAGE_MEDIA_HYBRID,
                    partitionByteCount));
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
