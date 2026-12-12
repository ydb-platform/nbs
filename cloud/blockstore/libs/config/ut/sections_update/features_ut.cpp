#include <cloud/blockstore/libs/config/blockstore_config_management.h>
#include <cloud/blockstore/libs/config/sections_update/features.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/unknown_field_set.h>
#include <google/protobuf/util/message_differencer.h>

#include <memory>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

// Add a named feature with a value and one allowed cloud for merge checks.
NCloud::NProto::TFeatureConfig* AddFeature(
    NProto::TBlockstoreConfig& config,
    const TString& name,
    const TString& value,
    const TString& cloudId)
{
    auto* feature = config.MutableFeatures()->AddFeatures();
    feature->SetName(name);
    feature->SetValue(value);
    feature->MutableWhitelist()->AddCloudIds(cloudId);
    return feature;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFeaturesConfigSectionTest)
{
    // Keep the startup-only record while applying another feature from the
    // same runtime source, including explicit presence in the retained record.
    Y_UNIT_TEST(ShouldRetainStartupOnlyFeatureDuringRuntimeUpdate)
    {
        // Build distinct static and accepted startup definitions.
        NProto::TBlockstoreConfig staticConfig;
        AddFeature(staticConfig, "FreshBlocksWriter", "static", "static-cloud");
        NProto::TBlockstoreConfig dynamicConfig;
        auto* feature = AddFeature(
            dynamicConfig, "FreshBlocksWriter", "startup", "startup-cloud");
        feature->SetCloudProbability(0);
        feature->SetFolderProbability(0.25);
        feature->MutableBlacklist()->AddFolderIds("excluded-folder");
        const auto startup =
            MergeBlockstoreConfigProtos(staticConfig, dynamicConfig);

        // Replace the protected record and add an ordinary runtime feature.
        dynamicConfig.ClearFeatures();
        AddFeature(dynamicConfig, "FreshBlocksWriter", "runtime", "new-cloud");
        AddFeature(dynamicConfig, "Balancer", "runtime", "new-cloud");
        NProto::TBlockstoreConfig runtime;
        const auto diagnostics = PrepareRuntimeBlockstoreConfig(
            staticConfig, startup, dynamicConfig, runtime);

        // Preserve the complete startup proto and report only its deferred
        // change; the ordinary feature must still reach the runtime result.
        UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(
            startup.GetFeatures().GetFeatures(0),
            runtime.GetFeatures().GetFeatures(0)));
        UNIT_ASSERT_VALUES_EQUAL(2, runtime.GetFeatures().FeaturesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "runtime", runtime.GetFeatures().GetFeatures(1).GetValue());
        UNIT_ASSERT_VALUES_EQUAL(1, diagnostics.IgnoredElements.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "FreshBlocksWriter", diagnostics.IgnoredElements[0].Element);
        UNIT_ASSERT(!diagnostics.IgnoredElements[0].Removed);
    }

    // Restore a startup-only feature on source removal and distinguish an
    // actual removal from a static definition revealed by that removal.
    Y_UNIT_TEST(ShouldRetainStartupFeatureOnSourceRemoval)
    {
        for (const bool hasStaticFeature: {false, true}) {
            // Optionally retain a static fallback under the startup override.
            NProto::TBlockstoreConfig staticConfig;
            if (hasStaticFeature) {
                AddFeature(staticConfig, "FreshBlocksWriter", "static", "cloud");
            }
            NProto::TBlockstoreConfig dynamicConfig;
            AddFeature(dynamicConfig, "FreshBlocksWriter", "startup", "cloud");
            const auto startup =
                MergeBlockstoreConfigProtos(staticConfig, dynamicConfig);

            // Remove the complete dynamic source through the runtime factory.
            NProto::TBlockstoreConfig runtime;
            const auto diagnostics = PrepareRuntimeBlockstoreConfig(
                staticConfig, startup, {}, runtime);

            // Keep the startup definition and classify only a missing desired
            // record as a deferred removal.
            UNIT_ASSERT_VALUES_EQUAL(
                "startup", runtime.GetFeatures().GetFeatures(0).GetValue());
            UNIT_ASSERT_VALUES_EQUAL(1, diagnostics.IgnoredElements.size());
            UNIT_ASSERT_VALUES_EQUAL(
                !hasStaticFeature, diagnostics.IgnoredElements[0].Removed);
        }
    }

    // Keep startup absence and ignore unknown-only differences in a protected
    // definition without returning unknown fields to the runtime result.
    Y_UNIT_TEST(ShouldPreserveStartupAbsenceAndNormalizeUnknownFields)
    {
        // Add a protected feature that did not exist at startup.
        NProto::TBlockstoreConfig requested;
        AddFeature(requested, "FreshBlocksWriter", "value", "cloud");
        NProto::TBlockstoreConfig runtime;
        auto diagnostics =
            PrepareRuntimeBlockstoreConfig({}, {}, requested, runtime);
        UNIT_ASSERT_VALUES_EQUAL(0, runtime.GetFeatures().FeaturesSize());
        UNIT_ASSERT_VALUES_EQUAL(1, diagnostics.IgnoredElements.size());

        // Retain a known startup definition while stripping its unknown fields.
        auto startup = requested;
        auto* feature = startup.MutableFeatures()->MutableFeatures(0);
        feature->GetReflection()->MutableUnknownFields(feature)->AddVarint(99, 1);
        diagnostics =
            PrepareRuntimeBlockstoreConfig({}, startup, requested, runtime);

        // Unknown fields alone must not produce Deferred or survive the filter.
        UNIT_ASSERT(diagnostics.IgnoredElements.empty());
        const auto& retained = runtime.GetFeatures().GetFeatures(0);
        UNIT_ASSERT_VALUES_EQUAL(
            0, retained.GetReflection()->GetUnknownFields(retained).field_count());

        // Restore a changed known value without restoring unknown startup data.
        requested.MutableFeatures()->MutableFeatures(0)->SetValue("changed");
        diagnostics =
            PrepareRuntimeBlockstoreConfig({}, startup, requested, runtime);
        UNIT_ASSERT_VALUES_EQUAL(1, diagnostics.IgnoredElements.size());
        const auto& restored = runtime.GetFeatures().GetFeatures(0);
        UNIT_ASSERT_VALUES_EQUAL("value", restored.GetValue());
        UNIT_ASSERT_VALUES_EQUAL(
            0, restored.GetReflection()->GetUnknownFields(restored).field_count());
    }

    // Merge Features with repeated names. Check that the first record in each
    // source is used, a dynamic record fully replaces the same-name static
    // record, and runtime lookups use only the resulting records.
    Y_UNIT_TEST(ShouldReplaceStaticFeaturesWithDynamicFeatures)
    {
        NProto::TBlockstoreConfig staticConfig;
        auto* staticA =
            AddFeature(staticConfig, "A", "static-A", "static-A-cloud");
        staticA->SetCloudProbability(1);
        AddFeature(staticConfig, "B", "static-B", "static-B-cloud");
        AddFeature(
            staticConfig,
            "B",
            "duplicate-static-B",
            "duplicate-static-B-cloud");

        NProto::TBlockstoreConfig dynamicConfig;
        AddFeature(dynamicConfig, "A", "dynamic-A", "dynamic-A-cloud");
        AddFeature(dynamicConfig, "C", "dynamic-C", "dynamic-C-cloud");
        AddFeature(
            dynamicConfig,
            "C",
            "duplicate-dynamic-C",
            "duplicate-dynamic-C-cloud");

        const auto result =
            MergeBlockstoreConfigProtos(staticConfig, dynamicConfig);

        UNIT_ASSERT_VALUES_EQUAL(3, result.GetFeatures().FeaturesSize());

        const auto& mergedA = result.GetFeatures().GetFeatures(0);
        UNIT_ASSERT_VALUES_EQUAL("A", mergedA.GetName());
        UNIT_ASSERT_VALUES_EQUAL("dynamic-A", mergedA.GetValue());
        UNIT_ASSERT(!mergedA.HasCloudProbability());
        UNIT_ASSERT_VALUES_EQUAL(1, mergedA.GetWhitelist().CloudIdsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "dynamic-A-cloud",
            mergedA.GetWhitelist().GetCloudIds(0));

        const auto& mergedB = result.GetFeatures().GetFeatures(1);
        UNIT_ASSERT_VALUES_EQUAL("B", mergedB.GetName());
        UNIT_ASSERT_VALUES_EQUAL("static-B", mergedB.GetValue());

        const auto& mergedC = result.GetFeatures().GetFeatures(2);
        UNIT_ASSERT_VALUES_EQUAL("C", mergedC.GetName());
        UNIT_ASSERT_VALUES_EQUAL("dynamic-C", mergedC.GetValue());

        const auto config =
            MakeStartupBlockstoreConfig(
                staticConfig,
                dynamicConfig,
                std::make_shared<NStorage::TStorageConfigControls>(),
                /*extraParameters=*/{})
                .Config;
        const auto& runtimeFeatures =
            *config->GetStorageConfig()->GetFeaturesConfig();

        UNIT_ASSERT_VALUES_EQUAL(
            result.GetFeatures().SerializeAsString(),
            runtimeFeatures.GetConfigProto().SerializeAsString());

        UNIT_ASSERT(
            runtimeFeatures.IsFeatureEnabled("dynamic-A-cloud", {}, {}, "A"));
        UNIT_ASSERT_VALUES_EQUAL(
            "dynamic-A",
            runtimeFeatures.GetFeatureValue("dynamic-A-cloud", {}, {}, "A"));
        UNIT_ASSERT(
            !runtimeFeatures.IsFeatureEnabled("static-A-cloud", {}, {}, "A"));
        UNIT_ASSERT(
            !runtimeFeatures.IsFeatureEnabled("other-cloud", {}, {}, "A"));

        UNIT_ASSERT(
            runtimeFeatures.IsFeatureEnabled("static-B-cloud", {}, {}, "B"));
        UNIT_ASSERT(
            !runtimeFeatures
                 .IsFeatureEnabled("duplicate-static-B-cloud", {}, {}, "B"));

        UNIT_ASSERT(
            runtimeFeatures.IsFeatureEnabled("dynamic-C-cloud", {}, {}, "C"));
        UNIT_ASSERT(
            !runtimeFeatures
                 .IsFeatureEnabled("duplicate-dynamic-C-cloud", {}, {}, "C"));
    }

    // Verify that Features composition preserves unknown container fields,
    // unrelated aggregate values and both source messages.
    Y_UNIT_TEST(ShouldPreserveFieldsOutsideFeatureDefinitions)
    {
        // Merge sources with unknown feature fields and an unrelated scalar.
        NProto::TBlockstoreConfig staticConfig;
        AddFeature(staticConfig, "A", "static", "cloud");
        auto* features = staticConfig.MutableFeatures();
        features->GetReflection()->MutableUnknownFields(features)->AddVarint(
            100,
            1);
        NProto::TBlockstoreConfig dynamicConfig;
        AddFeature(dynamicConfig, "A", "dynamic", "cloud");
        dynamicConfig.MutableStorageService()->SetWriteBlobThreshold(300);
        features = dynamicConfig.MutableFeatures();
        features->GetReflection()->MutableUnknownFields(features)->AddVarint(
            101,
            2);
        const auto staticBytes = staticConfig.SerializeAsString();
        const auto dynamicBytes = dynamicConfig.SerializeAsString();
        auto result = staticConfig;
        result.MergeFrom(dynamicConfig);

        // Replace named definitions without clearing the preceding proto merge.
        GetFeaturesSectionUpdater().Merge(staticConfig, dynamicConfig, result);
        UNIT_ASSERT_VALUES_EQUAL(1, result.GetFeatures().FeaturesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            "dynamic",
            result.GetFeatures().GetFeatures(0).GetValue());
        const auto& mergedFeatures = result.GetFeatures();
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            mergedFeatures.GetReflection()
                ->GetUnknownFields(mergedFeatures)
                .field_count());
        UNIT_ASSERT_VALUES_EQUAL(
            300,
            result.GetStorageService().GetWriteBlobThreshold());
        UNIT_ASSERT_VALUES_EQUAL(staticBytes, staticConfig.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(
            dynamicBytes,
            dynamicConfig.SerializeAsString());
    }
}

}   // namespace NCloud::NBlockStore
