/*******************************************************************************

  * Feature composition keeps the first definition of each name within a source.

  * Dynamic definitions replace complete static records with the same name
    at their positions.

  * New names follow the static records in dynamic source order.

  * Other fields retain the preceding protobuf merge result.

*******************************************************************************/

#include "features.h"

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <google/protobuf/util/message_differencer.h>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TFeaturesSectionUpdater final: public IConfigSectionUpdater
{
public:
    void Merge(
        const NProto::TBlockstoreConfig& staticConfig,
        const NProto::TBlockstoreConfig& dynamicConfig,
        NProto::TBlockstoreConfig& result) const override;

    void ApplyRuntimePolicy(
        const NProto::TBlockstoreConfig& startupConfig,
        NProto::TBlockstoreConfig& runtimeConfig,
        NConfig::TConfigPreparationDiagnostics& diagnostics) const override;
};

// Find the first feature with this name; return nullptr if it is absent.
const NCloud::NProto::TFeatureConfig* FindFeature(
    const NCloud::NProto::TFeaturesConfig& config,
    TStringBuf name)
{
    for (const auto& feature: config.GetFeatures()) {
        if (feature.GetName() == name) {
            return &feature;
        }
    }
    return nullptr;
}

// Merge feature definitions by name so an overridden feature has one runtime
// record. Preserve the existing first-wins behavior within each source layer.
//
// staticFeatures - Feature definitions used as the merge base.
// dynamicFeatures - Overrides that replace complete static records with the
//      same names.
// result - Non-null output message. Replace its repeated Features field;
//      preserve all other fields. Discard its contents if the operation throws.
//
// Result - Keep each static feature's position and append dynamic-only
//      features in source order.
void MergeFeatures(
    const NCloud::NProto::TFeaturesConfig& staticFeatures,
    const NCloud::NProto::TFeaturesConfig& dynamicFeatures,
    NCloud::NProto::TFeaturesConfig* result)
{
    // TFeaturesConfig uses the first record when feature names are duplicated.
    // Preserve this behavior while canonicalizing the static layer.
    TVector<NCloud::NProto::TFeatureConfig> features;
    features.reserve(
        staticFeatures.FeaturesSize() + dynamicFeatures.FeaturesSize());

    THashMap<TString, size_t> featureIndices;
    for (const auto& feature: staticFeatures.GetFeatures()) {
        const bool inserted =
            featureIndices.emplace(feature.GetName(), features.size()).second;
        if (inserted) {
            features.push_back(feature);
        }
    }

    // Ignore duplicate names after the first one in the dynamic layer. The
    // first dynamic record replaces the static record or is appended if none
    // exists.
    THashSet<TString> dynamicFeatureNames;
    for (const auto& feature: dynamicFeatures.GetFeatures()) {
        if (!dynamicFeatureNames.insert(feature.GetName()).second) {
            continue;
        }

        const auto it = featureIndices.find(feature.GetName());
        if (it != featureIndices.end()) {
            // Replace the complete static record at its original position, so
            // fields omitted from the dynamic record do not leak from static.
            features[it->second].CopyFrom(feature);
        } else {
            // Append dynamic-only records in their source order.
            features.push_back(feature);
        }
    }

    // Rebuild only the repeated Features field after the enclosing Features
    // message has been merged, preserving its other and unknown fields.
    result->ClearFeatures();
    for (const auto& feature: features) {
        result->AddFeatures()->CopyFrom(feature);
    }
}

// Replace named features while preserving their static record positions.
void TFeaturesSectionUpdater::Merge(
    const NProto::TBlockstoreConfig& staticConfig,
    const NProto::TBlockstoreConfig& dynamicConfig,
    NProto::TBlockstoreConfig& result) const
{
    if (staticConfig.GetFeatures().FeaturesSize() ||
        dynamicConfig.GetFeatures().FeaturesSize())
    {
        MergeFeatures(
            staticConfig.GetFeatures(),
            dynamicConfig.GetFeatures(),
            result.MutableFeatures());
    }
}

void TFeaturesSectionUpdater::ApplyRuntimePolicy(
    const NProto::TBlockstoreConfig& startupConfig,
    NProto::TBlockstoreConfig& runtimeConfig,
    NConfig::TConfigPreparationDiagnostics& diagnostics) const
{
    constexpr TStringBuf startupOnlyFeatures[] = {"FreshBlocksWriter"};

    for (const auto name: startupOnlyFeatures) {
        // Compare complete definitions without unknown fields. Removing the
        // dynamic source can reveal a different static definition, so absence
        // must be checked after source composition.
        const auto* startup = FindFeature(startupConfig.GetFeatures(), name);
        const auto* requested = FindFeature(runtimeConfig.GetFeatures(), name);
        if (!startup && !requested) {
            continue;
        }
        NCloud::NProto::TFeatureConfig baseline;
        if (startup) {
            baseline.CopyFrom(*startup);
            baseline.DiscardUnknownFields();
            if (requested && google::protobuf::util::MessageDifferencer::Equals(
                                 baseline,
                                 *requested))
            {
                continue;
            }
        }
        diagnostics.IgnoredElements.push_back({
            .CollectionPath = "Features.Features[]",
            .Element = TString(name),
            .Reason = NConfig::EConfigIgnoreReason::RuntimeUpdateForbidden,
            .Removed = startup && !requested,
        });

        // Restore the entire startup record or its absence without changing
        // other features or their relative order.
        auto* features = runtimeConfig.MutableFeatures()->MutableFeatures();
        for (int i = features->size() - 1; i >= 0; --i) {
            if (features->Get(i).GetName() == name) {
                if (startup) {
                    features->Mutable(i)->CopyFrom(baseline);
                } else {
                    features->DeleteSubrange(i, 1);
                }
            }
        }
        if (startup && !requested) {
            features->Add()->CopyFrom(baseline);
        }
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

const IConfigSectionUpdater& GetFeaturesSectionUpdater()
{
    static const TFeaturesSectionUpdater updater;
    return updater;
}

}   // namespace NCloud::NBlockStore
