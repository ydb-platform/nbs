/*******************************************************************************

TStorageConfig combines two configuration parts:
  - StorageServiceConfig
  - Features

Runtime updates can replace Features, StorageServiceConfig, or both together.
Instances may share ICB controls.

Within this module, "raw values" are parameter values from proto fields, or
compiled defaults for absent fields. They do not include ICB overrides.

StorageServiceConfig
--------------------

The StorageServiceConfig part uses four layers:
  - Compiled defaults: module-defined values for absent proto fields.
  - RO config: construction-time proto used by RO getters.
  - RW config supports runtime updates and contains:
    - atomic raw values used by RW getters
    - the RW proto with all input fields preserved
  - ICB overrides: control RW values that take priority over raw RW values.

The RO and RW protos retain all input fields. Their RO fields may differ.
RO getters always use the construction-time RO proto, regardless of RO fields
in later inputs.

RO and RW getters use different sources:
  - RO getters:
    - the field value from the RO proto is returned if present
    - otherwise its compiled default is returned
  - RW getters:
    - an ICB override is returned when set;
      enum overrides must also be valid for the parameter's enum type
    - otherwise the field value from the RW proto is returned if present
    - otherwise its compiled default is returned

Raw RW values are resolved and stored in atomic cells when the instance is
constructed or SetRwStorageConfig() is called. An RW getter checks ICB overrides
when controls are present. If no applicable override is set, the raw RW value
is read with one relaxed atomic load.

Runtime updates and raw proto access work as follows:
  - SetRwStorageConfig():
    - the input proto is retained with all fields preserved
    - its values are used for present RW fields
    - compiled defaults are used for absent RW fields
    - the instance's RO config is preserved; RO getters are unaffected by
      RO fields in the input RW proto
  - SetRwStorageConfig() writes RW values one at a time. Calls to getters for
    different parameters can return a mix of old and new values while an
    update is in progress.
  - SetRwStorageConfig() modifies the existing TStorageConfig object. Consumers
    can keep using their pointers to read the updated raw RW values.
    Applicable ICB overrides continue to take priority.
  - UpdateControlsDefaults():
    - shared ICB defaults are updated from the RW input proto, with compiled
      defaults used for absent RW fields
    - overrides for unchanged parameters are preserved

Features
--------

Feature rules are replaced with SetFeaturesConfig().

Feature lookups require non-null rules. In live configurations, each lookup
retains the rules object until it finishes. A lookup already in progress may
finish using the previous rules after a runtime update.

Internally, live configurations use a THotSwap to replace the rules atomically.
Consistent configurations retain their feature rules and read them directly.

Consistent configuration
------------------------

A consistent configuration is a set of storage raw values and feature rules
that describe one complete configuration state. It does not mix values from
before and after a joint Storage and Features configuration update via
SetRwStorageAndFeaturesConfig().

USE a consistent configuration when a decision depends on multiple
configuration values, whether they come from Storage, Features, or both.
Read all related values from the same returned configuration to avoid mixing
raw storage values and feature rules from different configuration states.

For example, functionality may be enabled by either a storage flag or a
feature rule. Updating their values from {true, false} to {false, true}
keeps it enabled. Reading the two parts from different states may produce
{false, false} or {true, true}, neither of which was configured.
The {false, false} combination would incorrectly disable the functionality.

Consistent configurations share the source's live ICB controls. Their getters
continue to reflect ICB overrides.

Access to a consistent configuration is provided via GetConsistentConfig().

*******************************************************************************/

#pragma once

#include "public.h"

#include <cloud/blockstore/config/server.pb.h>
#include <cloud/blockstore/config/storage.pb.h>
#include <cloud/blockstore/libs/kikimr/public.h>
#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/protos/error.pb.h>
#include <cloud/storage/core/protos/media.pb.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/generic/strbuf.h>
#include <util/stream/output.h>

#include <memory>
#include <optional>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TCertificate
{
    TString CertFile;
    TString CertPrivateKeyFile;
};

struct TLinkedDiskFillBandwidth
{
    ui32 Bandwidth = 0;
    ui32 IoDepth = 0;
};

////////////////////////////////////////////////////////////////////////////////
using TPoolKindToMediaKindMapping =
    THashMap<TString, NCloud::NProto::EStorageMediaKind>;

////////////////////////////////////////////////////////////////////////////////

// Immediate Control Board controls for read-write storage settings.
// Each set owns live controls that may be shared by TStorageConfig instances.
// The set keeps a non-owning reference to its registered board.
// Control defaults are initialized from proto values or compiled defaults for
// absent fields.
// Registration is limited to one board per set and one set per board.
// TStorageConfig copies and Merge results reuse their source's controls,
// with existing defaults preserved.
class TStorageConfigControls
{
public:
    // ICB override and validation result captured by GetOverrideInfo().
    // The captured values are unchanged by later control updates.
    struct TOverrideInfo
    {
        // Integer captured from the control, including invalid enum numbers.
        i64 Value = 0;

        // Enum validation result; always true for non-enum parameters.
        bool IsValid = false;
    };

    // Initialize controls from raw values with compiled fallbacks and no ICB
    // overrides.
    explicit TStorageConfigControls(
        const NProto::TStorageServiceConfig& storageServiceConfig = {});
    ~TStorageConfigControls();

    TStorageConfigControls(const TStorageConfigControls&) = delete;
    TStorageConfigControls& operator=(const TStorageConfigControls&) = delete;

    // Register every read-write field control. Repeated registration on the
    // same board is a no-op; a different board or another set under the same
    // names must not be used.
    // The first registration must not overlap reads or UpdateDefaults().
    void Register(NKikimr::TControlBoard& controlBoard);

    // Update defaults from raw configuration values, resetting overrides only
    // for changed defaults. Concurrent ICB value updates are allowed.
    // Calls for the same control set must not overlap each other or the first
    // Register() call.
    //
    // Resetting an override makes each TStorageConfig use its own raw fallback.
    // Raw values of existing configuration objects remain unchanged.
    // Readers retaining an older configuration may therefore return its old
    // value even when ICB already shows the new default.
    void UpdateDefaults(const NProto::TStorageServiceConfig& config);

    // Overlay the currently applicable ICB overrides on a raw configuration.
    void ApplyOverridesTo(NProto::TStorageServiceConfig& config) const;

    // Return ICB override for a known read-write field with its validation
    // result, including invalid enum values; return empty for an unknown field
    // or no override.
    std::optional<TOverrideInfo> GetOverrideInfo(TStringBuf name) const;

private:
    friend class TStorageConfig;

    struct TImpl;

    // Non-null implementation owning all read-write field controls and keeping
    // the non-owning registered board address.
    std::unique_ptr<TImpl> Impl;
};

////////////////////////////////////////////////////////////////////////////////

// Storage configuration with:
//  - construction-time RO values
//  - atomic raw RW values
//  - feature rules
//  - ICB controls that may be shared between instances;
//    their updates are visible to every instance sharing them
class TStorageConfig
{
private:
    struct TImpl;
    std::unique_ptr<TImpl> Impl;

    explicit TStorageConfig(std::unique_ptr<TImpl> impl);

    [[nodiscard]] const TStorageConfigControls::TImpl* ControlsImpl() const;

public:
    struct TValueByName
    {
        enum class ENameStatus
        {
            NotFound,
            FoundInDefaults,
            FoundInProto
        };

        ENameStatus Status;
        TString Value;

        explicit TValueByName(ENameStatus status)
            : Status(status)
        {}

        TValueByName(TString value)
            : Status(ENameStatus::FoundInProto)
            , Value(std::move(value))
        {}
    };

public:
    // Verify that every RW parameter has AllowRuntimeUpdate=true
    // and every RO parameter has no AllowRuntimeUpdate=true proto marker.
    // The first inconsistency is reported; success is returned if all markers
    // match.
    [[nodiscard]] static NCloud::NProto::TError VerifyParameterMarkers();

    // Create a config with:
    //  - RO and RW values from 'storageServiceConfig'
    //  - feature rules from 'featuresConfig'
    //  - new ICB controls
    TStorageConfig(
        NProto::TStorageServiceConfig storageServiceConfig,
        NFeatures::TFeaturesConfigPtr featuresConfig);

    // Create a config with:
    //  - RO and RW values from 'storageServiceConfig'
    //  - feature rules from 'featuresConfig'
    //  - ICB controls from 'controls' with their defaults preserved;
    //    nullptr disables ICB
    TStorageConfig(
        NProto::TStorageServiceConfig storageServiceConfig,
        NFeatures::TFeaturesConfigPtr featuresConfig,
        TStorageConfigControlsPtr controls);

    // Create a config with:
    //  - RO and RW values from 'storageServiceConfig'
    //  - feature rules from 'other'
    //  - ICB controls shared with 'other'
    TStorageConfig(
        const TStorageConfig& other,
        NProto::TStorageServiceConfig storageServiceConfig);

    // Create a config with:
    //  - RO and RW values from 'other'
    //  - feature rules from 'other'
    //  - ICB controls shared with 'other'
    TStorageConfig(const TStorageConfig& other);

    TStorageConfig& operator=(const TStorageConfig&) = delete;

    ~TStorageConfig();

    // Return the ICB controls shared by this configuration and its copies.
    // Return nullptr if ICB is disabled for this configuration.
    [[nodiscard]] TStorageConfigControlsPtr GetControls() const;

    // Update shared ICB defaults from the RW proto, using compiled defaults for
    // absent RW fields. Do nothing if ICB is disabled.
    // See TStorageConfigControls::UpdateDefaults().
    void UpdateControlsDefaults() const;

    // Replace feature rules and update the consistent configuration.
    void SetFeaturesConfig(NFeatures::TFeaturesConfigPtr featuresConfig);

    // Return an owning pointer to the current feature rules.
    [[nodiscard]] NFeatures::TFeaturesConfigPtr GetFeaturesConfig() const;

    // Set raw RW values from 'config' and retain the proto.
    // Input values are used for present RW fields and compiled defaults for
    // absent RW fields. RO values remain unchanged, even if 'config' contains
    // different RO values. Concurrent updates are serialized.
    void SetRwStorageConfig(NProto::TStorageServiceConfig config);

    // Replace raw RW values and feature rules together.
    // Preserve construction-time RO values and publish a consistent
    // configuration only after both parts are ready.
    void SetRwStorageAndFeaturesConfig(
        NProto::TStorageServiceConfig config,
        NFeatures::TFeaturesConfigPtr featuresConfig);

    // Return the stored consistent configuration with fixed raw storage
    // values and feature rules.
    //
    //  - Keep the same live ICB controls, including nullptr if disabled.
    //  - Return the same instance when called on a configuration previously
    //    returned by this method.
    //
    // NOTE:
    // Read related storage settings and feature rules from the same returned
    // configuration. Separate calls may return different configuration states.
    [[nodiscard]] TStorageConfigPtr GetConsistentConfig() const;

    // Apply 'patch' to the current raw configuration of 'config'.
    // 'config' is returned if the proto is unchanged. Otherwise a new instance
    // is created from the patched proto, retaining the current feature rules
    // and sharing ICB controls with 'config'.
    [[nodiscard]] static TStorageConfigPtr Merge(
        TStorageConfigPtr config,
        const NProto::TStorageServiceConfig& patch);

    // Return the actual raw proto:
    //  - construction-time RO fields
    //  - current RW fields
    // Preserve field presence and exclude ICB overrides.
    [[nodiscard]] TStorageServiceConfigPtr GetStorageConfigProto() const;

    // Return the RO proto.
    // Input fields and their presence are preserved from construction.
    // Neither runtime updates nor ICB changes alter this proto.
    [[nodiscard]] TStorageServiceConfigPtr GetRoStorageConfigProto() const;

    // Return the RW proto.
    // RO fields may differ from this instance's RO config.
    // Earlier proto versions remain valid and unchanged while previously
    // returned pointers are held.
    [[nodiscard]] TStorageServiceConfigPtr GetRwStorageConfigProto() const;

    // Return a copy of the raw proto with current applicable ICB
    // overrides set (even for absent proto fields). Return the raw proto copy
    // unchanged if ICB is disabled.
    [[nodiscard]] NProto::TStorageServiceConfig
    GetEffectiveStorageConfigProto() const;

    [[nodiscard]] TValueByName GetValueByName(const TString& name) const;

    TString GetSchemeShardDir() const;
    [[nodiscard]] ui32 GetListVolumesConcurrency() const;
    ui32 GetWriteBlobThreshold() const;
    ui32 GetWriteBlobThresholdSSD() const;
    [[nodiscard]] ui32 GetWriteMixedBlobThresholdHDD() const;
    ui32 GetFlushThresholdHDD() const;
    [[nodiscard]] ui32 GetFlushThresholdSSD() const;
    [[nodiscard]] ui32 GetFlushThresholdPerAllocationUnitHDD() const;
    [[nodiscard]] ui32 GetFlushThresholdPerAllocationUnitSSD() const;
    [[nodiscard]] ui32 GetMaxFlushThresholdHDD() const;
    [[nodiscard]] ui32 GetMaxFlushThresholdSSD() const;
    ui32 GetFreshBlobCountFlushThresholdHDD() const;
    [[nodiscard]] ui32 GetFreshBlobCountFlushThresholdSSD() const;
    ui32 GetFreshBlobByteCountFlushThresholdHDD() const;
    TDuration GetFreshBlobAgeFlushThresholdSSD() const;
    TDuration GetFreshBlobAgeFlushThresholdHDD() const;
    [[nodiscard]] ui32 GetFreshBlobByteCountFlushThresholdSSD() const;
    [[nodiscard]] ui32 GetFreshDeadBlobByteCountTrimThresholdSSD() const;
    [[nodiscard]] ui32 GetFreshDeadBlobByteCountTrimThresholdHDD() const;
    [[nodiscard]] bool GetFreshSelectiveTrimEnabledSSD() const;
    [[nodiscard]] bool GetFreshSelectiveTrimEnabledHDD() const;
    ui32 GetFlushBlobSizeThreshold() const;
    bool GetFlushToDevNull() const;

    NProto::ECompactionType GetSSDCompactionType() const;
    NProto::ECompactionType GetHDDCompactionType() const;
    bool GetV1GarbageCompactionEnabled() const;
    bool GetIgnoringZeroedCompactionEnabled() const;
    ui32 GetCompactionGarbageThreshold() const;
    ui32 GetCompactionGarbageBlobLimit() const;
    ui32 GetCompactionGarbageBlockLimit() const;
    ui32 GetCompactionRangeGarbageThreshold() const;
    ui32 GetMaxAffectedBlocksPerCompaction() const;
    TDuration GetMaxCompactionDelay() const;
    TDuration GetMinCompactionDelay() const;
    TDuration GetMaxCompactionExecTimePerSecond() const;
    TDuration GetMaxCompactionExecTimePerSecondForZeroed() const;
    TDuration GetMinGarbageCompactionExecTimePerSecond() const;
    ui32 GetCompactionScoreHistorySize() const;
    ui32 GetCompactionScoreLimitForThrottling() const;
    bool GetEnableDynamicGarbageCompactionThrottling() const;
    ui32 GetThrottleGarbageCompactionBelowFillPercentage() const;
    ui32 GetStopGarbageCompactionThrottlingAboveFillPercentage() const;
    ui64 GetTargetCompactionBytesPerOp() const;
    [[nodiscard]] ui32 GetMaxSkippedBlobsDuringCompaction() const;
    [[nodiscard]] ui32 GetMaxSkippedBlobsDuringCompactionHDD() const;
    bool GetIncrementalCompactionEnabled() const;
    ui32 GetCompactionCountPerRunIncreasingThreshold() const;
    ui32 GetCompactionCountPerRunDecreasingThreshold() const;
    ui32 GetCompactionRangeCountPerRun() const;
    ui32 GetMaxCompactionRangeCountPerRun() const;
    ui32 GetGarbageCompactionRangeCountPerRun() const;
    ui32 GetForcedCompactionRangeCountPerRun() const;
    TDuration GetCompactionCountPerRunChangingPeriod() const;
    bool GetBatchCompactionEnabled() const;
    bool GetBlobPatchingEnabled() const;
    ui32 GetMaxDiffPercentageForBlobPatching() const;

    ui32 GetCleanupThreshold() const;
    ui32 GetUpdateBlobsThreshold() const;
    ui32 GetMaxBlobsToCleanup() const;
    TDuration GetMaxCleanupDelay() const;
    TDuration GetMinCleanupDelay() const;
    TDuration GetMaxCleanupExecTimePerSecond() const;
    ui32 GetCleanupScoreHistorySize() const;
    ui64 GetCleanupQueueBytesLimitForThrottling() const;

    ui32 GetCollectGarbageThreshold() const;
    bool GetDontEnqueueCollectGarbageUponPartitionStartup() const;
    TDuration GetHiveLockExpireTimeout() const;
    TDuration GetTabletRebootCoolDownIncrement() const;
    TDuration GetTabletRebootCoolDownMax() const;
    TDuration GetMinExternalBootRequestTimeout() const;
    TDuration GetExternalBootRequestTimeoutIncrement() const;
    TDuration GetMaxExternalBootRequestTimeout() const;
    bool GetDisableLocalService() const;
    [[nodiscard]] bool GetAllowBlobDepotTablets() const;
    ui32 GetPipeClientRetryCount() const;
    TDuration GetPipeClientMinRetryTime() const;
    TDuration GetPipeClientMaxRetryTime() const;
    TDuration GetCompactionRetryTimeout() const;
    TDuration GetCleanupRetryTimeout() const;
    ui64 GetMaxReadWriteRangeSize() const;
    ui64 GetMaxChangedBlocksRangeBlocksCount() const;
    ui32 GetMaxBlobRangeSize() const;
    ui32 GetMaxRangesPerBlob() const;
    ui32 GetMaxBlobSize() const;
    ui32 GetMaxIORequestsInFlight() const;
    ui32 GetMaxIORequestsInFlightSSD() const;
    bool GetAllowVersionInModifyScheme() const;
    TString GetServiceVersionInfo() const;

    TDuration GetInactiveClientsTimeout() const;
    TDuration GetClientRemountPeriod() const;
    TDuration GetInitialAddClientTimeout() const;
    TDuration GetLocalStartAddClientTimeout() const;
    TDuration GetAttachedDiskDestructionTimeout() const;

    ui32 GetAllocationUnitSSD() const;
    ui32 GetSSDUnitReadBandwidth() const;
    ui32 GetSSDUnitWriteBandwidth() const;
    ui32 GetSSDMaxReadBandwidth() const;
    ui32 GetSSDMaxWriteBandwidth() const;
    ui32 GetRealSSDUnitReadBandwidth() const;
    ui32 GetRealSSDUnitWriteBandwidth() const;
    ui32 GetSSDUnitReadIops() const;
    ui32 GetSSDUnitWriteIops() const;
    ui32 GetSSDMaxReadIops() const;
    ui32 GetSSDMaxWriteIops() const;
    ui32 GetSystemSSDUnitReadBandwidth() const;
    ui32 GetSystemSSDUnitWriteBandwidth() const;
    ui32 GetSystemSSDMaxReadBandwidth() const;
    ui32 GetSystemSSDMaxWriteBandwidth() const;
    ui32 GetSystemSSDUnitReadIops() const;
    ui32 GetSystemSSDUnitWriteIops() const;
    ui32 GetSystemSSDMaxReadIops() const;
    ui32 GetSystemSSDMaxWriteIops() const;
    ui32 GetRealSSDUnitReadIops() const;
    ui32 GetRealSSDUnitWriteIops() const;
    ui32 GetSSDMaxBlobsPerRange() const;
    ui32 GetSSDV2MaxBlobsPerRange() const;
    ui32 GetSSDMaxBlobsPerUnit() const;

    ui32 GetAllocationUnitHDD() const;
    ui32 GetHDDUnitReadBandwidth() const;
    ui32 GetHDDUnitWriteBandwidth() const;
    ui32 GetHDDMaxReadBandwidth() const;
    ui32 GetHDDMaxWriteBandwidth() const;
    ui32 GetRealHDDUnitReadBandwidth() const;
    ui32 GetRealHDDUnitWriteBandwidth() const;
    ui32 GetHDDUnitReadIops() const;
    ui32 GetHDDUnitWriteIops() const;
    ui32 GetHDDMaxReadIops() const;
    ui32 GetHDDMaxWriteIops() const;
    ui32 GetRealHDDUnitReadIops() const;
    ui32 GetRealHDDUnitWriteIops() const;
    ui32 GetHDDMaxBlobsPerRange() const;
    ui32 GetHDDV2MaxBlobsPerRange() const;
    ui32 GetHDDMaxBlobsPerUnit() const;

    ui32 GetAllocationUnitNonReplicatedSSD() const;
    ui32 GetNonReplicatedSSDUnitReadBandwidth() const;
    ui32 GetNonReplicatedSSDUnitWriteBandwidth() const;
    ui32 GetNonReplicatedSSDMaxReadBandwidth() const;
    ui32 GetNonReplicatedSSDMaxWriteBandwidth() const;
    ui32 GetNonReplicatedSSDUnitReadIops() const;
    ui32 GetNonReplicatedSSDUnitWriteIops() const;
    ui32 GetNonReplicatedSSDMaxReadIops() const;
    ui32 GetNonReplicatedSSDMaxWriteIops() const;

    ui32 GetAllocationUnitNonReplicatedHDD() const;
    ui32 GetNonReplicatedHDDUnitReadBandwidth() const;
    ui32 GetNonReplicatedHDDUnitWriteBandwidth() const;
    ui32 GetNonReplicatedHDDMaxReadBandwidth() const;
    ui32 GetNonReplicatedHDDMaxWriteBandwidth() const;
    ui32 GetNonReplicatedHDDUnitReadIops() const;
    ui32 GetNonReplicatedHDDUnitWriteIops() const;
    ui32 GetNonReplicatedHDDMaxReadIops() const;
    ui32 GetNonReplicatedHDDMaxWriteIops() const;
    TString GetNonReplicatedHDDPoolName() const;

    ui32 GetAllocationUnitMirror2SSD() const;
    ui32 GetMirror2SSDUnitReadBandwidth() const;
    ui32 GetMirror2SSDUnitWriteBandwidth() const;
    ui32 GetMirror2SSDMaxReadBandwidth() const;
    ui32 GetMirror2SSDMaxWriteBandwidth() const;
    ui32 GetMirror2SSDUnitReadIops() const;
    ui32 GetMirror2SSDUnitWriteIops() const;
    ui32 GetMirror2SSDMaxReadIops() const;
    ui32 GetMirror2SSDMaxWriteIops() const;

    ui32 GetMirror2DiskReplicaCount() const;

    ui32 GetAllocationUnitMirror3SSD() const;
    ui32 GetMirror3SSDUnitReadBandwidth() const;
    ui32 GetMirror3SSDUnitWriteBandwidth() const;
    ui32 GetMirror3SSDMaxReadBandwidth() const;
    ui32 GetMirror3SSDMaxWriteBandwidth() const;
    ui32 GetMirror3SSDUnitReadIops() const;
    ui32 GetMirror3SSDUnitWriteIops() const;
    ui32 GetMirror3SSDMaxReadIops() const;
    ui32 GetMirror3SSDMaxWriteIops() const;

    ui32 GetMirror3DiskReplicaCount() const;

    bool GetThrottlingEnabled() const;
    bool GetThrottlingEnabledSSD() const;
    bool GetChangeThrottlingPolicyEnabled() const;
    ui32 GetThrottlingBurstPercentage() const;
    ui32 GetThrottlingMaxPostponedWeight() const;
    ui32 GetDefaultPostponedRequestWeight() const;
    TDuration GetThrottlingBoostTime() const;
    TDuration GetThrottlingBoostRefillTime() const;
    ui32 GetThrottlingSSDBoostUnits() const;
    ui32 GetThrottlingHDDBoostUnits() const;
    TDuration GetMaxThrottlerDelay() const;
    TDuration GetThrottlerStateWriteInterval() const;

    ui32 GetCompactionScoreThresholdForBackpressure() const;
    ui32 GetCompactionScoreLimitForBackpressure() const;
    ui32 GetCompactionScoreFeatureMaxValue() const;
    ui32 GetFreshByteCountThresholdForBackpressureHDD() const;
    [[nodiscard]] ui32 GetFreshByteCountThresholdForBackpressureSSD() const;
    ui32 GetFreshByteCountLimitForBackpressureHDD() const;
    [[nodiscard]] ui32 GetFreshByteCountLimitForBackpressureSSD() const;
    ui32 GetFreshByteCountFeatureMaxValue() const;
    ui64 GetCleanupQueueBytesThresholdForBackpressure() const;
    ui64 GetCleanupQueueBytesLimitForBackpressure() const;
    ui32 GetCleanupQueueBytesFeatureMaxValue() const;
    ui32 GetMaxWriteCostMultiplier() const;
    ui32 GetFreshByteCountHardLimitHDD() const;
    [[nodiscard]] ui32 GetFreshByteCountHardLimitSSD() const;
    ui64 GetFreshLogicalBlocksByteCountHardLimit() const;
    bool GetDiskSpaceScoreThrottlingEnabled() const;

    TDuration GetStatsUploadInterval() const;

    NCloud::NProto::EAuthorizationMode GetAuthorizationMode() const;

    TString GetHDDSystemChannelPoolKind() const;
    TString GetHDDLogChannelPoolKind() const;
    TString GetHDDIndexChannelPoolKind() const;
    TString GetHDDMixedChannelPoolKind() const;
    TString GetHDDMergedChannelPoolKind() const;
    TString GetHDDFreshChannelPoolKind() const;
    TString GetSSDSystemChannelPoolKind() const;
    TString GetSSDLogChannelPoolKind() const;
    TString GetSSDIndexChannelPoolKind() const;
    TString GetSSDMixedChannelPoolKind() const;
    TString GetSSDMergedChannelPoolKind() const;
    TString GetSSDFreshChannelPoolKind() const;
    TString GetHybridSystemChannelPoolKind() const;
    TString GetHybridLogChannelPoolKind() const;
    TString GetHybridIndexChannelPoolKind() const;
    TString GetHybridMixedChannelPoolKind() const;
    TString GetHybridMergedChannelPoolKind() const;
    TString GetHybridFreshChannelPoolKind() const;
    bool GetAllocateSeparateMixedChannels() const;
    bool GetPoolKindChangeAllowed() const;
    [[nodiscard]] ui32 GetMixedChannelsPercentageFromMerged() const;

    TString GetFolderId() const;

    ui32 GetChannelFreeSpaceThreshold() const;
    ui32 GetChannelMinFreeSpace() const;

    ui32 GetMinChannelCount() const;
    [[nodiscard]] ui32 GetFreshChannelCountSSD() const;
    [[nodiscard]] ui32 GetFreshChannelCountHDD() const;

    ui32 GetZoneBlockCount() const;
    ui32 GetHotZoneRequestCountFactor() const;
    ui32 GetColdZoneRequestCountFactor() const;

    bool GetWriteRequestBatchingEnabled() const;

    bool GetFreshChannelWriteRequestsEnabled() const;

    ui32 GetBlockListCacheSizePercentage() const;

    bool GetBlockDigestsEnabled() const;
    bool GetUseTestBlockDigestGenerator() const;
    ui32 GetDigestedBlocksPercentage() const;

    TDuration GetIndexStructuresConversionAttemptInterval() const;

    TDuration GetNonReplicatedDiskRecyclingPeriod() const;
    TDuration GetNonReplicatedDiskRepairTimeout() const;
    TDuration GetNonReplicatedDiskSwitchToReadOnlyTimeout() const;
    TDuration GetAgentRequestTimeout() const;

    TDuration GetNonReplicatedAgentMinTimeout() const;
    TDuration GetNonReplicatedAgentMaxTimeout() const;
    TDuration GetNonReplicatedAgentDisconnectRecoveryInterval() const;
    double GetNonReplicatedAgentTimeoutGrowthFactor() const;

    NProto::EVolumePreemptionType GetVolumePreemptionType() const;
    ui32 GetPreemptionPushPercentage() const;
    ui32 GetPreemptionPullPercentage() const;

    bool IsBalancerFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsIncrementalCompactionFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsMultipartitionVolumesFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsFreshChannelWriteRequestsFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsMixedIndexCacheV1FeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsBatchCompactionFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsBlobPatchingFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsUseRdmaFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsChangeThrottlingPolicyFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsReplaceDeviceFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsUseNonReplicatedHDDInsteadOfReplicatedFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    bool IsAddingUnconfirmedBlobsFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsEncryptionAtRestForDiskRegistryBasedDisksFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsRootKmsEncryptionForDiskRegistryBasedDisksFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsLaggingDevicesForMirror2DisksFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    [[nodiscard]] bool IsLaggingDevicesForMirror3DisksFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsEnableVhostDiscardForNewVolumesFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsEnableVhostDiscardOnVolumeRestartFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsFreshBlocksWriterFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsReadBlockMaskOnCompactionOptimizationFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsSplitCompactionTxFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsVerifyRecreatedBlobMetasOnCleanupFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsUseRecreatedBlobMetasOnCleanupFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsDynamicGarbageCompactionThrottlingFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsMixedBlocksFilterFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsCheckpointAwareCleanupFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsCompactionStatsTrackerFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsMixedBlocksCountCompactionSSDFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsMixedBlocksCountCompactionHDDFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    [[nodiscard]] bool IsMergedBlobsCompressionFeatureEnabled(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    TDuration GetMaxTimedOutDeviceStateDurationFeatureValue(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    TString GetSSDSystemChannelPoolKindFeatureValue(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    TString GetSSDLogChannelPoolKindFeatureValue(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    TString GetSSDIndexChannelPoolKindFeatureValue(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;
    TString GetSSDFreshChannelPoolKindFeatureValue(
        const TString& cloudId,
        const TString& folderId,
        const TString& diskId) const;

    ui32 GetDefaultTabletVersion() const;

    bool GetAcquireNonReplicatedDevices() const;

    ui32 GetNonReplicatedInflightLimit() const;
    TDuration GetMaxTimedOutDeviceStateDuration() const;

    ui32 GetMaxDisksInPlacementGroup() const;
    ui32 GetMaxPlacementPartitionCount() const;
    ui32 GetMaxDisksInPartitionPlacementGroup() const;

    ui32 GetMaxBrokenHddPlacementGroupPartitionsAfterDeviceRemoval() const;

    TDuration GetBrokenDiskDestructionDelay() const;

    TDuration GetAutomaticallyReplacedDevicesFreezePeriod() const;
    ui32 GetMaxAutomaticDeviceReplacementsPerHour() const;

    TDuration GetVolumeHistoryDuration() const;
    ui32 GetVolumeHistoryCacheSize() const;
    ui32 GetVolumeMetaHistoryDisplayedRecordLimit() const;

    ui64 GetBytesPerPartition() const;
    ui64 GetBytesPerPartitionSSD() const;
    ui32 GetBytesPerStripe() const;
    ui32 GetMaxPartitionsPerVolume() const;
    bool GetMultipartitionVolumesEnabled() const;

    TDuration GetNonReplicatedInfraTimeout() const;
    TDuration GetNonReplicatedInfraUnavailableAgentTimeout() const;

    TDuration GetNonReplicatedMinRequestTimeoutSSD() const;
    TDuration GetNonReplicatedMaxRequestTimeoutSSD() const;
    TDuration GetNonReplicatedMinRequestTimeoutHDD() const;
    TDuration GetNonReplicatedMaxRequestTimeoutHDD() const;

    TDuration GetDeletedCheckpointHistoryLifetime() const;
    bool GetNonReplicatedMigrationStartAllowed() const;
    bool GetNonReplicatedVolumeMigrationDisabled() const;
    [[nodiscard]] bool GetVolumeHealthNotificationEnabled() const;
    ui32 GetMigrationIndexCachingInterval() const;
    ui32 GetMaxMigrationBandwidth() const;
    ui32 GetMaxMigrationIoDepth() const;
    ui32 GetExpectedDiskAgentSize() const;
    ui32 GetMaxNonReplicatedDeviceMigrationsInProgress() const;
    ui32 GetMaxNonReplicatedDeviceMigrationPercentageInProgress() const;
    ui32 GetMaxNonReplicatedDeviceMigrationBatchSize() const;

    bool GetMirroredMigrationStartAllowed() const;

    bool GetOptimizeForShortRanges() const;

    bool GetUserDataDebugDumpAllowed() const;

    bool GetRunV2SoftGcAtStartup() const;

    TDuration GetPlacementGroupAlertPeriod() const;

    bool GetEnableLoadActor() const;

    ui64 GetCpuMatBenchNsSystemThreshold() const;
    ui64 GetCpuMatBenchNsUserThreshold() const;
    ui32 GetCpuLackThreshold() const;
    TDuration GetInitialPullDelay() const;

    ui32 GetLogicalUsedBlocksUpdateBlockCount() const;

    bool GetDumpBlockCommitIdsIntoProfileLog() const;
    bool GetDumpBlobUpdatesIntoProfileLog() const;

    bool GetEnableConversionIntoMixedIndexV2() const;

    ui32 GetStatsUploadDiskCount() const;
    ui32 GetStatsUploadMaxRowsPerTx() const;
    TDuration GetStatsUploadRetryTimeout() const;

    bool GetRemoteMountOnly() const;
    ui32 GetMaxLocalVolumes() const;

    [[nodiscard]] TDuration GetEnsureDiskRegistryStateIntegrityInterval() const;
    TDuration GetDiskRegistryVolumeConfigUpdatePeriod() const;
    bool GetDiskRegistryAlwaysAllocatesLocalDisks() const;
    bool GetDiskRegistryCleanupConfigOnRemoveHost() const;
    TDuration GetReassignRequestRetryTimeout() const;
    ui32 GetReassignChannelsPercentageThreshold() const;
    ui32 GetReassignMixedChannelsPercentageThreshold() const;
    bool GetReassignSystemChannelsImmediately() const;
    ui32 GetReassignFreshChannelsPercentageThreshold() const;

    TString GetCommonSSDPoolKind() const;
    ui64 GetMaxSSDGroupWriteBandwidth() const;
    ui64 GetMaxSSDGroupReadBandwidth() const;
    ui64 GetMaxSSDGroupWriteIops() const;
    ui64 GetMaxSSDGroupReadIops() const;

    TString GetCommonHDDPoolKind() const;
    ui64 GetMaxHDDGroupWriteBandwidth() const;
    ui64 GetMaxHDDGroupReadBandwidth() const;
    ui64 GetMaxHDDGroupWriteIops() const;
    ui64 GetMaxHDDGroupReadIops() const;

    TString GetCommonOverlayPrefixPoolKind() const;

    bool GetMixedIndexCacheV1Enabled() const;
    ui32 GetMixedIndexCacheV1SizeSSD() const;

    ui32 GetMaxReadBlobErrorsBeforeSuicide() const;
    ui32 GetMaxWriteBlobErrorsBeforeSuicide() const;

    bool GetRejectMountOnAddClientTimeout() const;

    TDuration GetNonReplicatedVolumeNotificationTimeout() const;

    TDuration GetCoolDownTimeoutBeforeSecureErase() const;
    TDuration GetNonReplicatedSecureEraseTimeout() const;
    ui32 GetMaxDevicesToErasePerDeviceNameForDefaultPoolKind() const;
    ui32 GetMaxDevicesToErasePerDeviceNameForLocalPoolKind() const;
    ui32 GetMaxDevicesToErasePerDeviceNameForGlobalPoolKind() const;

    TString GetTabletBootInfoBackupFilePath() const;
    [[nodiscard]] TString GetGoldenTabletBootInfoBackupFilePath() const;
    bool GetHiveProxyFallbackMode() const;
    [[nodiscard]] bool GetEnableHiveProxyRuntimeFallback() const;
    TString GetPathDescriptionBackupFilePath() const;
    bool GetUseBinaryFormatForPathDescriptionBackup() const;
    bool GetUseBinaryFormatForTabletBootInfoBackup() const;
    bool GetSSProxyFallbackMode() const;
    bool GetUseSchemeCache() const;
    bool GetDontPassSchemeShardDirWhenRegisteringNodeInEmergencyMode() const;

    ui32 GetRdmaTargetPort() const;
    bool GetUseNonreplicatedRdmaActor() const;
    bool GetUseRdma() const;

    bool GetNonReplicatedDontSuspendDevices() const;
    bool GetQueryAvailableStorageForResumingDevicesEnabled() const;
    TDuration GetAddClientRetryTimeoutIncrement() const;

    void Dump(IOutputStream& out) const;
    void DumpHtml(IOutputStream& out) const;

    ui32 GetDiskRegistrySplitTransactionCounter() const;

    TDuration GetDiskRegistryBackupPeriod() const;
    TString GetDiskRegistryBackupDirPath() const;
    TString GetSystemTabletBackupDirPath() const;

    ui32 GetMaxNonReplicatedDiskDeallocationRequests() const;

    TDuration GetDiskRegistryMetricsCachePeriod() const;

    TString GetDiskRegistryCountersHost() const;

    TDuration GetBalancerActionDelayInterval() const;

    bool GetUseMirrorResync() const;
    bool GetForceMirrorResync() const;
    ui32 GetResyncIndexCachingInterval() const;
    TDuration GetResyncAfterClientInactivityInterval() const;
    NProto::EResyncPolicy GetAutoResyncPolicy() const;
    NProto::EResyncPolicy GetForceResyncPolicy() const;
    TDuration GetResyncNextRangeInterval() const;
    bool GetOptimizeFastPathReadsOnResync() const;
    ui32 GetMirrorReadReplicaCount() const;

    TString GetManuallyPreemptedVolumesFile() const;
    TDuration GetManuallyPreemptedVolumeLivenessCheckPeriod() const;
    bool GetDisableManuallyPreemptedVolumesTracking() const;

    TDuration GetPingMetricsHalfDecayInterval() const;

    bool GetDisableStartPartitionsForGc() const;

    bool GetAddingUnconfirmedBlobsEnabled() const;

    ui32 GetBlobCompressionRate() const;
    TString GetBlobCompressionCodec() const;
    bool GetVerifyBlobCompressionMetadata() const;

    bool GetSerialNumberValidationEnabled() const;

    TVector<TString> GetKnownSpareNodes() const;
    ui32 GetSpareNodeProbability() const;
    [[nodiscard]] i32 GetSystemTabletsPriority() const;

    ui32 GetDeviceOperationTrackingFrequency() const;

    bool GetRejectLateRequestsAtDiskAgentEnabled() const;
    bool GetAssignIdToWriteAndZeroRequestsEnabled() const;

    TDuration GetAgentListExpiredParamsCleanupInterval() const;

    ui64 GetTenantHiveTabletId() const;

    bool GetUseShadowDisksForNonreplDiskCheckpoints() const;

    ui64 GetDiskPrefixLengthWithBlockChecksumsInBlobs() const;
    bool GetCheckBlockChecksumsInBlobsUponRead() const;

    bool GetConfigsDispatcherServiceEnabled() const;

    TDuration GetCachedAcquireRequestLifetime() const;

    ui32 GetUnconfirmedBlobCountHardLimit() const;

    TString GetCachedDiskAgentConfigPath() const;
    TString GetCachedDiskAgentSessionsPath() const;

    bool GetUseDirectCopyRange() const;
    ui32 GetMaxShadowDiskFillBandwidth() const;
    ui32 GetMaxShadowDiskFillIoDepth() const;
    ui32 GetBackgroundOperationsTotalBandwidth() const;

    TDuration GetMinAcquireShadowDiskRetryDelayWhenBlocked() const;
    TDuration GetMaxAcquireShadowDiskRetryDelayWhenBlocked() const;
    TDuration GetMinAcquireShadowDiskRetryDelayWhenNonBlocked() const;
    TDuration GetMaxAcquireShadowDiskRetryDelayWhenNonBlocked() const;
    TDuration GetMaxAcquireShadowDiskTotalTimeoutWhenBlocked() const;
    TDuration GetMaxAcquireShadowDiskTotalTimeoutWhenNonBlocked() const;

    TDuration GetWaitDependentDisksRetryRequestDelay() const;

    TDuration GetServiceSelfPingInterval() const;

    bool GetDataScrubbingEnabled() const;
    bool GetResyncRangeAfterScrubbing() const;
    TDuration GetScrubbingInterval() const;
    TDuration GetScrubbingChecksumMismatchTimeout() const;
    ui64 GetScrubbingBandwidth() const;
    ui64 GetMaxScrubbingBandwidth() const;
    ui64 GetMinScrubbingBandwidth() const;
    bool GetAutomaticallyEnableBufferCopyingAfterChecksumMismatch() const;
    bool GetDisableUsingIntermediateWriteBuffer() const;
    NProto::EResyncPolicy GetScrubbingResyncPolicy() const;

    bool GetOptimizeVoidBuffersTransferForReadsEnabled() const;

    ui32 GetVolumeHistoryCleanupItemCount() const;
    TVector<TString> GetDestructionAllowedOnlyForDisksWithIdPrefixes() const;

    TDuration GetIdleAgentDeployByCmsDelay() const;
    TDuration GetDiskRegistryDisksNotificationTimeout() const;

    bool GetAllowLiteDiskReallocations() const;

    TString GetNodeRegistrationToken() const;
    ui32 GetNodeRegistrationMaxAttempts() const;
    TDuration GetNodeRegistrationTimeout() const;
    TDuration GetNodeRegistrationErrorTimeout() const;
    TString GetNodeType() const;
    TString GetNodeRegistrationRootCertsFile() const;
    TCertificate GetNodeRegistrationCert() const;
    bool GetNodeRegistrationUseSsl() const;

    [[nodiscard]] bool GetLaggingDevicesForMirror2DisksEnabled() const;
    [[nodiscard]] bool GetLaggingDevicesForMirror3DisksEnabled() const;
    [[nodiscard]] TDuration GetLaggingDeviceTimeoutThreshold() const;
    [[nodiscard]] TDuration GetLaggingDevicePingInterval() const;
    [[nodiscard]] ui32 GetLaggingDeviceMaxMigrationBandwidth() const;
    [[nodiscard]] ui32 GetLaggingDeviceMaxMigrationIoDepth() const;
    [[nodiscard]] bool GetResyncAfterLaggingAgentMigration() const;
    [[nodiscard]] bool GetMultiAgentWriteEnabled() const;
    [[nodiscard]] ui32 GetMultiAgentWriteRequestSizeThreshold() const;
    [[nodiscard]] TDuration GetNetworkForwardingTimeout() const;

    NCloud::NProto::TConfigDispatcherSettings GetConfigDispatcherSettings() const;

    [[nodiscard]] TDuration GetBlobStorageAsyncRequestTimeoutHDD() const;
    [[nodiscard]] TDuration GetBlobStorageAsyncRequestTimeoutSSD() const;

    [[nodiscard]] bool GetEncryptionAtRestForDiskRegistryBasedDisksEnabled() const;
    [[nodiscard]] bool GetRootKmsEncryptionForDiskRegistryBasedDisksEnabled() const;

    [[nodiscard]] bool GetDisableFullPlacementGroupCountCalculation() const;
    [[nodiscard]] double GetDiskRegistryInitialAgentRejectionThreshold() const;
    [[nodiscard]] bool GetEnableToChangeStatesFromDiskRegistryMonpage() const;
    [[nodiscard]] bool
    GetEnableToChangeErrorStatesFromDiskRegistryMonpage() const;

    [[nodiscard]] bool GetCalculateSplittedUsedQuotaMetric() const;

    bool GetYdbViewerServiceEnabled() const;

    [[nodiscard]] bool GetNonReplicatedVolumeDirectAcquireEnabled() const;
    [[nodiscard]] TDuration GetDestroyVolumeTimeout() const;

    ui32 GetCompactionMergedBlobThresholdHDD() const;

    [[nodiscard]] ui32 GetBSGroupsPerChannelToWarmup() const;
    [[nodiscard]] TDuration GetWarmupBSGroupConnectionsTimeout() const;
    [[nodiscard]] bool GetAllowAdditionalSystemTablets() const;

    [[nodiscard]] ui32 GetCheckRangeMaxRangeSize() const;

    [[nodiscard]] bool GetDisableZeroBlocksThrottlingForYDBBasedDisks() const;
    [[nodiscard]] bool GetLocalDiskAsyncDeallocationEnabled() const;

    [[nodiscard]] bool GetDoNotStopVolumeTabletOnLockLost() const;

    [[nodiscard]] TVector<NProto::TLinkedDiskFillBandwidth>
    GetLinkedDiskFillBandwidth() const;

    [[nodiscard]] TDuration GetLoadConfigsFromCmsRetryMinDelay() const;
    [[nodiscard]] TDuration GetLoadConfigsFromCmsRetryMaxDelay() const;
    [[nodiscard]] TDuration GetLoadConfigsFromCmsTotalTimeout() const;

    [[nodiscard]] ui32 GetMaxCompactionRangesLoadingPerTx() const;
    [[nodiscard]] ui32 GetMaxOutOfOrderCompactionMapChunksInflight() const;

    [[nodiscard]] TDuration GetPartitionBootTimeout() const;

    [[nodiscard]] ui64 GetDirectWriteBandwidthQuota() const;

    [[nodiscard]] bool GetUsePullSchemeForVolumeStatistics() const;

    [[nodiscard]] TDuration GetInitialRetryDelayForServiceRequests() const;
    [[nodiscard]] TDuration GetMaxRetryDelayForServiceRequests() const;

    [[nodiscard]] bool GetVolumeThrottlingManagerEnabled() const;
    [[nodiscard]] TDuration
    GetVolumeThrottlingManagerNotificationPeriodSeconds() const;

    [[nodiscard]] TDuration GetRetryAcquireReleaseDiskInitialDelay() const;
    [[nodiscard]] TDuration GetRetryAcquireReleaseDiskMaxDelay() const;

    [[nodiscard]] bool
    GetNonReplicatedVolumeAcquireDiskAfterAddClientEnabled() const;

    [[nodiscard]] TDuration GetTrimFreshLogTimeout() const;
    [[nodiscard]] TDuration GetCollectGarbageTimeoutSSD() const;
    [[nodiscard]] TDuration GetCollectGarbageTimeoutHDD() const;

    [[nodiscard]] bool GetLimitMirrorDisksDeviceReplacementsPerRowEnabled() const;

    [[nodiscard]] bool GetEnableDataIntegrityValidationForYdbBasedDisks() const;

    [[nodiscard]] ui64 GetHiveLocalServiceCpuResourceLimit() const;
    [[nodiscard]] ui64 GetHiveLocalServiceMemoryResourceLimit() const;
    [[nodiscard]] ui64 GetHiveLocalServiceNetworkResourceLimit() const;

    [[nodiscard]] TDuration GetDynamicNodeRegistrationTimeout() const;

    [[nodiscard]] bool GetComputeDigestForEveryBlockOnCompaction() const;

    [[nodiscard]] bool GetAttachDetachPathsEnabled() const;

    [[nodiscard]] bool GetDiskRegistryDeviceStateCountersEnabled() const;

    [[nodiscard]] NProto::ENonreplAllocationPolicy GetNonreplAllocationPolicy() const;

    [[nodiscard]] bool GetSendLocalTabletMetricsToHiveEnabled() const;

    [[nodiscard]] bool GetEnableVhostDiscardForNewVolumes() const;

    [[nodiscard]] bool GetEnableVhostDiscardOnVolumeRestart() const;

    [[nodiscard]] ui32 GetTabletExecutorRejectionThreshold() const;

    [[nodiscard]] TDuration GetVolumeProxyPipeInactivityTimeout() const;

    [[nodiscard]] bool GetBaseDiskPipeKeepAliveEnabled() const;

    [[nodiscard]] bool GetFreshChannelZeroRequestsEnabled() const;

    [[nodiscard]] TDuration GetAttachDetachPathRequestTimeout() const;

    [[nodiscard]] TDuration GetResourceMetricsUpdateInterval() const;

    [[nodiscard]] bool GetSendErrorOnAddClientConflict() const;

    [[nodiscard]] NProto::TShapingThrottlerConfig GetShapingThrottlerConfig() const;

    [[nodiscard]] bool GetFreshBlocksWriterEnabled() const;

    [[nodiscard]] ui64 GetMaxInflightAttachDetachPathRequestsProcessing() const;
    [[nodiscard]] ui32 GetMaxInFlightCmsRequests() const;

    [[nodiscard]] NProto::EOverlappingRequestsPolicy
    GetOverlappingRequestsPolicy() const;

    [[nodiscard]] NProto::ERequestSplitterPolicy
    GetRequestSplitterPolicy() const;

    [[nodiscard]] TPoolKindToMediaKindMapping
    GetPoolKindToMediaKindMapping() const;

    [[nodiscard]] ui64 GetVolumeBalancerMaxInProgress() const;

    [[nodiscard]] bool GetReadBlockMaskOnCompactionOptimizationEnabled() const;

    [[nodiscard]] bool GetSplitCompactionTxEnabled() const;

    [[nodiscard]] bool GetVolumeBalancerGentlePreemptionEnabled() const;

    [[nodiscard]] TDuration GetVolumeBalancerGentlePreemptionTimeout() const;

    [[nodiscard]] ui64 GetSplitByCompactionRangeMaxBlobCount() const;

    [[nodiscard]] bool GetVerifyRecreatedBlobMetasOnCleanup() const;

    [[nodiscard]] bool GetUseRecreatedBlobMetasOnCleanup() const;

    [[nodiscard]] bool GetAllowGentlePreemptionForRebindVolumesAction() const;

    [[nodiscard]] bool GetMixedBlocksFilterEnabled() const;

    [[nodiscard]] bool GetWaitForFreshWritesBeforeFlushEnabled() const;

    [[nodiscard]] ui64 GetMixedBlocksFilterRangesToLoadPerTx() const;

    [[nodiscard]] TDuration GetMixedBlocksFilterAllowedCpuTimePerSecond() const;

    [[nodiscard]] bool GetCheckpointAwareCleanupEnabled() const;

    [[nodiscard]] bool GetExtendedBlobCountersEnabled() const;

    [[nodiscard]] bool GetMixedBlocksCountCompactionEnabledHDD() const;

    [[nodiscard]] bool GetMixedBlocksCountCompactionEnabledSSD() const;

    [[nodiscard]] ui64 GetMixedBlocksCompactionMinUsedBytesHDD() const;

    [[nodiscard]] ui64 GetMixedBlocksCompactionMinUsedBytesSSD() const;

    [[nodiscard]] ui32 GetMixedBytesCountCompactionThresholdHDD() const;

    [[nodiscard]] ui32 GetMixedBytesCountCompactionThresholdSSD() const;

    [[nodiscard]] ui32 GetMixedBlocksCountCompactionRangeCountPerRun() const;

    [[nodiscard]] ui64 GetMixedBlocksCompactionThresholdPercentageSSD() const;

    [[nodiscard]] ui64 GetMixedBlocksCompactionThresholdPercentageHDD() const;

    [[nodiscard]] bool GetCompactionStatsTrackerEnabled() const;

    [[nodiscard]] ui64 GetMixedBlocksCompactionMinStoredBytesSSD() const;

    [[nodiscard]] ui64 GetMixedBlocksCompactionMinStoredBytesHDD() const;

    [[nodiscard]] bool GetMixedBlocksCompactionByteCountersEnabled() const;

    [[nodiscard]] bool GetIgnorePartitionCountInMaxBlobsPerRange() const;

    [[nodiscard]] bool GetVolumeBalancerEnabled() const;

    [[nodiscard]] bool
    GetDiskRegistryBreakDevicesOnRemoveUnavailableHost() const;

    [[nodiscard]] bool GetVolumeBalancerAutoWarningEnabled() const;
    [[nodiscard]] ui32 GetVolumeBalancerSufferCountThreshold() const;
    [[nodiscard]] ui32 GetVolumeBalancerWarningSampleCount() const;
    [[nodiscard]] bool GetVolumeBalancerSkipPushBasedOnLoad() const;
    [[nodiscard]] ui32 GetVolumeBalancerMinLoadPercentage() const;

    [[nodiscard]] bool GetMergedBlobsCompressionEnabled() const;
    [[nodiscard]] ui64 GetMergedBlobsCompressionChunkSize() const;
    [[nodiscard]] ui64 GetMergedBlobsCompressionMinSavingsPercent() const;
    [[nodiscard]] TVector<ui32> GetHugeBlobSlotSizes() const;
    [[nodiscard]] ui32 GetMinHugeBlobPartSizeSSD() const;
    [[nodiscard]] ui32 GetMinHugeBlobPartSizeHDD() const;
};

ui64 GetAllocationUnit(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind mediaKind);

// Fresh blocks byte count that triggers flush in partition v1.
[[nodiscard]] ui32 GetFlushThreshold(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind mediaKind,
    ui64 partitionByteCount);

void AdaptNodeRegistrationParams(
    const TString& overriddenNodeType,
    const NProto::TServerConfig& serverConfig,
    NProto::TStorageServiceConfig& storageConfig);

TLinkedDiskFillBandwidth GetLinkedDiskFillBandwidth(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind leaderMediaKind,
    NCloud::NProto::EStorageMediaKind followerMediaKind);

}   // namespace NCloud::NBlockStore::NStorage
