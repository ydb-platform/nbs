#pragma once

#include "public.h"

#include <cloud/filestore/config/storage.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/libs/features/public.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TCertificate
{
    TString CertFile;
    TString CertPrivateKeyFile;
};

////////////////////////////////////////////////////////////////////////////////

class TStorageConfig
{
private:
    NProto::TStorageConfig ProtoConfig;

    NFeatures::TFeaturesConfig FeaturesConfig;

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

        explicit TValueByName(const TString& value)
            : Status(ENameStatus::FoundInProto)
            , Value(value)
        {}
    };

    TStorageConfig(const NProto::TStorageConfig& config = {})
        : ProtoConfig(config)
    {}

    void SetFeaturesConfig(NFeatures::TFeaturesConfig featuresConfig);

    NProto::TError SetCloudFolderEntity(
        const TString& cloudId,
        const TString& folderId,
        const TString& entityId);

    TStorageConfig(const TStorageConfig&) = default;

    void Merge(const NProto::TStorageConfig& storageConfig);
    void Reset(const NProto::TStorageConfig& storageConfig);

    TValueByName GetValueByName(const TString& fieldName) const;

    TString GetSchemeShardDir() const;

    ui32 GetPipeClientRetryCount() const;
    TDuration GetPipeClientMinRetryTime() const;
    TDuration GetPipeClientMaxRetryTime() const;

    bool GetTabletDirectRdmaEnabled() const;

    TDuration GetEstablishSessionTimeout() const;
    TDuration GetIdleSessionTimeout() const;
    ui32 GetMaxDeleteSessionHandlesPerTx() const;

    ui32 GetWriteBlobThreshold() const;

    ui32 GetMaxBlobSize() const;

    ui32 GetFlushThreshold() const;
    ui32 GetCleanupThreshold() const;
    ui32 GetCleanupThresholdAverage() const;
    ui32 GetCleanupCpuThrottlingThresholdPercentage() const;
    bool GetCalculateCleanupScoreBasedOnUsedBlocksCount() const;
    bool GetNewCleanupEnabled() const;
    ui32 GetCompactionThreshold() const;
    ui32 GetGarbageCompactionThreshold() const;
    ui32 GetCompactionThresholdAverage() const;
    ui32 GetGarbageCompactionThresholdAverage() const;
    ui32 GetCompactRangeGarbagePercentageThreshold() const;
    ui32 GetCompactRangeAverageBlobSizeThreshold() const;
    bool GetNewCompactionEnabled() const;
    bool GetUseMixedBlocksInsteadOfAliveBlocksInCompaction() const;
    ui32 GetCollectGarbageThreshold() const;
    ui64 GetFlushBytesThreshold() const;
    ui32 GetFlushBytesItemCountThreshold() const;
    bool GetFlushBytesByItemCountEnabled() const;
    ui32 GetMaxDeleteGarbageBlobsPerTx() const;
    ui32 GetLoadedCompactionRangesPerTx() const;

    ui32 GetFlushThresholdForBackpressure() const;
    ui32 GetCleanupThresholdForBackpressure() const;
    ui32 GetCompactionThresholdForBackpressure() const;
    ui64 GetFlushBytesThresholdForBackpressure() const;
    ui64 GetFlushBytesItemCountThresholdForBackpressure() const;
    ui64 GetCollectGarbageThresholdForBackpressure() const;
    ui32 GetBackpressureThresholdPercentageForBackgroundOpsPriority() const;

    TString GetHDDSystemChannelPoolKind() const;
    TString GetHDDLogChannelPoolKind() const;
    TString GetHDDIndexChannelPoolKind() const;
    TString GetHDDFreshChannelPoolKind() const;
    TString GetHDDMixedChannelPoolKind() const;

    TString GetSSDSystemChannelPoolKind() const;
    TString GetSSDLogChannelPoolKind() const;
    TString GetSSDIndexChannelPoolKind() const;
    TString GetSSDFreshChannelPoolKind() const;
    TString GetSSDMixedChannelPoolKind() const;

    TString GetHybridSystemChannelPoolKind() const;
    TString GetHybridLogChannelPoolKind() const;
    TString GetHybridIndexChannelPoolKind() const;
    TString GetHybridFreshChannelPoolKind() const;
    TString GetHybridMixedChannelPoolKind() const;

    ui32 GetAllocationUnitSSD() const;
    ui32 GetSSDUnitReadBandwidth() const;
    ui32 GetSSDUnitWriteBandwidth() const;
    ui32 GetSSDMaxReadBandwidth() const;
    ui32 GetSSDMaxWriteBandwidth() const;
    ui32 GetSSDUnitReadIops() const;
    ui32 GetSSDUnitWriteIops() const;
    ui32 GetSSDMaxReadIops() const;
    ui32 GetSSDMaxWriteIops() const;
    bool GetSSDThrottlingEnabled() const;
    TDuration GetSSDBoostTime() const;
    TDuration GetSSDBoostRefillTime() const;
    ui32 GetSSDUnitBoost() const;
    ui32 GetSSDBurstPercentage() const;
    ui32 GetSSDDefaultPostponedRequestWeight() const;
    ui32 GetSSDMaxPostponedWeight() const;
    ui32 GetSSDMaxWriteCostMultiplier() const;
    TDuration GetSSDMaxPostponedTime() const;
    ui32 GetSSDMaxPostponedCount() const;

    ui32 GetSSDMaxBlobsPerRange() const;
    ui32 GetSSDV2MaxBlobsPerRange() const;

    ui32 GetAllocationUnitHDD() const;
    ui32 GetHDDUnitReadBandwidth() const;
    ui32 GetHDDUnitWriteBandwidth() const;
    ui32 GetHDDMaxReadBandwidth() const;
    ui32 GetHDDMaxWriteBandwidth() const;
    ui32 GetHDDUnitReadIops() const;
    ui32 GetHDDUnitWriteIops() const;
    ui32 GetHDDMaxReadIops() const;
    ui32 GetHDDMaxWriteIops() const;
    bool GetHDDThrottlingEnabled() const;
    TDuration GetHDDBoostTime() const;
    TDuration GetHDDBoostRefillTime() const;
    ui32 GetHDDUnitBoost() const;
    ui32 GetHDDBurstPercentage() const;
    ui32 GetHDDDefaultPostponedRequestWeight() const;
    ui32 GetHDDMaxPostponedWeight() const;
    ui32 GetHDDMaxWriteCostMultiplier() const;
    TDuration GetHDDMaxPostponedTime() const;
    ui32 GetHDDMaxPostponedCount() const;

    ui32 GetHDDMediaKindOverride() const;
    ui32 GetMinChannelCount() const;
    ui32 GetMaxUsedDataChannelCount() const;

    ui32 GetMaxResponseBytes() const;
    ui32 GetMaxResponseEntries() const;
    ui32 GetMaxBytesMultiplier() const;
    NProto::EListNodesSizeMode GetListNodesSizeMode() const;
    bool GetUseListNodesInternal() const;

    ui32 GetDefaultNodesLimit() const;
    ui32 GetSizeToNodesRatio() const;
    static ui32 GetDefaultSizeToNodesRatio();

    bool GetDisableLocalService() const;

    ui32 GetDupCacheEntryCount() const;

    bool GetEnableCollectGarbageAtStart() const;

    bool GetThrottlingEnabled() const;

    TString GetTabletBootInfoBackupFilePath() const;
    bool GetUseBinaryFormatForTabletBootInfoBackup() const;
    bool GetHiveProxyFallbackMode() const;
    TString GetSystemTabletBackupDirPath() const;

    [[nodiscard]] i32 GetSystemTabletsPriority() const;

    TDuration GetCompactionRetryTimeout() const;

    ui32 GetReassignChannelsPercentageThreshold() const;

    ui32 GetCpuLackThreshold() const;

    ui32 GetSessionHistoryEntryCount() const;

    ui64 GetTenantHiveTabletId() const;

    TString GetFolderId() const;
    NCloud::NProto::EAuthorizationMode GetAuthorizationMode() const;

    bool GetTwoStageReadEnabled() const;
    ui32 GetTwoStageReadThreshold() const;
    bool GetThreeStageWriteEnabled() const;
    ui32 GetThreeStageWriteThreshold() const;
    bool GetUnalignedThreeStageWriteEnabled() const;
    bool GetWriteDataZeroBlockStatsEnabled() const;
    TDuration GetEntryTimeout() const;
    TDuration GetRegularFileEntryTimeout() const;
    TDuration GetNegativeEntryTimeout() const;
    TDuration GetAttrTimeout() const;
    TDuration GetXAttrCacheTimeout() const;
    ui32 GetXAttrCacheLimit() const;
    ui32 GetNodeRefCacheLimit() const;
    ui32 GetNodeAttrsCacheLimit() const;
    ui32 GetPreferredBlockSizeMultiplier() const;

    ui32 GetMaxOutOfOrderCompactionMapLoadRequestsInQueue() const;

    bool GetConfigsDispatcherServiceEnabled() const;

    ui32 GetMaxBackpressureErrorsBeforeSuicide() const;
    TDuration GetMaxBackpressurePeriodBeforeSuicide() const;

    TDuration GetGenerateBlobIdsReleaseCollectBarrierTimeout() const;

    ui32 GetReadAheadCacheMaxNodes() const;
    ui32 GetReadAheadCacheMaxResultsPerNode() const;
    ui32 GetReadAheadCacheRangeSize() const;
    ui32 GetReadAheadMaxGapPercentage() const;
    ui32 GetReadAheadCacheMaxHandlesPerNode() const;

    ui32 GetNodeIndexCacheMaxNodes() const;

    NProto::EBlobIndexOpsPriority GetBlobIndexOpsPriority() const;
    TDuration GetEnqueueBlobIndexOpIfNeededScheduleInterval() const;

    bool GetAllowFileStoreForceDestroy() const;
    bool GetAllowFileStoreDestroyWithOrphanSessions() const;

    ui64 GetTrimBytesItemCount() const;

    ui32 GetMaxZeroCompactionRangesToDeletePerTx() const;

    bool GetInMemoryIndexCacheEnabled() const;
    ui64 GetInMemoryIndexCacheNodesCapacity() const;
    ui64 GetInMemoryIndexCacheNodesToNodesCapacityRatio() const;
    ui64 GetInMemoryIndexCacheNodeAttrsCapacity() const;
    ui64 GetInMemoryIndexCacheNodesToNodeAttrsCapacityRatio() const;
    ui64 GetInMemoryIndexCacheNodeRefsCapacity() const;
    ui64 GetInMemoryIndexCacheNodesToNodeRefsCapacityRatio() const;
    ui64 GetInMemoryIndexCacheNodeRefsExhaustivenessCapacity() const;
    bool GetInMemoryIndexCacheLoadOnTabletStart() const;
    bool GetInMemoryIndexCacheNodeRefsLoadOnTabletStartInShards() const;
    ui64 GetInMemoryIndexCacheLoadOnTabletStartRowsPerTx() const;
    TDuration GetInMemoryIndexCacheLoadSchedulePeriod() const;
    bool GetUseUnlimitedBTreeNodeRefsCacheInMainTablet() const;
    bool GetUseUnlimitedBTreeNodeRefsCacheInShards() const;

    bool GetAsyncDestroyHandleEnabled() const;
    bool GetAsyncDestroyReadOnlyHandleEnabled() const;
    bool GetAsyncCreateHandleEnabled() const;
    bool GetTabletUnsafeAsyncReadOnlyCreateHandleEnabled() const;
    bool GetTabletUnsafeAsyncDestroyHandleEnabled() const;
    TDuration GetAsyncHandleOperationIdlePeriod() const;
    TDuration GetAsyncHandleOperationDrainPeriod() const;
    ui32 GetAsyncHandleOperationBatchSize() const;

    TDuration GetUnconfirmedCreateHandleGraceTimeout() const;
    ui64 GetMaxDeferredNodeDestructionCount() const;
    ui32 GetMaxDeferredNodeDestructionsPerTx() const;

    void Dump(IOutputStream& out) const;
    void DumpHtml(IOutputStream& out) const;
    void DumpOverridesHtml(IOutputStream& out) const;

    TString GetNodeRegistrationToken() const;
    TString GetNodeType() const;
    TString GetNodeRegistrationRootCertsFile() const;
    TCertificate GetNodeRegistrationCert() const;
    ui32 GetNodeRegistrationMaxAttempts() const;
    TDuration GetNodeRegistrationTimeout() const;
    TDuration GetNodeRegistrationErrorTimeout() const;
    bool GetNodeRegistrationUseSsl() const;

    ui32 GetBlobCompressionRate() const;
    TString GetBlobCompressionCodec() const;
    ui32 GetBlobCompressionChunkSize() const;
    bool GetBlobCompressionEnabled() const;
    ui32 GetBlobCompressionMinSavedPercent() const;
    ui32 GetBlobCompressionMinBlobSize() const;

    ui32 GetNonNetworkMetricsBalancingFactor() const;

    const NProto::TStorageConfig& GetStorageConfigProto() const;

    const NProto::TStorageConfig::TFilestoreAliases& GetFilestoreAliases() const;
    const TString* FindFileSystemIdByAlias(const TString& alias) const;

    ui32 GetChannelFreeSpaceThreshold() const;
    ui32 GetChannelMinFreeSpace() const;

    ui32 GetMaxFileBlocks() const;
    bool GetLargeDeletionMarkersEnabled() const;
    ui64 GetLargeDeletionMarkerBlocks() const;
    ui64 GetLargeDeletionMarkersThreshold() const;
    ui64 GetLargeDeletionMarkersCleanupThreshold() const;
    ui64 GetLargeDeletionMarkersThresholdForBackpressure() const;

    bool GetMultipleStageRequestThrottlingEnabled() const;

    NCloud::NProto::TConfigDispatcherSettings GetConfigDispatcherSettings() const;

    TString GetPathDescriptionBackupFilePath() const;

    TVector<TString> GetDestroyFilestoreDenyList() const;

    bool GetSSProxyFallbackMode() const;

    bool GetTwoStageReadDisabledForHDD() const;
    bool GetThreeStageWriteDisabledForHDD() const;

    bool GetAutomaticShardCreationEnabled() const;
    ui64 GetShardAllocationUnit() const;
    ui64 GetAutomaticallyCreatedShardSize() const;

    ui64 GetShardBalancerDesiredFreeSpaceReserve() const;
    ui64 GetShardBalancerMinFreeSpaceReserve() const;
    NProto::EShardBalancerPolicy GetShardBalancerPolicy() const;
    ui64 GetShardBalancerPrecisionBytes() const;
    ui32 GetShardsPerDirectoryCount() const;

    bool GetDirectoryCreationInShardsEnabled() const;
    TString GetControlNamespaceDirName() const;
    bool GetControlNamespaceDevInternalsEnabled() const;

    ui32 GetMaxShardManagementRequestsInFlight() const;

    bool GetGuestWriteBackCacheEnabled() const;
    ui64 GetMixedBlocksOffloadedRangesCapacity() const;

    bool GetYdbViewerServiceEnabled() const;

    bool GetGuestPageCacheDisabled() const;
    bool GetExtendedAttributesDisabled() const;

    bool GetServerWriteBackCacheEnabled() const;
    ui64 GetServerWriteBackCacheStateFileSize() const;
    bool GetServerWriteBackCacheFlushWritesInParallelEnabled() const;

    bool GetGuestKeepCacheAllowed() const;
    bool GetAvailabilityTrackingEnabled() const;
    TDuration GetAvailabilityTrackingInterval() const;
    NProto::EGuestCachingType GetGuestCachingType() const;
    ui64 GetSessionHandleOffloadedStatsCapacity() const;

    [[nodiscard]] TDuration GetLoadConfigsFromCmsRetryMinDelay() const;
    [[nodiscard]] TDuration GetLoadConfigsFromCmsRetryMaxDelay() const;
    [[nodiscard]] TDuration GetLoadConfigsFromCmsTotalTimeout() const;

    bool GetParentlessFilesOnly() const;
    bool GetWaitForLockedNodeRefsEnabled() const;
    bool GetAllowHandlelessIO() const;
    bool GetFileSystemEventsEnabled() const;
    bool GetFileSystemEventsDryRunModeEnabled() const;
    TDuration GetFileSystemEventSubscriptionsSealPeriod() const;
    TDuration GetFileSystemEventSubscriptionsCacheTTLMargin() const;
    bool GetFileSystemListingEventsEnabled() const;

    bool GetLazyXAttrsEnabled() const;

    ui32 GetMaxBackground() const;
    ui32 GetMaxFuseLoopThreads() const;
    ui32 GetMaxRequestSize() const;

    bool GetStrictFileSystemSizeEnforcementEnabled() const;

    bool GetZeroCopyWriteEnabled() const;

    bool GetFSyncQueueDisabled() const;

    bool GetDirectoryHandlesStorageEnabled() const;
    ui64 GetDirectoryHandlesTableSize() const;
    ui64 GetDirectoryHandlesPersistentHandleMaxSize() const;

    bool GetGuestHandleKillPrivV2Enabled() const;

    bool GetGuestPosixAclEnabled() const;

    [[nodiscard]] bool GetAllowAdditionalSystemTablets() const;

    bool GetZeroCopyReadEnabled() const;

    [[nodiscard]] bool GetBlockChecksumsInProfileLogEnabled() const;

    ui32 GetMinShardCount() const;
    ui32 GetMaxShardCount() const;

    bool GetReadBlobDisabled() const;
    bool GetWriteBlobDisabled() const;

    ui32 GetCpuLackOverloadThreshold() const;
    ui32 GetTabletActorCpuUsageOverloadThreshold() const;
    [[nodiscard]] bool GetAllowTabletOverload() const;

    ui32 GetMaxTabletStep() const;

    bool GetFakeDescribeDataEnabled() const;
    ui32 GetFakeDescribeDataLatencyUs() const;

    bool GetGidPropagationEnabled() const;

    bool GetNodeRefsNoAutoPrecharge() const;

    [[nodiscard]] TDuration GetTabletRegularTasksSchedulePeriod() const;
    [[nodiscard]] TDuration GetResponseLogEntryTTL() const;

    [[nodiscard]] ui64 GetForceDestroySizeThreshold() const;
    [[nodiscard]] TDuration GetRestartTabletUptimeThresholdDuringDestroy() const;

    [[nodiscard]] bool GetAddingUnconfirmedDataEnabled() const;
    [[nodiscard]] ui32 GetUnconfirmedDataCountHardLimit() const;

    [[nodiscard]] bool GetHideFileNamesInTabletDirectoryViewer() const;

    [[nodiscard]] bool GetUseCustomReadDataResponseParser() const;

    [[nodiscard]] bool GetUseSchemeCache() const;

    [[nodiscard]] ui32 GetFastShardServerPort() const;
    [[nodiscard]] bool GetFastShardRuntimeEnabled() const;
    [[nodiscard]] bool GetFastShardExtendedVerificationEnabled() const;
    [[nodiscard]] ui32 GetFastShardCpuCoreCount() const;
    [[nodiscard]] ui32 GetFastShardMinActorSystemCpuCount() const;
    [[nodiscard]] ui64 GetFastShardDiskRegistryTabletId() const;
    [[nodiscard]] ui64 GetFastShardDiskRegistryOwner() const;
    [[nodiscard]] ui64 GetFastShardDiskRegistryOwnerIdx() const;
    [[nodiscard]] TDuration GetFastShardDiskRegistryLookupTimeout() const;
    [[nodiscard]] TString GetFastShardDevicePoolName() const;
    [[nodiscard]] ui64 GetFastShardAllocationSize() const;
    [[nodiscard]] ui64 GetFastShardReservedSize() const;
    [[nodiscard]] ui32 GetMinFastShardCount() const;

    [[nodiscard]] bool GetEnableNodeRefCompression() const;

    bool GetSoftBackpressureEnabled() const;
    ui32 GetFlushThresholdForBackpressureSoft() const;
    ui32 GetCleanupThresholdForBackpressureSoft() const;
    ui32 GetCompactionThresholdForBackpressureSoft() const;
    ui64 GetFlushBytesThresholdForBackpressureSoft() const;
    ui64 GetFlushBytesItemCountThresholdForBackpressureSoft() const;
    ui64 GetCollectGarbageThresholdForBackpressureSoft() const;

    [[nodiscard]] TDuration GetStatFileStoreCacheTTL() const;

    [[nodiscard]] bool GetExternalReadDataPayload() const;
    ui32 GetSoftBackpressureMaxWriteBandwidth() const;
    ui32 GetSoftBackpressureMaxReadBandwidth() const;
    ui32 GetSoftBackpressureMaxWriteIops() const;
    ui32 GetSoftBackpressureMaxReadIops() const;

    [[nodiscard]] bool GetExternalWriteDataPayloadEnabled() const;

    [[nodiscard]] double GetFakeTxPageFaultsProbability() const;
    [[nodiscard]] TDuration GetArtificialShardPhaseDelay() const;

    [[nodiscard]] bool GetEnableLoadActor() const;

    ui32 GetMaxNodeDiagnosticEntries() const;

    TDuration GetNodeAccessCountHalfLife() const;

    ui32 GetMaxSlowestRequestsEntries() const;

    TDuration GetNodeLatencyHalfLife() const;

    [[nodiscard]] bool GetEnableRdmaForWrites() const;

    bool GetPermanentReadWriteDataActorsEnabled() const;

    bool GetLazyShardSessionsEnabled() const;
    ui32 GetMaxSyncShardSessionsRequestsInFlight() const;
    TDuration GetSyncShardSessionsRequestTimeout() const;
};

}   // namespace NCloud::NFileStore::NStorage
