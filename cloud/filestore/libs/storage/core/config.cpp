#include "config.h"

#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/protos/certificate.pb.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/hash.h>
#include <util/generic/size_literals.h>
#include <util/generic/vector.h>

#include <util/string/builder.h>

#include <google/protobuf/text_format.h>

#include <type_traits>
#include <utility>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

using TAliases = NProto::TStorageConfig::TFilestoreAliases;

#define FILESTORE_STORAGE_CONFIG(xxx)                                          \
    xxx(SchemeShardDir,                TString,   "/Root"                     )\
                                                                               \
    xxx(PipeClientRetryCount,          ui32,      4                           )\
    xxx(PipeClientMinRetryTime,        TDuration, TDuration::Seconds(1)       )\
    xxx(PipeClientMaxRetryTime,        TDuration, TDuration::Seconds(4)       )\
                                                                               \
    xxx(TabletDirectRdmaEnabled,       bool,      false                       )\
                                                                               \
    xxx(EstablishSessionTimeout,       TDuration, TDuration::Seconds(30)      )\
    xxx(IdleSessionTimeout,            TDuration, TDuration::Hours(1)         )\
    xxx(MaxDeleteSessionHandlesPerTx,  ui32,      1'000'000                   )\
                                                                               \
    xxx(WriteBlobThreshold,            ui32,      128_KB                      )\
                                                                               \
    xxx(MaxBlobSize,                        ui32,   4_MB                      )\
    xxx(FlushThreshold,                     ui32,   4_MB                      )\
    xxx(CleanupThreshold,                   ui32,   512                       )\
    xxx(CleanupThresholdAverage,            ui32,   64                        )\
    xxx(CleanupCpuThrottlingThresholdPercentage,                               \
                                            ui32,   0                         )\
    xxx(CalculateCleanupScoreBasedOnUsedBlocksCount,                           \
                                            bool,   false                     )\
    xxx(NewCleanupEnabled,                  bool,   false                     )\
    xxx(CompactionThreshold,                ui32,   20                        )\
    xxx(GarbageCompactionThreshold,         ui32,   100                       )\
    xxx(CompactionThresholdAverage,         ui32,   4                         )\
    xxx(GarbageCompactionThresholdAverage,  ui32,   10                        )\
    xxx(CompactRangeGarbagePercentageThreshold, ui32,    0                    )\
    xxx(CompactRangeAverageBlobSizeThreshold,   ui32,    0                    )\
    xxx(GuestWriteBackCacheEnabled,         bool,   false                     )\
    xxx(NewCompactionEnabled,               bool,   false                     )\
    xxx(UseMixedBlocksInsteadOfAliveBlocksInCompaction, bool,   false         )\
    xxx(CollectGarbageThreshold,            ui32,   4_MB                      )\
    xxx(FlushBytesThreshold,                ui64,   4_MB                      )\
    xxx(FlushBytesItemCountThreshold,       ui32,   100'000                   )\
    xxx(FlushBytesByItemCountEnabled,       bool,   false                     )\
    xxx(MaxDeleteGarbageBlobsPerTx,         ui32,   16384                     )\
    xxx(LoadedCompactionRangesPerTx,        ui32,   10 * 1024 * 1024          )\
    xxx(SystemTabletsPriority,              i32,    0                         )\
                                                                               \
    xxx(AutomaticShardCreationEnabled,                          bool,   false )\
    xxx(ShardAllocationUnit,                                    ui64,   4_TB  )\
    xxx(AutomaticallyCreatedShardSize,                          ui64,   5_TB  )\
                                                                               \
    xxx(ShardBalancerDesiredFreeSpaceReserve,                   ui64,   1_TB  )\
    xxx(ShardBalancerMinFreeSpaceReserve,                       ui64,   1_MB  )\
    xxx(ShardBalancerPolicy,                                                   \
            NProto::EShardBalancerPolicy,                                      \
            NProto::SBP_ROUND_ROBIN                                           )\
    xxx(ShardBalancerPrecisionBytes,                            ui64,   1_GB  )\
    xxx(ShardsPerDirectoryCount,                                ui32,   0     )\
                                                                               \
    xxx(DirectoryCreationInShardsEnabled,                       bool,   false )\
                                                                               \
    xxx(MaxShardManagementRequestsInFlight,                     ui32,   0     )\
                                                                               \
    xxx(MaxFileBlocks,                                  ui32,   300_GB / 4_KB )\
    xxx(LargeDeletionMarkersEnabled,                    bool,   false         )\
    xxx(LargeDeletionMarkerBlocks,                      ui64,   1_GB / 4_KB   )\
    xxx(LargeDeletionMarkersThreshold,                  ui64,   128_GB / 4_KB )\
    xxx(LargeDeletionMarkersCleanupThreshold,           ui64,   256_GB / 4_KB )\
    xxx(LargeDeletionMarkersThresholdForBackpressure,   ui64,   10_TB / 4_KB  )\
                                                                               \
    xxx(CompactionRetryTimeout,             TDuration, TDuration::Seconds(1)  )\
    xxx(BlobIndexOpsPriority,                                                  \
            NProto::EBlobIndexOpsPriority,                                     \
            NProto::BIOP_CLEANUP_FIRST                                        )\
    xxx(EnqueueBlobIndexOpIfNeededScheduleInterval,                            \
                                            TDuration, TDuration::Seconds(1)  )\
                                                                               \
    xxx(FlushThresholdForBackpressure,      ui32,      128_MB                 )\
    xxx(CleanupThresholdForBackpressure,    ui32,      32768                  )\
    xxx(CompactionThresholdForBackpressure, ui32,      200                    )\
    xxx(FlushBytesThresholdForBackpressure, ui64,      128_MB                 )\
    xxx(FlushBytesItemCountThresholdForBackpressure,   ui64,    500'000       )\
    xxx(CollectGarbageThresholdForBackpressure,        ui64,    1_TB          )\
    xxx(BackpressureThresholdPercentageForBackgroundOpsPriority,  ui32,   90  )\
                                                                               \
    xxx(HDDSystemChannelPoolKind,      TString,   "rot"                       )\
    xxx(HDDLogChannelPoolKind,         TString,   "rot"                       )\
    xxx(HDDIndexChannelPoolKind,       TString,   "rot"                       )\
    xxx(HDDFreshChannelPoolKind,       TString,   "rot"                       )\
    xxx(HDDMixedChannelPoolKind,       TString,   "rot"                       )\
                                                                               \
    xxx(SSDSystemChannelPoolKind,      TString,   "ssd"                       )\
    xxx(SSDLogChannelPoolKind,         TString,   "ssd"                       )\
    xxx(SSDIndexChannelPoolKind,       TString,   "ssd"                       )\
    xxx(SSDFreshChannelPoolKind,       TString,   "ssd"                       )\
    xxx(SSDMixedChannelPoolKind,       TString,   "ssd"                       )\
                                                                               \
    xxx(HybridSystemChannelPoolKind,   TString,   "ssd"                       )\
    xxx(HybridLogChannelPoolKind,      TString,   "ssd"                       )\
    xxx(HybridIndexChannelPoolKind,    TString,   "ssd"                       )\
    xxx(HybridFreshChannelPoolKind,    TString,   "ssd"                       )\
    xxx(HybridMixedChannelPoolKind,    TString,   "rot"                       )\
                                                                               \
    xxx(AllocationUnitSSD,                 ui32,       32                     )\
    xxx(SSDUnitReadBandwidth,              ui32,       15                     )\
    xxx(SSDUnitWriteBandwidth,             ui32,       15                     )\
    xxx(SSDMaxReadBandwidth,               ui32,       450                    )\
    xxx(SSDMaxWriteBandwidth,              ui32,       450                    )\
    xxx(SSDUnitReadIops,                   ui32,       400                    )\
    xxx(SSDUnitWriteIops,                  ui32,       1000                   )\
    xxx(SSDMaxReadIops,                    ui32,       12000                  )\
    xxx(SSDMaxWriteIops,                   ui32,       40000                  )\
    xxx(SSDThrottlingEnabled,              bool,       false                  )\
    xxx(SSDBoostTime,                      TDuration,  TDuration::Zero()      )\
    xxx(SSDBoostRefillTime,                TDuration,  TDuration::Zero()      )\
    xxx(SSDUnitBoost,                      ui32,       0                      )\
    xxx(SSDBurstPercentage,                ui32,       15                     )\
    xxx(SSDDefaultPostponedRequestWeight,  ui32,       4_KB                   )\
    xxx(SSDMaxPostponedWeight,             ui32,       128_MB                 )\
    xxx(SSDMaxWriteCostMultiplier,         ui32,       10                     )\
    xxx(SSDMaxPostponedTime,               TDuration,  TDuration::Seconds(20) )\
    xxx(SSDMaxPostponedCount,              ui32,       512                    )\
                                                                               \
    xxx(AllocationUnitHDD,                 ui32,       256                    )\
    xxx(HDDUnitReadBandwidth,              ui32,       30                     )\
    xxx(HDDUnitWriteBandwidth,             ui32,       30                     )\
    xxx(HDDMaxReadBandwidth,               ui32,       240                    )\
    xxx(HDDMaxWriteBandwidth,              ui32,       240                    )\
    xxx(HDDUnitReadIops,                   ui32,       100                    )\
    xxx(HDDUnitWriteIops,                  ui32,       300                    )\
    xxx(HDDMaxReadIops,                    ui32,       300                    )\
    xxx(HDDMaxWriteIops,                   ui32,       11000                  )\
    xxx(HDDThrottlingEnabled,              bool,       false                  )\
    xxx(HDDBoostTime,                      TDuration,  TDuration::Minutes(30) )\
    xxx(HDDBoostRefillTime,                TDuration,  TDuration::Hours(12)   )\
    xxx(HDDUnitBoost,                      ui32,       4                      )\
    xxx(HDDBurstPercentage,                ui32,       10                     )\
    xxx(HDDDefaultPostponedRequestWeight,  ui32,       4_KB                   )\
    xxx(HDDMaxPostponedWeight,             ui32,       128_MB                 )\
    xxx(HDDMaxWriteCostMultiplier,         ui32,       20                     )\
    xxx(HDDMaxPostponedTime,               TDuration,  TDuration::Seconds(20) )\
    xxx(HDDMaxPostponedCount,              ui32,       1024                   )\
                                                                               \
    xxx(HDDMediaKindOverride,          ui32,      2        /*HYBRID*/         )\
    xxx(MinChannelCount,               ui32,      4                           )\
    xxx(MaxUsedDataChannelCount,       ui32,      Max<ui32>()                 )\
                                                                               \
    xxx(DefaultNodesLimit,             ui32,      4194304                     )\
    xxx(SizeToNodesRatio,              ui32,      65536    /*mke2fs huge*/    )\
                                                                               \
    xxx(MaxResponseBytes,              ui32,      4_MB                        )\
    xxx(MaxResponseEntries,            ui32,      1000                        )\
    xxx(MaxBytesMultiplier,            ui32,      10                          )\
                                                                               \
    xxx(DupCacheEntryCount,            ui32,      1024/*iod 128 but NBS-4016*/)\
    xxx(DisableLocalService,           bool,      false                       )\
    xxx(EnableCollectGarbageAtStart,   bool,      false                       )\
                                                                               \
    xxx(TabletBootInfoBackupFilePath,             TString,   ""               )\
    xxx(UseBinaryFormatForTabletBootInfoBackup,   bool,      false            )\
    xxx(HiveProxyFallbackMode,                    bool,      false            )\
    xxx(SystemTabletBackupDirPath,                TString,   ""               )\
                                                                               \
    xxx(ThrottlingEnabled,             bool,      false                       )\
                                                                               \
    xxx(ReassignChannelsPercentageThreshold,       ui32,      10              )\
                                                                               \
    xxx(CpuLackThreshold,                          ui32,      70              )\
                                                                               \
    xxx(SessionHistoryEntryCount,                  ui32,      100             )\
                                                                               \
    xxx(TenantHiveTabletId,                        ui64,       0              )\
    xxx(FolderId,                                  TString,    {}             )\
    xxx(ConfigsDispatcherServiceEnabled,           bool,      false           )\
    xxx(AuthorizationMode,                                                     \
            NCloud::NProto::EAuthorizationMode,                                \
            NCloud::NProto::AUTHORIZATION_IGNORE                              )\
                                                                               \
    xxx(TwoStageReadEnabled,             bool,      false                     )\
    xxx(TwoStageReadThreshold,           ui32,      0                         )\
    xxx(TwoStageReadDisabledForHDD,      bool,      false                     )\
    xxx(ThreeStageWriteEnabled,          bool,      false                     )\
    xxx(ThreeStageWriteThreshold,        ui32,      64_KB                     )\
    xxx(ThreeStageWriteDisabledForHDD,   bool,      false                     )\
    xxx(UnalignedThreeStageWriteEnabled, bool,      false                     )\
    xxx(WriteDataZeroBlockStatsEnabled,  bool,      false                     )\
    xxx(ReadAheadCacheMaxNodes,                 ui32,       1024              )\
    xxx(ReadAheadCacheMaxResultsPerNode,        ui32,       32                )\
    xxx(ReadAheadCacheRangeSize,                ui32,       0                 )\
    xxx(ReadAheadMaxGapPercentage,              ui32,       20                )\
    xxx(ReadAheadCacheMaxHandlesPerNode,        ui32,      128                )\
    xxx(EntryTimeout,                    TDuration, TDuration::Zero()         )\
    xxx(RegularFileEntryTimeout,         TDuration, TDuration::Zero()         )\
    xxx(NegativeEntryTimeout,            TDuration, TDuration::Zero()         )\
    xxx(AttrTimeout,                     TDuration, TDuration::Zero()         )\
    xxx(XAttrCacheTimeout,               TDuration, TDuration::Zero()         )\
    xxx(XAttrCacheLimit,                 ui32,      0                         )\
    xxx(NodeRefCacheLimit,               ui32,      0                         )\
    xxx(NodeAttrsCacheLimit,             ui32,      0                         )\
    xxx(MaxOutOfOrderCompactionMapLoadRequestsInQueue,  ui32,      5          )\
    xxx(MaxBackpressureErrorsBeforeSuicide, ui32,       1000                  )\
    xxx(MaxBackpressurePeriodBeforeSuicide, TDuration,  TDuration::Minutes(10))\
                                                                               \
    xxx(GenerateBlobIdsReleaseCollectBarrierTimeout,                           \
        TDuration,                                                             \
        TDuration::Seconds(10)                                                )\
    xxx(PreferredBlockSizeMultiplier,                   ui32,      1          )\
    xxx(AllowFileStoreForceDestroy,                     bool,      false      )\
    xxx(AllowFileStoreDestroyWithOrphanSessions,        bool,      false      )\
    xxx(TrimBytesItemCount,                             ui64,      100'000    )\
    xxx(NodeRegistrationRootCertsFile,   TString,               {}            )\
    xxx(NodeRegistrationCert,            TCertificate,          {}            )\
    xxx(NodeRegistrationToken,           TString,               "root@builtin")\
    xxx(NodeRegistrationUseSsl,          bool,                  false         )\
    xxx(NodeType,                        TString,               {}            )\
    xxx(BlobCompressionRate,             ui32,                  0             )\
    xxx(BlobCompressionCodec,            TString,               "lz4"         )\
    xxx(BlobCompressionChunkSize,        ui32,                  16_KB         )\
    xxx(BlobCompressionEnabled,          bool,                  false         )\
    xxx(BlobCompressionMinSavedPercent,  ui32,                  13            )\
    xxx(BlobCompressionMinBlobSize,      ui32,                  16_KB         )\
                                                                               \
    xxx(MaxZeroCompactionRangesToDeletePerTx,           ui32,      10000      )\
    xxx(ChannelFreeSpaceThreshold,                      ui32,      25         )\
    xxx(ChannelMinFreeSpace,                            ui32,      10         )\
                                                                               \
    xxx(InMemoryIndexCacheEnabled,                      bool,       false     )\
    xxx(InMemoryIndexCacheNodesCapacity,                ui64,       0         )\
    xxx(InMemoryIndexCacheNodesToNodesCapacityRatio,    ui64,       0         )\
    xxx(InMemoryIndexCacheNodeAttrsCapacity,            ui64,       0         )\
    xxx(InMemoryIndexCacheNodesToNodeAttrsCapacityRatio,ui64,       0         )\
    xxx(InMemoryIndexCacheNodeRefsCapacity,             ui64,       0         )\
    xxx(InMemoryIndexCacheNodesToNodeRefsCapacityRatio, ui64,       0         )\
    xxx(InMemoryIndexCacheNodeRefsExhaustivenessCapacity,                      \
        ui64,                                                                  \
        0                                                                     )\
    xxx(InMemoryIndexCacheLoadOnTabletStart,            bool,       false     )\
    xxx(InMemoryIndexCacheNodeRefsLoadOnTabletStartInShards,                   \
        bool,                                                                  \
        false                                                                 )\
    xxx(InMemoryIndexCacheLoadOnTabletStartRowsPerTx,   ui64,       100'000   )\
    xxx(InMemoryIndexCacheLoadSchedulePeriod,                                  \
        TDuration,                                                             \
        TDuration::Seconds(0)                                                 )\
    xxx(UseUnlimitedBTreeNodeRefsCacheInMainTablet,     bool,       false     )\
    xxx(UseUnlimitedBTreeNodeRefsCacheInShards,         bool,       false     )\
                                                                               \
    xxx(NonNetworkMetricsBalancingFactor,               ui32,       1_KB      )\
                                                                               \
    xxx(AsyncDestroyHandleEnabled,                      bool,       false     )\
    xxx(AsyncDestroyReadOnlyHandleEnabled,              bool,       false     )\
    xxx(AsyncCreateHandleEnabled,                       bool,       false     )\
    xxx(AsyncHandleOperationBatchSize,                  ui32,       32        )\
    xxx(TabletUnsafeAsyncReadOnlyCreateHandleEnabled,   bool,       false     )\
    xxx(TabletUnsafeAsyncDestroyHandleEnabled,          bool,       false     )\
    xxx(AsyncHandleOperationIdlePeriod,                                        \
                                       TDuration,  TDuration::MilliSeconds(50))\
    xxx(AsyncHandleOperationDrainPeriod,                                       \
                                       TDuration,  TDuration::Zero()          )\
    xxx(UnconfirmedCreateHandleGraceTimeout,                                   \
                                       TDuration,  TDuration::Minutes(2)      )\
    xxx(MaxDeferredNodeDestructionCount,                ui64,       100'000   )\
    xxx(MaxDeferredNodeDestructionsPerTx,               ui32,       1'000     )\
                                                                               \
    xxx(NodeRegistrationMaxAttempts,         ui32,      10                    )\
    xxx(NodeRegistrationTimeout,             TDuration, TDuration::Seconds(5) )\
    xxx(NodeRegistrationErrorTimeout,        TDuration, TDuration::Seconds(1) )\
                                                                               \
    xxx(MultipleStageRequestThrottlingEnabled,          bool,       false     )\
                                                                               \
    xxx(ConfigDispatcherSettings,                                              \
        NCloud::NProto::TConfigDispatcherSettings,                             \
        {}                                                                    )\
                                                                               \
    xxx(PathDescriptionBackupFilePath,  TString,  {}                          )\
                                                                               \
    xxx(DestroyFilestoreDenyList,       TVector<TString>,          {}         )\
                                                                               \
    xxx(SSProxyFallbackMode,            bool,      false                      )\
                                                                               \
    xxx(MixedBlocksOffloadedRangesCapacity,        ui64,     0                )\
    xxx(YdbViewerServiceEnabled,                   bool,     false            )\
    xxx(GuestPageCacheDisabled,                    bool,     false            )\
    xxx(ExtendedAttributesDisabled,                bool,     false            )\
                                                                               \
    xxx(ServerWriteBackCacheEnabled,                      bool,     false     )\
    xxx(ServerWriteBackCacheStateFileSize,                ui64,     0         )\
    xxx(ServerWriteBackCacheFlushWritesInParallelEnabled, bool,     false     )\
                                                                               \
    xxx(GuestKeepCacheAllowed,                     bool,      false           )\
    xxx(AvailabilityTrackingEnabled,   bool,       false                      )\
    xxx(AvailabilityTrackingInterval,  TDuration,  TDuration::Zero()          )\
    xxx(GuestCachingType,                                                      \
        NProto::EGuestCachingType,                                             \
        NProto::GCT_NONE                                                      )\
    xxx(SessionHandleOffloadedStatsCapacity,       ui64,      0               )\
    xxx(LoadConfigsFromCmsRetryMinDelay,   TDuration,  TDuration::Seconds(2)  )\
    xxx(LoadConfigsFromCmsRetryMaxDelay,   TDuration,  TDuration::Seconds(512))\
    xxx(LoadConfigsFromCmsTotalTimeout,    TDuration,  TDuration::Hours(1)    )\
                                                                               \
    xxx(ParentlessFilesOnly,               bool,       false                  )\
    xxx(AllowHandlelessIO,                 bool,       false                  )\
    xxx(FileSystemEventsEnabled,           bool,       false                  )\
    xxx(FileSystemEventsDryRunModeEnabled, bool,       false                  )\
    xxx(FileSystemEventSubscriptionsSealPeriod,                                \
        TDuration,                                                             \
        TDuration::Minutes(30))                                                \
    xxx(FileSystemEventSubscriptionsCacheTTLMargin,                            \
        TDuration,                                                             \
        TDuration::Minutes(1))                                                 \
    xxx(FileSystemListingEventsEnabled,    bool,       false                  )\
                                                                               \
    xxx(LazyXAttrsEnabled,                 bool,       false                  )\
    xxx(MaxBackground,                     ui32,       0                      )\
    xxx(MaxFuseLoopThreads,                ui32,       1                      )\
    xxx(MaxRequestSize,                    ui32,       0                      )\
                                                                               \
    xxx(StrictFileSystemSizeEnforcementEnabled, bool,  false                  )\
                                                                               \
    xxx(ZeroCopyWriteEnabled,              bool,      false                   )\
                                                                               \
    xxx(FSyncQueueDisabled,                bool,      false                   )\
                                                                               \
    xxx(DirectoryHandlesStorageEnabled,    bool,      false                   )\
    xxx(DirectoryHandlesTableSize,         ui64,      100'000                 )\
    xxx(DirectoryHandlesPersistentHandleMaxSize, ui64, 2_GB                   )\
    xxx(GuestHandleKillPrivV2Enabled,      bool,      false                   )\
    xxx(GuestPosixAclEnabled,              bool,      false                   )\
    xxx(AllowAdditionalSystemTablets,      bool,      false                   )\
                                                                               \
    xxx(ZeroCopyReadEnabled,               bool,      false                   )\
                                                                               \
    xxx(BlockChecksumsInProfileLogEnabled, bool,      false                   )\
                                                                               \
    xxx(MinShardCount,                     ui32,      0                       )\
    xxx(MaxShardCount,                     ui32,      254                     )\
                                                                               \
    xxx(ReadBlobDisabled,                  bool,      false                   )\
    xxx(WriteBlobDisabled,                 bool,      false                   )\
                                                                               \
    xxx(CpuLackOverloadThreshold,               ui32,      101                )\
    xxx(TabletActorCpuUsageOverloadThreshold,   ui32,      101                )\
    xxx(AllowTabletOverload,                    bool,      false              )\
                                                                               \
    xxx(MaxTabletStep,                     ui32,      Max<ui32>()             )\
                                                                               \
    xxx(FakeDescribeDataEnabled,           bool,      false                   )\
    xxx(FakeDescribeDataLatencyUs,         ui32,      0                       )\
                                                                               \
    xxx(GidPropagationEnabled,             bool,      true                    )\
                                                                               \
    xxx(NodeRefsNoAutoPrecharge,           bool,      false                   )\
    xxx(ListNodesSizeMode,                                                     \
        NProto::EListNodesSizeMode,                                            \
        NProto::LNSM_NAME_ONLY                                                )\
    xxx(UseListNodesInternal,              bool,      false                   )\
                                                                               \
    xxx(ResponseLogEntryTTL,                TDuration,  TDuration::Days(1)    )\
    xxx(TabletRegularTasksSchedulePeriod,   TDuration,  TDuration::Minutes(1) )\
                                                                               \
    xxx(ForceDestroySizeThreshold,          ui64,       0                     )\
                                                                               \
    xxx(RestartTabletUptimeThresholdDuringDestroy,                             \
        TDuration,                                                             \
        TDuration::Zero()                                                     )\
                                                                               \
    xxx(AddingUnconfirmedDataEnabled,      bool,      false                   )\
    xxx(UnconfirmedDataCountHardLimit,     ui32,      0                       )\
                                                                               \
    xxx(HideFileNamesInTabletDirectoryViewer,   bool,   false                 )\
                                                                               \
    xxx(UseCustomReadDataResponseParser,        bool,   false                 )\
                                                                               \
    xxx(UseSchemeCache,                         bool,   false                 )\
                                                                               \
    xxx(FastShardServerPort,                    ui32,   0                     )\
    xxx(FastShardRuntimeEnabled,                bool,   false                 )\
    xxx(FastShardExtendedVerificationEnabled,   bool,   false                 )\
    xxx(FastShardCpuCoreCount,                  ui32,   8                     )\
    xxx(FastShardMinActorSystemCpuCount,        ui32,   16                    )\
                                                                               \
    xxx(FastShardDiskRegistryTabletId,      ui64,       0                     )\
    xxx(FastShardDiskRegistryOwner,         ui64,       0                     )\
    xxx(FastShardDiskRegistryOwnerIdx,      ui64,       0                     )\
    xxx(FastShardDiskRegistryLookupTimeout, TDuration,  TDuration::Minutes(1) )\
    xxx(FastShardDevicePoolName,            TString,    ""                    )\
    xxx(FastShardAllocationSize,            ui64,       93_GB                 )\
    xxx(FastShardReservedSize,              ui64,       128_MB                )\
    xxx(MinFastShardCount,                  ui32,       0                     )\
                                                                               \
    xxx(EnableNodeRefCompression,               bool,   false                 )\
                                                                               \
    xxx(SoftBackpressureEnabled,                bool,   false                 )\
    xxx(FlushThresholdForBackpressureSoft,             ui32,    32_MB         )\
    xxx(CleanupThresholdForBackpressureSoft,           ui32,    8192          )\
    xxx(CompactionThresholdForBackpressureSoft,        ui32,    140           )\
    xxx(FlushBytesThresholdForBackpressureSoft,        ui64,    32_MB         )\
    xxx(FlushBytesItemCountThresholdForBackpressureSoft,                       \
                                                       ui64,    125'000       )\
    xxx(CollectGarbageThresholdForBackpressureSoft,    ui64,    256_GB        )\
                                                                               \
    xxx(StatFileStoreCacheTTL,              TDuration,  TDuration::Zero()     )\
                                                                               \
    xxx(ExternalReadDataPayload,                bool,   false                 )\
    xxx(SoftBackpressureMaxWriteBandwidth,             ui32,    10 * 1024     )\
    xxx(SoftBackpressureMaxReadBandwidth,              ui32,    30 * 1024     )\
    xxx(SoftBackpressureMaxWriteIops,                  ui32,    10'000        )\
    xxx(SoftBackpressureMaxReadIops,                   ui32,    100'000       )\
                                                                               \
    xxx(ExternalWriteDataPayloadEnabled,               bool,    false         )\
    xxx(FakeTxPageFaultsProbability,                   double,   0            )\
    xxx(ArtificialShardPhaseDelay,                     TDuration, {}          )\
                                                                               \
    xxx(EnableLoadActor,                               bool,    false         )\
    xxx(MaxNodeDiagnosticEntries,                      ui32,    0             )\
    xxx(NodeAccessCountHalfLife,                  TDuration,   {}             )\
    xxx(MaxSlowestRequestsEntries,                     ui32,    0             )\
    xxx(NodeLatencyHalfLife,                      TDuration,   {}             )\
                                                                               \
    xxx(ControlNamespaceDirName,                    TString,   {}             )\
                                                                               \
    xxx(EnableRdmaForWrites,                        bool,      false          )\
    xxx(PermanentReadWriteDataActorsEnabled,        bool,      false          )\
                                                                               \
    xxx(WaitForLockedNodeRefsEnabled,               bool,      false          )\
                                                                               \
    xxx(LazyShardSessionsEnabled,                   bool,      false          )\
    xxx(MaxSyncShardSessionsRequestsInFlight,       ui32,      128            )\
    xxx(SyncShardSessionsRequestTimeout,                                       \
        TDuration,                                                             \
        TDuration::Seconds(30)                                                )\
    xxx(ShardSessionsSyncPeriod,                                               \
        TDuration,                                                             \
        TDuration::Minutes(5)                                                 )\
// FILESTORE_STORAGE_CONFIG

#define FILESTORE_STORAGE_CONFIG_REF(xxx)                                      \
    xxx(FilestoreAliases,                TAliases,              {}            )\
// FILESTORE_STORAGE_CONFIG_REF

#define FILESTORE_DECLARE_CONFIG(name, type, value)                            \
    Y_DECLARE_UNUSED static const type Default##name = value;                  \
// FILESTORE_DECLARE_CONFIG

FILESTORE_STORAGE_CONFIG(FILESTORE_DECLARE_CONFIG)

#undef FILESTORE_DECLARE_CONFIG

////////////////////////////////////////////////////////////////////////////////

template <typename T>
bool IsEmpty(const google::protobuf::RepeatedPtrField<T>& value)
{
    return value.empty();
}

template <typename TTarget, typename TSource>
TTarget ConvertValue(const TSource& value)
{
    return static_cast<TTarget>(value);
}

template <>
TCertificate ConvertValue(const NCloud::NProto::TCertificate& value)
{
    return {value.GetCertFile(), value.GetCertPrivateKeyFile()};
}

template <>
TDuration ConvertValue<TDuration, ui32>(const ui32& value)
{
    return TDuration::MilliSeconds(value);
}

template <>
TVector<TString> ConvertValue(
    const google::protobuf::RepeatedPtrField<TString>& value)
{
    return TVector<TString>(value.begin(), value.end());
}

IOutputStream& operator <<(
    IOutputStream& out,
    NCloud::NProto::EAuthorizationMode mode)
{
    return out << EAuthorizationMode_Name(mode);
}

IOutputStream& operator <<(
    IOutputStream& out,
    NProto::EBlobIndexOpsPriority biopp)
{
    return out << EBlobIndexOpsPriority_Name(biopp);
}

IOutputStream& operator <<(
    IOutputStream& out,
    NProto::EGuestCachingType gct)
{
    return out << EGuestCachingType_Name(gct);
}

IOutputStream& operator <<(
    IOutputStream& out,
    NProto::EShardBalancerPolicy policy)
{
    return out << EShardBalancerPolicy_Name(policy);
}

IOutputStream& operator <<(
    IOutputStream& out,
    NProto::EListNodesSizeMode mode)
{
    return out << EListNodesSizeMode_Name(mode);
}

template <typename T>
void DumpImpl(const T& t, IOutputStream& os)
{
    os << t;
}

template <>
void DumpImpl(const TCertificate& value, IOutputStream& os)
{
    os << "{ "
        << value.CertFile
        << ", "
        << value.CertPrivateKeyFile
        << " }";
}

template <>
void DumpImpl(const TAliases& value, IOutputStream& os)
{
    os << "{ ";
    for (const auto& x: value.GetEntries()) {
        os << x.GetAlias() << ": " << x.GetFsId() << ", ";
    }
    os << " }";
}

template <>
void DumpImpl(const TVector<TString>& value, IOutputStream& os)
{
    for (size_t i = 0; i < value.size(); ++i) {
        if (i) {
            os << ",";
        }
        os << value[i];
    }
}

////////////////////////////////////////////////////////////////////////////////

#define DECLARE_FIELD_CHECKER(name, type, ...)                               \
    template <typename TProtoConfig, typename = void>                        \
    struct Has##name##Method: std::false_type                                \
    {                                                                        \
    };                                                                       \
                                                                             \
    template <typename TProtoConfig>                                         \
    struct Has##name##Method<                                                \
        TProtoConfig,                                                        \
        std::void_t<decltype(std::declval<TProtoConfig>().Has##name())>>     \
        : std::true_type                                                     \
    {                                                                        \
    };                                                                       \
                                                                             \
    template <typename TProtoConfig, typename TProtoValue>                   \
    bool IsEmpty##name(const TProtoConfig& config, const TProtoValue& value) \
    {                                                                        \
        if constexpr (Has##name##Method<TProtoConfig>::value) {              \
            return !config.Has##name();                                      \
        } else {                                                             \
            return IsEmpty(value);                                           \
        }                                                                    \
    }

FILESTORE_STORAGE_CONFIG(DECLARE_FIELD_CHECKER)
FILESTORE_STORAGE_CONFIG_REF(DECLARE_FIELD_CHECKER)

#undef DECLARE_FIELD_CHECKER

}   // namespace

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_CONFIG_GETTER(name, type, ...)                              \
    type TStorageConfig::Get##name() const                                    \
    {                                                                         \
        const auto& value = ProtoConfig.Get##name();                          \
        return IsEmpty##name(ProtoConfig, value) ? Default##name              \
                                                 : ConvertValue<type>(value); \
    }                                                                         \
// FILESTORE_CONFIG_GETTER

FILESTORE_STORAGE_CONFIG(FILESTORE_CONFIG_GETTER)

#undef FILESTORE_CONFIG_GETTER

ui32 TStorageConfig::GetDefaultSizeToNodesRatio()
{
    return DefaultSizeToNodesRatio;
}

#define FILESTORE_CONFIG_GETTER_REF(name, type, ...)                           \
const type& TStorageConfig::Get##name() const                                  \
{                                                                              \
    return ProtoConfig.Get##name();                                            \
}                                                                              \
// FILESTORE_CONFIG_GETTER_REF

FILESTORE_STORAGE_CONFIG_REF(FILESTORE_CONFIG_GETTER_REF)

#undef FILESTORE_CONFIG_GETTER_REF

void TStorageConfig::Dump(IOutputStream& out) const
{
#define FILESTORE_DUMP_CONFIG(name, ...)                                       \
    out << #name << ": ";                                                      \
    DumpImpl(Get##name(), out);                                                \
    out << Endl;                                                               \
// FILESTORE_DUMP_CONFIG

    FILESTORE_STORAGE_CONFIG(FILESTORE_DUMP_CONFIG);
    FILESTORE_STORAGE_CONFIG_REF(FILESTORE_DUMP_CONFIG);

#undef FILESTORE_DUMP_CONFIG
}

void TStorageConfig::DumpHtml(IOutputStream& out) const
{
#define FILESTORE_DUMP_CONFIG(name, ...)                                       \
    TABLER() {                                                                 \
        TABLED() { out << #name; }                                             \
        TABLED() { DumpImpl(Get##name(), out); }                               \
    }                                                                          \
// FILESTORE_DUMP_CONFIG

    HTML(out) {
        TABLE_CLASS("table table-condensed") {
            TABLEBODY() {
                FILESTORE_STORAGE_CONFIG(FILESTORE_DUMP_CONFIG);
                FILESTORE_STORAGE_CONFIG_REF(FILESTORE_DUMP_CONFIG);
            }
        }
    }

#undef FILESTORE_DUMP_CONFIG
}

void TStorageConfig::DumpOverridesHtml(IOutputStream& out) const
{
#define FILESTORE_DUMP_CONFIG(name, type, ...) {                               \
    const auto value = ProtoConfig.Get##name();                                \
    if (!IsEmpty##name(ProtoConfig, value)) {                                  \
        TABLER() {                                                             \
            TABLED() { out << #name; }                                         \
            TABLED() { DumpImpl(ConvertValue<type>(value), out); }             \
        }                                                                      \
    }                                                                          \
}                                                                              \
// FILESTORE_DUMP_CONFIG

    HTML(out) {
        TABLE_CLASS("table table-condensed") {
            TABLEBODY() {
                FILESTORE_STORAGE_CONFIG(FILESTORE_DUMP_CONFIG);
                FILESTORE_STORAGE_CONFIG_REF(FILESTORE_DUMP_CONFIG);
            }
        }
    }

#undef FILESTORE_DUMP_CONFIG
}

////////////////////////////////////////////////////////////////////////////////

void TStorageConfig::SetFeaturesConfig(
    NFeatures::TFeaturesConfig featuresConfig)
{
    FeaturesConfig = std::move(featuresConfig);
}

NProto::TError TStorageConfig::SetCloudFolderEntity(
    const TString& cloudId,
    const TString& folderId,
    const TString& entityId)
{
    const google::protobuf::Descriptor* descriptor =
        ProtoConfig.GetDescriptor();
    const auto* reflection = ProtoConfig.GetReflection();

    TString errorMessage;
    for (int i = 0; i < descriptor->field_count(); ++i) {
        const google::protobuf::FieldDescriptor* field = descriptor->field(i);
        const TString featureName = field->name();

        if (field->is_repeated() &&
            FeaturesConfig
                .IsFeatureEnabled(cloudId, folderId, entityId, featureName))
        {
            errorMessage += TStringBuilder()
                            << "Setting repeated field '" << featureName
                            << "' is not supported via the feature config. ";
            continue;
        }

        auto getFeatureValue = [&](auto& featureValue) -> bool
        {
            return FeaturesConfig.TryGetFeatureValue(
                cloudId,
                folderId,
                entityId,
                featureName,
                featureValue,
                errorMessage);
        };

        switch (field->cpp_type()) {
            case google::protobuf::FieldDescriptor::CPPTYPE_INT32:
                if (i32 value; getFeatureValue(value)) {
                    reflection->SetInt32(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_INT64:
                if (i64 value; getFeatureValue(value)) {
                    reflection->SetInt64(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_UINT32:
                if (ui32 value; getFeatureValue(value)) {
                    reflection->SetUInt32(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
                if (ui64 value; getFeatureValue(value)) {
                    reflection->SetUInt64(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE:
                if (double value; getFeatureValue(value)) {
                    reflection->SetDouble(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_FLOAT:
                if (float value; getFeatureValue(value)) {
                    reflection->SetFloat(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
                if (bool value; getFeatureValue(value)) {
                    reflection->SetBool(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_ENUM:
                if (TString value; getFeatureValue(value)) {
                    const auto* enumValue =
                        field->enum_type()->FindValueByName(value);
                    if (enumValue) {
                        reflection->SetEnum(&ProtoConfig, field, enumValue);
                    } else {
                        errorMessage += TStringBuilder()
                                << "Unknown enum value '" << value
                                << "' of '" << featureName << "' ";
                    }
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_STRING:
                if (TString value; getFeatureValue(value)) {
                    reflection->SetString(&ProtoConfig, field, value);
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE:
                if (TString value; getFeatureValue(value)) {
                    errorMessage +=
                        TStringBuilder()
                        << "Setting values to fields of CPPTYPE_MESSAGE is not "
                           "supported. field: '"
                        << featureName << "' ";
                }
                break;
        }
    }

    if (errorMessage) {
        return MakeError(E_ARGUMENT, errorMessage);
    }
    return {};
}

void TStorageConfig::Merge(const NProto::TStorageConfig& storageConfig)
{
    ProtoConfig.MergeFrom(storageConfig);
}

void TStorageConfig::Reset(const NProto::TStorageConfig& storageConfig)
{
    ProtoConfig = storageConfig;
}

TStorageConfig::TValueByName TStorageConfig::GetValueByName(
    const TString& name) const
{
    const auto* descriptor =
        NProto::TStorageConfig::GetDescriptor()->FindFieldByName(name);
    using TStatus = TValueByName::ENameStatus;

    if (descriptor == nullptr) {
        return TValueByName(TStatus::NotFound);
    }

    const auto* reflection = NProto::TStorageConfig::GetReflection();
    if (!reflection->HasField(ProtoConfig, descriptor)) {
        return TValueByName(TStatus::FoundInDefaults);
    }

    TString value;
    google::protobuf::TextFormat::PrintFieldValueToString(
        ProtoConfig,
        descriptor,
        -1,
        &value);

    return TValueByName(value);
}

const NProto::TStorageConfig& TStorageConfig::GetStorageConfigProto() const
{
    return ProtoConfig;
}

const TString* TStorageConfig::FindFileSystemIdByAlias(
    const TString& alias) const
{
    const auto& entries = GetFilestoreAliases().GetEntries();
    for (const auto& entry: entries) {
        if (entry.GetAlias() == alias) {
            return &entry.GetFsId();
        }
    }
    return nullptr;
}

}   // namespace NCloud::NFileStore::NStorage
