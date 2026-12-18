/*******************************************************************************

DOUBLE VALUES PROCESSING

Double defaults use a saturating integer representation in ICB. Finite values
within range are truncated toward zero. Values outside the integer range and
infinities map to the corresponding integer limit. NaN maps to zero.
These rules affect only ICB: raw values, including infinities and NaN, remain
unchanged and are returned by getters when there is no override.

| Raw double | Native ICB default (64-bit) | Getter without override |
|------------|-----------------------------|-------------------------|
| 2.9        | 2                           | 2.9                     |
| 1e100      | INT64_MAX                   | 1e100                   |
| -1e100     | INT64_MIN                   | -1e100                  |
| +infinity  | INT64_MAX                   | +infinity               |
| -infinity  | INT64_MIN                   | -infinity               |
| NaN        | 0                           | NaN                     |

Original double defaults are compared to decide whether to reset overrides.
Two NaNs count as unchanged for this comparison. Different raw values reset
overrides even when their saturated ICB representations are equal.

Setting ICB Value equal to Default means there is no override. Restore also
resumes reading the raw value; it does not clamp the value returned by a getter.

*******************************************************************************/

#include "config.h"

#include <cloud/storage/core/config/markers.pb.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/protos/certificate.pb.h>

#include <contrib/ydb/core/control/immediate_control_board_impl.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/threading/hot_swap/hot_swap.h>

#include <util/generic/size_literals.h>
#include <util/generic/store_policy.h>
#include <util/string/builder.h>
#include <util/system/guard.h>
#include <util/system/spinlock.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/generated_enum_reflection.h>
#include <google/protobuf/text_format.h>
#include <google/protobuf/util/message_differencer.h>

#include <atomic>
#include <bit>
#include <cmath>
#include <limits>
#include <type_traits>
#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr auto PreemptedVolumesFile =
    "/var/log/nbs-server/nbs-preempted-volumes.json";

constexpr ui32 DefaultLinkedDiskBandwidth = 100;
constexpr ui32 DefaultLinkedIoDepth = 1;

////////////////////////////////////////////////////////////////////////////////

TDuration Days(ui32 value)
{
    return TDuration::Days(value);
}

TDuration Hours(ui32 value)
{
    return TDuration::Hours(value);
}

TDuration Minutes(ui32 value)
{
    return TDuration::Minutes(value);
}

TDuration Seconds(ui32 value)
{
    return TDuration::Seconds(value);
}

TDuration MSeconds(ui32 value)
{
    return TDuration::MilliSeconds(value);
}

NProto::TLinkedDiskFillBandwidth GetBandwidth(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind mediaKind)
{
    auto allBandwidths = config.GetLinkedDiskFillBandwidth();

    for (const auto& bandwidth: allBandwidths) {
        if (bandwidth.HasMediaKind() && bandwidth.GetMediaKind() == mediaKind) {
            return bandwidth;
        }
    }

    for (const auto& bandwidth: allBandwidths) {
        if (!bandwidth.HasMediaKind()) {
            return bandwidth;
        }
    }

    NProto::TLinkedDiskFillBandwidth result;
    result.SetReadBandwidth(DefaultLinkedDiskBandwidth);
    result.SetWriteBandwidth(DefaultLinkedDiskBandwidth);
    result.SetReadIoDepth(DefaultLinkedIoDepth);
    result.SetWriteIoDepth(DefaultLinkedIoDepth);
    return result;
}

////////////////////////////////////////////////////////////////////////////////

// clang-format off
#define BLOCKSTORE_STORAGE_CONFIG_RO(xxx)                                      \
    xxx(SchemeShardDir,                TString,   "/Root"                     )\
    xxx(WriteBlobThreshold,            ui32,      1_MB                        )\
    xxx(ListVolumesConcurrency,        ui32,      100                         )\
    xxx(DisableLocalService,           bool,      false                       )\
    xxx(AllowBlobDepotTablets,         bool,      false                       )\
    xxx(ServiceVersionInfo,            TString,   ""                          )\
    xxx(FolderId,                      TString,   ""                          )\
                                                                               \
    xxx(HDDSystemChannelPoolKind,      TString,      "rot"                    )\
    xxx(HDDLogChannelPoolKind,         TString,      "rot"                    )\
    xxx(HDDIndexChannelPoolKind,       TString,      "rot"                    )\
    xxx(HDDMixedChannelPoolKind,       TString,      "rot"                    )\
    xxx(HDDMergedChannelPoolKind,      TString,      "rot"                    )\
    xxx(HDDFreshChannelPoolKind,       TString,      "rot"                    )\
    xxx(SSDSystemChannelPoolKind,      TString,      "ssd"                    )\
    xxx(SSDLogChannelPoolKind,         TString,      "ssd"                    )\
    xxx(SSDIndexChannelPoolKind,       TString,      "ssd"                    )\
    xxx(SSDMixedChannelPoolKind,       TString,      "ssd"                    )\
    xxx(SSDMergedChannelPoolKind,      TString,      "ssd"                    )\
    xxx(SSDFreshChannelPoolKind,       TString,      "ssd"                    )\
    xxx(HybridSystemChannelPoolKind,   TString,      "ssd"                    )\
    xxx(HybridLogChannelPoolKind,      TString,      "ssd"                    )\
    xxx(HybridIndexChannelPoolKind,    TString,      "ssd"                    )\
    xxx(HybridMixedChannelPoolKind,    TString,      "ssd"                    )\
    xxx(HybridMergedChannelPoolKind,   TString,      "rot"                    )\
    xxx(HybridFreshChannelPoolKind,    TString,      "ssd"                    )\
                                                                               \
    /* NBS-2765 */                                                             \
    xxx(CommonSSDPoolKind,             TString,      "ssd"                    )\
    xxx(MaxSSDGroupWriteIops,          ui64,         40000                    )\
    xxx(MaxSSDGroupWriteBandwidth,     ui64,         424 * 1024 * 1024        )\
    xxx(MaxSSDGroupReadIops,           ui64,         12496                    )\
    xxx(MaxSSDGroupReadBandwidth,      ui64,         450 * 1024 * 1024        )\
    xxx(CommonHDDPoolKind,             TString,      "rot"                    )\
    xxx(MaxHDDGroupWriteIops,          ui64,         11000                    )\
    xxx(MaxHDDGroupWriteBandwidth,     ui64,         44 * 1024 * 1024         )\
    xxx(MaxHDDGroupReadIops,           ui64,         292                      )\
    xxx(MaxHDDGroupReadBandwidth,      ui64,         66 * 1024 * 1024         )\
    xxx(CommonOverlayPrefixPoolKind,   TString,      "overlay"                )\
    xxx(NonReplicatedHDDPoolName,      TString,      "rot"                    )\
                                                                               \
    xxx(EnableHiveProxyRuntimeFallback,              bool,         false      )\
    xxx(TabletBootInfoBackupFilePath,                TString,      ""         )\
    xxx(GoldenTabletBootInfoBackupFilePath,          TString,      ""         )\
    xxx(PathDescriptionBackupFilePath,               TString,      ""         )\
    xxx(UseBinaryFormatForPathDescriptionBackup,     bool,         false      )\
    xxx(UseBinaryFormatForTabletBootInfoBackup,      bool,         false      )\
    xxx(DiskRegistrySplitTransactionCounter,         ui32,         10000      )\
    xxx(DiskRegistryBackupPeriod,                    TDuration,    Days(1)    )\
    xxx(DiskRegistryBackupDirPath,                   TString,      ""         )\
    xxx(SystemTabletBackupDirPath,                   TString,      ""         )\
                                                                               \
    xxx(DiskRegistryMetricsCachePeriod, TDuration,   Days(14)                 )\
    xxx(DiskRegistryCountersHost,       TString,     ""                       )\
    xxx(ManuallyPreemptedVolumesFile,   TString,     PreemptedVolumesFile     )\
    xxx(ManuallyPreemptedVolumeLivenessCheckPeriod,  TDuration,   Days(7)     )\
                                                                               \
    xxx(BlobCompressionCodec,           TString,     "lz4"                    )\
                                                                               \
    xxx(KnownSpareNodes,                TVector<TString>,   {}                )\
    xxx(SpareNodeProbability,           ui32,               0                 )\
    xxx(SystemTabletsPriority,          i32,                0                 )\
    xxx(DeviceOperationTrackingFrequency, ui32,             0                 )\
                                                                               \
    xxx(TenantHiveTabletId,             ui64,               0                 )\
                                                                               \
    xxx(MaxChangedBlocksRangeBlocksCount,           ui64,       1 << 20       )\
    xxx(CachedDiskAgentConfigPath,                  TString,    ""            )\
    xxx(CachedDiskAgentSessionsPath,                TString,    ""            )\
    xxx(ServiceSelfPingInterval,                    TDuration,  MSeconds(10)  )\
                                                                               \
    xxx(DestructionAllowedOnlyForDisksWithIdPrefixes, TVector<TString>, {}    )\
                                                                               \
    xxx(NodeRegistrationToken,                TString,     "root@builtin"     )\
    xxx(NodeRegistrationMaxAttempts,          ui32,        10                 )\
    xxx(NodeRegistrationTimeout,              TDuration,   Seconds(5)         )\
    xxx(NodeRegistrationErrorTimeout,         TDuration,   Seconds(1)         )\
    xxx(NodeType,                             TString,               {}       )\
    xxx(NodeRegistrationRootCertsFile,        TString,               {}       )\
    xxx(NodeRegistrationCert,                 TCertificate,          {}       )\
    xxx(NodeRegistrationUseSsl,               bool,                  false    )\
    xxx(ConfigDispatcherSettings,                                              \
        NCloud::NProto::TConfigDispatcherSettings,                             \
        {}                                                                    )\
    xxx(ConfigsDispatcherServiceEnabled,           bool,      false           )\
    xxx(YdbViewerServiceEnabled,              bool,                  false    )\
    xxx(LinkedDiskFillBandwidth,                                               \
        TVector<NProto::TLinkedDiskFillBandwidth>,                             \
        {}                                                                    )\
    xxx(UsePullSchemeForVolumeStatistics,           bool,            false    )\
    xxx(ComputeDigestForEveryBlockOnCompaction,     bool,            false    )\
    xxx(PoolKindToMediaKindMapping,                                            \
        TPoolKindToMediaKindMapping,                  \
        (TPoolKindToMediaKindMapping {{               \
            {"rot", NCloud::NProto::STORAGE_MEDIA_HDD},                        \
            {"rotmirror", NCloud::NProto::STORAGE_MEDIA_HDD},                  \
            {"ssd", NCloud::NProto::STORAGE_MEDIA_SSD},                        \
            {"ssdmirror", NCloud::NProto::STORAGE_MEDIA_SSD},                  \
        }})                                                                   )\
    xxx(FreshBlocksWriterEnabled,             bool,        false              )\
    xxx(ShapingThrottlerConfig,           NProto::TShapingThrottlerConfig, {} )\
/* Safety-critical section of settings that must not be changed at runtime. */ \
    xxx(FlushToDevNull,                                      bool, false      )\
    xxx(AcquireNonReplicatedDevices,                         bool, false      )\
    xxx(WriteBlobThresholdSSD,                               ui32, 128_KB     )\
    xxx(NonReplicatedDontSuspendDevices,                     bool, false      )\
    xxx(NonReplicatedVolumeDirectAcquireEnabled,             bool, false      )\
    xxx(DisableUsingIntermediateWriteBuffer,                 bool, false      )\
    xxx(NonReplicatedVolumeAcquireDiskAfterAddClientEnabled, bool, false      )\
    xxx(UseRecreatedBlobMetasOnCleanup,                      bool, false      )\
    xxx(WaitForFreshWritesBeforeFlushEnabled,                bool, false      )\
    xxx(OverlappingRequestsPolicy,                                             \
        NProto::EOverlappingRequestsPolicy,                                    \
        NProto::EOverlappingRequestsPolicy::ORP_ENABLE                        )\
    xxx(RequestSplitterPolicy,                                                 \
        NProto::ERequestSplitterPolicy,                                        \
        NProto::ERequestSplitterPolicy::RSP_ENABLE                            )\
/* Safety-critical section end.                                              */\
                                                                               \
    xxx(HugeBlobSlotSizes, TVector<ui32>,                                     \
        (TVector<ui32>{                                                       \
            8128, 12192, 16256, 20320, 24384, 28448, 32512, 40640, 48768,     \
            56896, 65024, 73152, 85344, 97536, 113792, 130048, 150368,        \
            170688, 195072, 223520, 251968, 284480, 321056, 361696, 410464,   \
            463296, 524256, 589280, 662432, 743712, 833120, 934720, 1048512,  \
            1178560, 1324864, 1487424, 1670304, 1877568, 2109216, 2369312,    \
            2661920, 2991104, 3364992, 3783584, 4255008, 4783328, 5380736,    \
            6051296, 6807200, 7656576, 8611616, 9684512, 10891520             \
        })                                                                    )\

// BLOCKSTORE_STORAGE_CONFIG_RO
// clang-format on

// clang-format off
#define BLOCKSTORE_STORAGE_CONFIG_RW(xxx)                                      \
    xxx(WriteMixedBlobThresholdHDD,    ui32,      0                           )\
    xxx(FlushThresholdHDD,             ui32,      4_MB                        )\
    xxx(FlushThresholdSSD,             ui32,      4_MB                        )\
    xxx(FlushThresholdPerAllocationUnitHDD,    ui32,      0                   )\
    xxx(FlushThresholdPerAllocationUnitSSD,    ui32,      0                   )\
    xxx(MaxFlushThresholdHDD,                  ui32,      0                   )\
    xxx(MaxFlushThresholdSSD,                  ui32,      0                   )\
    xxx(FreshBlobCountFlushThresholdHDD,       ui32,      3200                )\
    xxx(FreshBlobCountFlushThresholdSSD,       ui32,      3200                )\
    xxx(FreshBlobByteCountFlushThresholdHDD,   ui32,      16_MB               )\
    xxx(FreshBlobByteCountFlushThresholdSSD,   ui32,      16_MB               )\
    xxx(FreshBlobAgeFlushThresholdSSD, TDuration, TDuration::Zero()           )\
    xxx(FreshBlobAgeFlushThresholdHDD, TDuration, TDuration::Zero()           )\
    xxx(FreshDeadBlobByteCountTrimThresholdSSD, ui32,   0                     )\
    xxx(FreshDeadBlobByteCountTrimThresholdHDD, ui32,   0                     )\
    xxx(FreshSelectiveTrimEnabledSSD,  bool,      false                       )\
    xxx(FreshSelectiveTrimEnabledHDD,  bool,      false                       )\
                                                                               \
    xxx(SSDCompactionType,                                                     \
            NProto::ECompactionType,                                           \
            NProto::CT_DEFAULT                                                )\
    xxx(HDDCompactionType,                                                     \
            NProto::ECompactionType,                                           \
            NProto::CT_DEFAULT                                                )\
    xxx(CompactionGarbageThreshold,         ui32,      20                     )\
    xxx(CompactionGarbageBlobLimit,         ui32,      100                    )\
    xxx(CompactionGarbageBlockLimit,        ui32,      10240                  )\
    xxx(CompactionRangeGarbageThreshold,    ui32,      200                    )\
    xxx(MaxAffectedBlocksPerCompaction,     ui32,      8192                   )\
    xxx(V1GarbageCompactionEnabled,         bool,      false                  )\
    xxx(IgnoringZeroedCompactionEnabled,    bool,      false                  )\
    xxx(OptimizeForShortRanges,             bool,      false                  )\
    xxx(MaxCompactionDelay,                 TDuration, TDuration::Zero()      )\
    xxx(MinCompactionDelay,                 TDuration, TDuration::Zero()      )\
    xxx(MaxCompactionExecTimePerSecond,     TDuration, TDuration::Zero()      )\
    xxx(MinGarbageCompactionExecTimePerSecond,                                 \
            TDuration,                                                         \
            TDuration::Seconds(1)                                             )\
    xxx(MaxCompactionExecTimePerSecondForZeroed, TDuration, TDuration::Zero() )\
    xxx(CompactionScoreHistorySize,             ui32,   10                    )\
    xxx(CompactionScoreLimitForThrottling,      ui32,   300                   )\
    xxx(EnableDynamicGarbageCompactionThrottling,           bool, false       )\
    xxx(ThrottleGarbageCompactionBelowFillPercentage,       ui32, 120         )\
    xxx(StopGarbageCompactionThrottlingAboveFillPercentage, ui32, 200         )\
    xxx(TargetCompactionBytesPerOp,             ui64,   64_KB                 )\
    xxx(MaxSkippedBlobsDuringCompaction,        ui32,   3                     )\
    xxx(MaxSkippedBlobsDuringCompactionHDD,     ui32,   3                     )\
    xxx(IncrementalCompactionEnabled,           bool,   false                 )\
    xxx(CompactionCountPerRunIncreasingThreshold, ui32, 0                     )\
    xxx(CompactionCountPerRunDecreasingThreshold, ui32, 0                     )\
    xxx(CompactionRangeCountPerRun,             ui32,   3                     )\
    xxx(MaxCompactionRangeCountPerRun,          ui32,   8                     )\
    xxx(GarbageCompactionRangeCountPerRun,      ui32,   1                     )\
    xxx(ForcedCompactionRangeCountPerRun,       ui32,   1                     )\
    xxx(CompactionCountPerRunChangingPeriod,    TDuration, Seconds(60)        )\
    xxx(BatchCompactionEnabled,                 bool,   false                 )\
    xxx(BlobPatchingEnabled,                    bool,   false                 )\
    /* If threshold is not 0, use it */                                        \
    xxx(MaxDiffPercentageForBlobPatching,       ui32,   0                     )\
                                                                               \
    xxx(CleanupThreshold,                       ui32,      10                 )\
    xxx(MaxCleanupDelay,                        TDuration, TDuration::Zero()  )\
    xxx(MinCleanupDelay,                        TDuration, TDuration::Zero()  )\
    xxx(MaxCleanupExecTimePerSecond,            TDuration, TDuration::Zero()  )\
    xxx(CleanupScoreHistorySize,                ui32,      10                 )\
    xxx(CleanupQueueBytesLimitForThrottling,    ui64,      100_MB             )\
    /* measured in overwritten blocks */                                       \
    xxx(UpdateBlobsThreshold,                   ui32,      100                )\
    xxx(MaxBlobsToCleanup,                      ui32,      100                )\
                                                                               \
    xxx(CollectGarbageThreshold,       ui32,      10                          )\
    xxx(RunV2SoftGcAtStartup,                   bool,      false              )\
    xxx(DontEnqueueCollectGarbageUponPartitionStartup,  bool,      false      )\
    xxx(HiveLockExpireTimeout,         TDuration, Seconds(30)                 )\
    xxx(TabletRebootCoolDownIncrement, TDuration, MSeconds(500)               )\
    xxx(TabletRebootCoolDownMax,       TDuration, Seconds(30)                 )\
    xxx(MinExternalBootRequestTimeout, TDuration, Seconds(1)                  )\
    xxx(MaxExternalBootRequestTimeout, TDuration, Seconds(30)                 )\
    xxx(ExternalBootRequestTimeoutIncrement, TDuration, MSeconds(500)         )\
    xxx(PipeClientRetryCount,          ui32,      4                           )\
    xxx(PipeClientMinRetryTime,        TDuration, Seconds(1)                  )\
    xxx(PipeClientMaxRetryTime,        TDuration, Seconds(4)                  )\
    xxx(FlushBlobSizeThreshold,        ui32,      4_MB                        )\
    xxx(CompactionRetryTimeout,        TDuration, Seconds(1)                  )\
    xxx(CleanupRetryTimeout,           TDuration, Seconds(1)                  )\
    xxx(MaxReadWriteRangeSize,         ui64,      4_GB                        )\
    xxx(MaxBlobRangeSize,              ui32,      128_MB                      )\
    xxx(MaxRangesPerBlob,              ui32,      8                           )\
    xxx(MaxBlobSize,                   ui32,      4_MB                        )\
    xxx(InactiveClientsTimeout,        TDuration, Seconds(9)                  )\
    xxx(AttachedDiskDestructionTimeout,TDuration, Minutes(1)                  )\
    xxx(ClientRemountPeriod,           TDuration, Seconds(4)                  )\
    xxx(InitialAddClientTimeout,       TDuration, Seconds(1)                  )\
    xxx(LocalStartAddClientTimeout,    TDuration, Minutes(1)                  )\
    xxx(MaxIORequestsInFlight,         ui32,      10                          )\
    xxx(MaxIORequestsInFlightSSD,      ui32,      1000                        )\
    xxx(AllowVersionInModifyScheme,    bool,      false                       )\
                                                                               \
    xxx(AllocationUnitSSD,                  ui32,      32                     )\
    xxx(SSDUnitReadBandwidth,               ui32,      15                     )\
    xxx(SSDUnitWriteBandwidth,              ui32,      15                     )\
    xxx(SSDMaxReadBandwidth,                ui32,      450                    )\
    xxx(SSDMaxWriteBandwidth,               ui32,      450                    )\
    xxx(RealSSDUnitReadBandwidth,           ui32,      15                     )\
    xxx(RealSSDUnitWriteBandwidth,          ui32,      15                     )\
    xxx(SSDUnitReadIops,                    ui32,      1000                   )\
    xxx(SSDUnitWriteIops,                   ui32,      1000                   )\
    xxx(SSDMaxReadIops,                     ui32,      20000                  )\
    xxx(SSDMaxWriteIops,                    ui32,      40000                  )\
    xxx(SystemSSDUnitReadBandwidth,         ui32,      15                     )\
    xxx(SystemSSDUnitWriteBandwidth,        ui32,      15                     )\
    xxx(SystemSSDMaxReadBandwidth,          ui32,      450                    )\
    xxx(SystemSSDMaxWriteBandwidth,         ui32,      450                    )\
    xxx(SystemSSDUnitReadIops,              ui32,      1000                   )\
    xxx(SystemSSDUnitWriteIops,             ui32,      1000                   )\
    xxx(SystemSSDMaxReadIops,               ui32,      20000                  )\
    xxx(SystemSSDMaxWriteIops,              ui32,      40000                  )\
    xxx(RealSSDUnitReadIops,                ui32,      400                    )\
    xxx(RealSSDUnitWriteIops,               ui32,      1000                   )\
    /* 16000 ReadBlob requests per sec utilize all our cpus                    \
     * We need cpu for at least 2 fully utilized disks                         \
     * CompactionRangeSize / (MaxBandwidth / BlockSize / 8000) = 70            \
     */                                                                        \
    xxx(SSDMaxBlobsPerRange,                ui32,      70                     )\
    xxx(SSDV2MaxBlobsPerRange,              ui32,      20                     )\
                                                                               \
    xxx(AllocationUnitHDD,                  ui32,      256                    )\
    xxx(HDDUnitReadBandwidth,               ui32,      30                     )\
    xxx(HDDUnitWriteBandwidth,              ui32,      30                     )\
    xxx(HDDMaxReadBandwidth,                ui32,      240                    )\
    xxx(HDDMaxWriteBandwidth,               ui32,      240                    )\
    xxx(RealHDDUnitReadBandwidth,           ui32,      2                      )\
    xxx(RealHDDUnitWriteBandwidth,          ui32,      1                      )\
    xxx(HDDUnitReadIops,                    ui32,      300                    )\
    xxx(HDDUnitWriteIops,                   ui32,      300                    )\
    xxx(HDDMaxReadIops,                     ui32,      2000                   )\
    xxx(HDDMaxWriteIops,                    ui32,      11000                  )\
    xxx(RealHDDUnitReadIops,                ui32,      10                     )\
    xxx(RealHDDUnitWriteIops,               ui32,      300                    )\
    /* TODO: properly calculate def value for this param for network-hdd disks \
     */                                                                        \
    xxx(HDDMaxBlobsPerRange,                ui32,      70                     )\
    xxx(HDDV2MaxBlobsPerRange,              ui32,      20                     )\
                                                                               \
    xxx(SSDMaxBlobsPerUnit,                 ui32,      0                      )\
    xxx(HDDMaxBlobsPerUnit,                 ui32,      0                      )\
                                                                               \
    xxx(AllocationUnitNonReplicatedSSD,     ui32,      93                     )\
    xxx(NonReplicatedSSDUnitReadBandwidth,  ui32,      110                    )\
    xxx(NonReplicatedSSDUnitWriteBandwidth, ui32,      82                     )\
    xxx(NonReplicatedSSDMaxReadBandwidth,   ui32,      1024                   )\
    xxx(NonReplicatedSSDMaxWriteBandwidth,  ui32,      1024                   )\
    xxx(NonReplicatedSSDUnitReadIops,       ui32,      28000                  )\
    xxx(NonReplicatedSSDUnitWriteIops,      ui32,      5600                   )\
    xxx(NonReplicatedSSDMaxReadIops,        ui32,      75000                  )\
    xxx(NonReplicatedSSDMaxWriteIops,       ui32,      75000                  )\
                                                                               \
    xxx(AllocationUnitNonReplicatedHDD,     ui32,      93                     )\
    xxx(NonReplicatedHDDUnitReadBandwidth,  ui32,      2                      )\
    xxx(NonReplicatedHDDUnitWriteBandwidth, ui32,      2                      )\
    xxx(NonReplicatedHDDMaxReadBandwidth,   ui32,      200                    )\
    xxx(NonReplicatedHDDMaxWriteBandwidth,  ui32,      200                    )\
    xxx(NonReplicatedHDDUnitReadIops,       ui32,      2                      )\
    xxx(NonReplicatedHDDUnitWriteIops,      ui32,      10                     )\
    xxx(NonReplicatedHDDMaxReadIops,        ui32,      200                    )\
    xxx(NonReplicatedHDDMaxWriteIops,       ui32,      1000                   )\
                                                                               \
    xxx(AllocationUnitMirror2SSD,      ui32,      93                          )\
    xxx(Mirror2SSDUnitReadBandwidth,   ui32,      110                         )\
    xxx(Mirror2SSDUnitWriteBandwidth,  ui32,      82                          )\
    xxx(Mirror2SSDMaxReadBandwidth,    ui32,      1024                        )\
    xxx(Mirror2SSDMaxWriteBandwidth,   ui32,      1024                        )\
    xxx(Mirror2SSDUnitReadIops,        ui32,      28000                       )\
    xxx(Mirror2SSDUnitWriteIops,       ui32,      5600                        )\
    xxx(Mirror2SSDMaxReadIops,         ui32,      75000                       )\
    xxx(Mirror2SSDMaxWriteIops,        ui32,      50000                       )\
                                                                               \
    xxx(Mirror2DiskReplicaCount,       ui32,      1                           )\
                                                                               \
    xxx(AllocationUnitMirror3SSD,      ui32,      93                          )\
    xxx(Mirror3SSDUnitReadBandwidth,   ui32,      110                         )\
    xxx(Mirror3SSDUnitWriteBandwidth,  ui32,      82                          )\
    xxx(Mirror3SSDMaxReadBandwidth,    ui32,      1024                        )\
    xxx(Mirror3SSDMaxWriteBandwidth,   ui32,      1024                        )\
    xxx(Mirror3SSDUnitReadIops,        ui32,      28000                       )\
    xxx(Mirror3SSDUnitWriteIops,       ui32,      5600                        )\
    xxx(Mirror3SSDMaxReadIops,         ui32,      75000                       )\
    xxx(Mirror3SSDMaxWriteIops,        ui32,      40000                       )\
                                                                               \
    xxx(Mirror3DiskReplicaCount,       ui32,      2                           )\
                                                                               \
    xxx(ThrottlingEnabled,             bool,      false                       )\
    xxx(ThrottlingEnabledSSD,          bool,      false                       )\
    xxx(ChangeThrottlingPolicyEnabled, bool,      false                       )\
    xxx(ThrottlingBurstPercentage,     ui32,      100                         )\
    xxx(ThrottlingMaxPostponedWeight,  ui32,      128_MB                      )\
    xxx(DefaultPostponedRequestWeight, ui32,      1_KB                        )\
    xxx(ThrottlingBoostTime,           TDuration, Minutes(30)                 )\
    xxx(ThrottlingBoostRefillTime,     TDuration, Hours(12)                   )\
    xxx(ThrottlingSSDBoostUnits,       ui32,      0                           )\
    xxx(ThrottlingHDDBoostUnits,       ui32,      4                           )\
    xxx(ThrottlerStateWriteInterval,   TDuration, Seconds(60)                 )\
                                                                               \
    xxx(StatsUploadInterval,           TDuration, Seconds(0)                  )\
                                                                               \
    xxx(AuthorizationMode,                                                     \
            NCloud::NProto::EAuthorizationMode,                                \
            NCloud::NProto::AUTHORIZATION_IGNORE                              )\
                                                                               \
    xxx(MaxThrottlerDelay,             TDuration, Seconds(25)                 )\
                                                                               \
    xxx(CompactionScoreLimitForBackpressure,            ui32,   300           )\
    xxx(CompactionScoreThresholdForBackpressure,        ui32,   100           )\
    xxx(CompactionScoreFeatureMaxValue,                 ui32,   10            )\
                                                                               \
    xxx(FreshByteCountLimitForBackpressureHDD,          ui32,   128_MB        )\
    xxx(FreshByteCountLimitForBackpressureSSD,          ui32,   128_MB        )\
    xxx(FreshByteCountThresholdForBackpressureHDD,      ui32,   40_MB         )\
    xxx(FreshByteCountThresholdForBackpressureSSD,      ui32,   40_MB         )\
    xxx(FreshByteCountFeatureMaxValue,                  ui32,   10            )\
    xxx(FreshByteCountHardLimitHDD,                     ui32,   256_MB        )\
    xxx(FreshByteCountHardLimitSSD,                     ui32,   256_MB        )\
    xxx(FreshLogicalBlocksByteCountHardLimit,           ui64,   0             )\
                                                                               \
    xxx(CleanupQueueBytesLimitForBackpressure,            ui64,   4_TB        )\
    xxx(CleanupQueueBytesThresholdForBackpressure,        ui64,   1_TB        )\
    xxx(CleanupQueueBytesFeatureMaxValue,                 ui32,   10          )\
                                                                               \
    xxx(DiskSpaceScoreThrottlingEnabled,                bool,   false         )\
                                                                               \
    xxx(MaxWriteCostMultiplier,                         ui32,   10            )\
    xxx(ChannelFreeSpaceThreshold,                      ui32,   25            )\
    xxx(ChannelMinFreeSpace,                            ui32,   10            )\
    xxx(MinChannelCount,                                ui32,   4             )\
    xxx(FreshChannelCountSSD,                           ui32,   1             )\
    xxx(FreshChannelCountHDD,                           ui32,   1             )\
                                                                               \
    xxx(ZoneBlockCount,                            ui32,   32 * MaxBlocksCount)\
    xxx(HotZoneRequestCountFactor,                 ui32,   10                 )\
    xxx(ColdZoneRequestCountFactor,                ui32,   5                  )\
    xxx(BlockListCacheSizePercentage,              ui32,   100                )\
                                                                               \
    xxx(WriteRequestBatchingEnabled,               bool,      false           )\
                                                                               \
    xxx(FreshChannelWriteRequestsEnabled,          bool,      false           )\
                                                                               \
    xxx(AllocateSeparateMixedChannels,                  bool,   false         )\
    xxx(PoolKindChangeAllowed,                          bool,   false         )\
    xxx(MixedChannelsPercentageFromMerged,              ui32,   0             )\
                                                                               \
    xxx(BlockDigestsEnabled,                            bool,   false         )\
    xxx(UseTestBlockDigestGenerator,                    bool,   false         )\
    xxx(DigestedBlocksPercentage,                       ui32,   1             )\
                                                                               \
    xxx(IndexStructuresConversionAttemptInterval,   TDuration,  Seconds(10)   )\
                                                                               \
    xxx(NonReplicatedDiskRecyclingPeriod,           TDuration,  Minutes(10)   )\
    xxx(NonReplicatedDiskRepairTimeout,             TDuration,  Minutes(10)   )\
    xxx(NonReplicatedDiskSwitchToReadOnlyTimeout,   TDuration,  Hours(1)      )\
    xxx(AgentRequestTimeout,                        TDuration,  Seconds(1)    )\
                                                                               \
    xxx(NonReplicatedAgentMinTimeout,                  TDuration,  Seconds(30))\
    xxx(NonReplicatedAgentMaxTimeout,                  TDuration,  Minutes(5) )\
    xxx(NonReplicatedAgentDisconnectRecoveryInterval,  TDuration,  Minutes(1) )\
    xxx(NonReplicatedAgentTimeoutGrowthFactor,         double,     2          )\
                                                                               \
    xxx(VolumePreemptionType,                                                  \
        NProto::EVolumePreemptionType,                                         \
        NProto::PREEMPTION_NONE                                               )\
    xxx(PreemptionPushPercentage,                  ui32,     80               )\
    xxx(PreemptionPullPercentage,                  ui32,     40               )\
                                                                               \
    xxx(DefaultTabletVersion,                      ui32,     0                )\
                                                                               \
    xxx(NonReplicatedInflightLimit,                ui32,        1024          )\
    xxx(MaxTimedOutDeviceStateDuration,            TDuration,   Minutes(20)   )\
                                                                               \
    xxx(MaxDisksInPlacementGroup,                  ui32,      5               )\
    xxx(MaxPlacementPartitionCount,                ui32,      5               )\
    xxx(MaxDisksInPartitionPlacementGroup,         ui32,      32              )\
                                                                               \
    xxx(MaxBrokenHddPlacementGroupPartitionsAfterDeviceRemoval, ui32, 1       )\
                                                                               \
    xxx(BrokenDiskDestructionDelay,                     TDuration, Seconds(5) )\
    xxx(AutomaticallyReplacedDevicesFreezePeriod,       TDuration, Seconds(0) )\
    xxx(MaxAutomaticDeviceReplacementsPerHour,          ui32,      0          )\
                                                                               \
    xxx(VolumeHistoryDuration,                     TDuration, Days(7)         )\
    xxx(VolumeHistoryCacheSize,                    ui32,      100             )\
    xxx(DeletedCheckpointHistoryLifetime,          TDuration, Days(7)         )\
    xxx(VolumeMetaHistoryDisplayedRecordLimit,     ui32,      30              )\
                                                                               \
    xxx(BytesPerPartition,                         ui64,      512_TB          )\
    xxx(BytesPerPartitionSSD,                      ui64,      512_GB          )\
    xxx(BytesPerStripe,                            ui32,      16_MB           )\
    xxx(MaxPartitionsPerVolume,                    ui32,      2               )\
    xxx(MultipartitionVolumesEnabled,              bool,      false           )\
    xxx(NonReplicatedInfraTimeout,                 TDuration, Days(1)         )\
    xxx(NonReplicatedInfraUnavailableAgentTimeout, TDuration, Hours(1)        )\
    xxx(NonReplicatedMinRequestTimeoutSSD,         TDuration, MSeconds(500)   )\
    xxx(NonReplicatedMaxRequestTimeoutSSD,         TDuration, Seconds(30)     )\
    xxx(NonReplicatedMinRequestTimeoutHDD,         TDuration, Seconds(5)      )\
    xxx(NonReplicatedMaxRequestTimeoutHDD,         TDuration, Seconds(30)     )\
    xxx(NonReplicatedMigrationStartAllowed,        bool,      false           )\
    xxx(NonReplicatedVolumeMigrationDisabled,      bool,      false           )\
    xxx(MigrationIndexCachingInterval,             ui32,      65536           )\
    xxx(MaxMigrationBandwidth,                     ui32,      100             )\
    xxx(MaxMigrationIoDepth,                       ui32,      1               )\
    xxx(ExpectedDiskAgentSize,                     ui32,      15              )\
    /* 75 devices = 5 agents */                                                \
    xxx(MaxNonReplicatedDeviceMigrationsInProgress,             ui32,      75 )\
    xxx(MaxNonReplicatedDeviceMigrationPercentageInProgress,    ui32,      5  )\
    xxx(MaxNonReplicatedDeviceMigrationBatchSize,               ui32,    1000 )\
    xxx(MirroredMigrationStartAllowed,             bool,      false           )\
    xxx(LimitMirrorDisksDeviceReplacementsPerRowEnabled,    bool,     false   )\
    xxx(PlacementGroupAlertPeriod,                 TDuration, Hours(8)        )\
    xxx(EnableLoadActor,                           bool,      false           )\
                                                                               \
    xxx(UserDataDebugDumpAllowed,                  bool,      false           )\
    xxx(CpuMatBenchNsSystemThreshold,              ui64,      3000            )\
    xxx(CpuMatBenchNsUserThreshold,                ui64,      3000            )\
    xxx(CpuLackThreshold,                          ui32,      70              )\
    xxx(InitialPullDelay,                          TDuration, Minutes(10)     )\
                                                                               \
    xxx(LogicalUsedBlocksUpdateBlockCount,         ui32,      128'000'000     )\
                                                                               \
    xxx(DumpBlockCommitIdsIntoProfileLog,          bool,      false           )\
    xxx(DumpBlobUpdatesIntoProfileLog,             bool,      false           )\
                                                                               \
    /* NBS-2451 */                                                             \
    xxx(EnableConversionIntoMixedIndexV2,          bool,      false           )\
                                                                               \
    xxx(StatsUploadDiskCount,                      ui32,      1000            )\
    xxx(StatsUploadMaxRowsPerTx,                   ui32,      10000           )\
    xxx(StatsUploadRetryTimeout,                   TDuration, Seconds(5)      )\
                                                                               \
    xxx(RemoteMountOnly,                           bool,      false           )\
    xxx(MaxLocalVolumes,                           ui32,      100             )\
                                                                               \
    xxx(EnsureDiskRegistryStateIntegrityInterval,  TDuration, Seconds(0)      )\
    xxx(DiskRegistryVolumeConfigUpdatePeriod,      TDuration, Minutes(5)      )\
    xxx(DiskRegistryAlwaysAllocatesLocalDisks,     bool,      false           )\
    xxx(DiskRegistryCleanupConfigOnRemoveHost,     bool,      false           )\
                                                                               \
    xxx(ReassignRequestRetryTimeout,               TDuration, Seconds(5)      )\
    xxx(ReassignChannelsPercentageThreshold,       ui32,      10              )\
    xxx(ReassignMixedChannelsPercentageThreshold,  ui32,      100             )\
    xxx(ReassignSystemChannelsImmediately,         bool,      false           )\
    xxx(ReassignFreshChannelsPercentageThreshold,  ui32,      100             )\
                                                                               \
    xxx(MixedIndexCacheV1Enabled,                  bool,      false           )\
    xxx(MixedIndexCacheV1SizeSSD,                  ui32,      32 * 1024       )\
                                                                               \
    xxx(MaxReadBlobErrorsBeforeSuicide,            ui32,      5               )\
    xxx(MaxWriteBlobErrorsBeforeSuicide,           ui32,      1               )\
    xxx(RejectMountOnAddClientTimeout,             bool,      false           )\
    xxx(NonReplicatedVolumeNotificationTimeout,    TDuration, Seconds(30)     )\
                                                                               \
    xxx(CoolDownTimeoutBeforeSecureErase,          TDuration, Seconds(0)      )\
    xxx(VolumeHealthNotificationEnabled,           bool,      false           )\
    xxx(NonReplicatedSecureEraseTimeout,           TDuration, Minutes(10)     )\
    xxx(MaxDevicesToErasePerDeviceNameForDefaultPoolKind,   ui32,   100       )\
    xxx(MaxDevicesToErasePerDeviceNameForLocalPoolKind,     ui32,   100       )\
    xxx(MaxDevicesToErasePerDeviceNameForGlobalPoolKind,    ui32,   1         )\
                                                                               \
    xxx(HiveProxyFallbackMode,                     bool,      false           )\
    xxx(SSProxyFallbackMode,                       bool,      false           )\
    xxx(UseSchemeCache,                            bool,      false           )\
    xxx(DontPassSchemeShardDirWhenRegisteringNodeInEmergencyMode, bool, false )\
                                                                               \
    xxx(RdmaTargetPort,                            ui32,      10020           )\
    xxx(UseNonreplicatedRdmaActor,                 bool,      false           )\
    xxx(UseRdma,                                   bool,      false           )\
    xxx(QueryAvailableStorageForResumingDevicesEnabled, bool, false           )\
    xxx(AddClientRetryTimeoutIncrement,            TDuration, MSeconds(100)   )\
    xxx(MaxNonReplicatedDiskDeallocationRequests,  ui32,      16              )\
    xxx(BalancerActionDelayInterval,               TDuration, Seconds(3)      )\
                                                                               \
    xxx(UseMirrorResync,                           bool,      false           )\
    xxx(ForceMirrorResync,                         bool,      false           )\
    xxx(ResyncIndexCachingInterval,                ui32,      65536           )\
    xxx(ResyncAfterClientInactivityInterval,       TDuration, Minutes(1)      )\
    xxx(AutoResyncPolicy,                                                      \
        NProto::EResyncPolicy,                                                 \
        NProto::EResyncPolicy::RESYNC_POLICY_MINOR_AND_MAJOR_4MB              )\
    xxx(ForceResyncPolicy,                                                     \
        NProto::EResyncPolicy,                                                 \
        NProto::EResyncPolicy::RESYNC_POLICY_MINOR_AND_MAJOR_4MB              )\
    xxx(ResyncNextRangeInterval,                   TDuration, MSeconds(1)     )\
    xxx(OptimizeFastPathReadsOnResync,             bool,      false           )\
    xxx(MirrorReadReplicaCount,                    ui32,      0               )\
                                                                               \
    xxx(PingMetricsHalfDecayInterval,              TDuration, Seconds(15)     )\
    xxx(DisableManuallyPreemptedVolumesTracking,   bool,      false           )\
                                                                               \
    xxx(DisableStartPartitionsForGc,               bool,      false           )\
                                                                               \
    xxx(AddingUnconfirmedBlobsEnabled,             bool,      false           )\
                                                                               \
    xxx(BlobCompressionRate,                       ui32,      0               )\
    xxx(VerifyBlobCompressionMetadata,             bool,      false           )\
    xxx(SerialNumberValidationEnabled,             bool,      false           )\
                                                                               \
    xxx(RejectLateRequestsAtDiskAgentEnabled,      bool,      false           )\
    xxx(AssignIdToWriteAndZeroRequestsEnabled,     bool,      false           )\
                                                                               \
    xxx(AgentListExpiredParamsCleanupInterval,     TDuration, Seconds(1)      )\
                                                                               \
    xxx(UseShadowDisksForNonreplDiskCheckpoints,   bool,      false           )\
                                                                               \
    xxx(DiskPrefixLengthWithBlockChecksumsInBlobs, ui64,      0               )\
    xxx(CheckBlockChecksumsInBlobsUponRead,        bool,      false           )\
    xxx(CachedAcquireRequestLifetime,              TDuration, Seconds(40)     )\
                                                                               \
    xxx(UnconfirmedBlobCountHardLimit,             ui32,      1000            )\
                                                                               \
    xxx(UseDirectCopyRange,                             bool,      false         )\
    xxx(MaxShadowDiskFillBandwidth,                     ui32,      512           )\
    xxx(MaxShadowDiskFillIoDepth,                       ui32,      1             )\
    xxx(BackgroundOperationsTotalBandwidth,             ui32,      1024          )\
    xxx(MinAcquireShadowDiskRetryDelayWhenBlocked,      TDuration, MSeconds(250) )\
    xxx(MaxAcquireShadowDiskRetryDelayWhenBlocked,      TDuration, Seconds(1)    )\
    xxx(MinAcquireShadowDiskRetryDelayWhenNonBlocked,   TDuration, Seconds(1)    )\
    xxx(MaxAcquireShadowDiskRetryDelayWhenNonBlocked,   TDuration, Seconds(10)   )\
    xxx(MaxAcquireShadowDiskTotalTimeoutWhenBlocked,    TDuration, Seconds(5)    )\
    xxx(MaxAcquireShadowDiskTotalTimeoutWhenNonBlocked, TDuration, Seconds(600)  )\
    xxx(WaitDependentDisksRetryRequestDelay,            TDuration, Seconds(1)    )\
                                                                                  \
    xxx(DataScrubbingEnabled,                           bool,      false         )\
    xxx(ResyncRangeAfterScrubbing,                      bool,      false         )\
    xxx(ScrubbingInterval,                              TDuration, MSeconds(50)  )\
    xxx(ScrubbingChecksumMismatchTimeout,               TDuration, Seconds(300)  )\
    xxx(ScrubbingBandwidth,                             ui64,      20            )\
    xxx(MaxScrubbingBandwidth,                          ui64,      50            )\
    xxx(MinScrubbingBandwidth,                          ui64,      5             )\
    xxx(AutomaticallyEnableBufferCopyingAfterChecksumMismatch, bool, false       )\
    xxx(ScrubbingResyncPolicy,                                                    \
        NProto::EResyncPolicy,                                                    \
        NProto::EResyncPolicy::RESYNC_POLICY_MINOR_4MB                           )\
                                                                                  \
    xxx(LaggingDevicesForMirror2DisksEnabled,     bool,      false               )\
    xxx(LaggingDevicesForMirror3DisksEnabled,     bool,      false               )\
    xxx(LaggingDeviceTimeoutThreshold,            TDuration, Seconds(5)          )\
    xxx(LaggingDevicePingInterval,                TDuration, MSeconds(500)       )\
    xxx(LaggingDeviceMaxMigrationBandwidth,       ui32,      400                 )\
    xxx(LaggingDeviceMaxMigrationIoDepth,         ui32,      1                   )\
    xxx(ResyncAfterLaggingAgentMigration,         bool,      false               )\
    xxx(MultiAgentWriteEnabled,                   bool,      false               )\
    xxx(MultiAgentWriteRequestSizeThreshold,      ui32,      0                   )\
    xxx(NetworkForwardingTimeout,                 TDuration, MSeconds(100)       )\
                                                                                  \
    xxx(OptimizeVoidBuffersTransferForReadsEnabled,     bool,      false         )\
    xxx(VolumeHistoryCleanupItemCount,                  ui32,      100'000       )\
    xxx(IdleAgentDeployByCmsDelay,                      TDuration, Hours(1)      )\
    xxx(AllowLiteDiskReallocations,                     bool,      false         )\
    xxx(DiskRegistryDisksNotificationTimeout,           TDuration, Seconds(5)    )\
    xxx(BlobStorageAsyncRequestTimeoutHDD,              TDuration, Seconds(0)    )\
    xxx(BlobStorageAsyncRequestTimeoutSSD,              TDuration, Seconds(0)    )\
                                                                               \
    xxx(EncryptionAtRestForDiskRegistryBasedDisksEnabled, bool,    false      )\
    xxx(RootKmsEncryptionForDiskRegistryBasedDisksEnabled,bool,    false      )\
    xxx(DisableFullPlacementGroupCountCalculation,        bool,    false      )\
    xxx(DiskRegistryInitialAgentRejectionThreshold,       double,    50       )\
    xxx(EnableToChangeStatesFromDiskRegistryMonpage,      bool,    false      )\
    xxx(EnableToChangeErrorStatesFromDiskRegistryMonpage, bool,    false      )\
    xxx(CalculateSplittedUsedQuotaMetric,                 bool,    false      )\
                                                                               \
    xxx(DestroyVolumeTimeout,                      TDuration, Seconds(30)     )\
    xxx(CompactionMergedBlobThresholdHDD,          ui32,      0               )\
                                                                               \
    xxx(BSGroupsPerChannelToWarmup,                ui32,      1               )\
    xxx(WarmupBSGroupConnectionsTimeout,           TDuration, Seconds(1)      )\
    xxx(AllowAdditionalSystemTablets,              bool,      false           )\
                                                                               \
    xxx(CheckRangeMaxRangeSize,                    ui32,      4_MB            )\
                                                                               \
    xxx(DisableZeroBlocksThrottlingForYDBBasedDisks,       bool,   false      )\
                                                                               \
    xxx(LocalDiskAsyncDeallocationEnabled,                 bool,   false      )\
    xxx(DoNotStopVolumeTabletOnLockLost,                   bool,   false      )\
                                                                               \
    xxx(LoadConfigsFromCmsRetryMinDelay,      TDuration,   Seconds(2)         )\
    xxx(LoadConfigsFromCmsRetryMaxDelay,      TDuration,   Seconds(512)       )\
    xxx(LoadConfigsFromCmsTotalTimeout,       TDuration,   Hours(1)           )\
                                                                               \
    xxx(MaxCompactionRangesLoadingPerTx,                   ui32,   0          )\
    xxx(MaxOutOfOrderCompactionMapChunksInflight,          ui32,   5          )\
                                                                               \
    xxx(PartitionBootTimeout,                 TDuration,   Seconds(0)         )\
    xxx(DirectWriteBandwidthQuota,            ui64,        0                  )\
    xxx(InitialRetryDelayForServiceRequests,  TDuration,   MSeconds(500)      )\
    xxx(MaxRetryDelayForServiceRequests,      TDuration,   Seconds(30)        )\
    xxx(VolumeThrottlingManagerEnabled,             bool,        false        )\
    xxx(VolumeThrottlingManagerNotificationPeriodSeconds,                      \
        TDuration,                                                             \
        Seconds(5)                                                            )\
    xxx(RetryAcquireReleaseDiskInitialDelay,  TDuration,   MSeconds(100)      )\
    xxx(RetryAcquireReleaseDiskMaxDelay,      TDuration,   Seconds(5)         )\
                                                                               \
    xxx(EnableDataIntegrityValidationForYdbBasedDisks,       bool,   false    )\
                                                                               \
    xxx(TrimFreshLogTimeout,                  TDuration,   Seconds(0)         )\
    xxx(CollectGarbageTimeoutSSD,             TDuration,   Seconds(0)         )\
    xxx(CollectGarbageTimeoutHDD,             TDuration,   Seconds(0)         )\
                                                                               \
    xxx(HiveLocalServiceCpuResourceLimit,     ui64,        0                  )\
    xxx(HiveLocalServiceMemoryResourceLimit,  ui64,        0                  )\
    xxx(HiveLocalServiceNetworkResourceLimit, ui64,        0                  )\
    xxx(DynamicNodeRegistrationTimeout,       TDuration,   Seconds(5)         )\
    xxx(AttachDetachPathsEnabled,             bool,        false              )\
    xxx(DiskRegistryDeviceStateCountersEnabled, bool,      false              )\
                                                                               \
    xxx(NonreplAllocationPolicy,                                               \
        NProto::ENonreplAllocationPolicy,                                      \
        NProto::NONREPL_ALLOC_POLICY_NOT_SPECIFIED                            )\
                                                                               \
    xxx(SendLocalTabletMetricsToHiveEnabled,  bool,        false              )\
                                                                               \
    xxx(EnableVhostDiscardForNewVolumes,      bool,        false              )\
    xxx(EnableVhostDiscardOnVolumeRestart,    bool,        false              )\
                                                                               \
    xxx(TabletExecutorRejectionThreshold,     ui32,        0                  )\
                                                                               \
    xxx(VolumeProxyPipeInactivityTimeout,     TDuration,   Minutes(1)         )\
    xxx(BaseDiskPipeKeepAliveEnabled,         bool,        false              )\
    xxx(FreshChannelZeroRequestsEnabled,      bool,        false              )\
    xxx(AttachDetachPathRequestTimeout,       TDuration,   Seconds(5)         )\
    xxx(ResourceMetricsUpdateInterval,        TDuration,   Seconds(1)         )\
    xxx(SendErrorOnAddClientConflict,         bool,        false              )\
                                                                               \
    xxx(MaxInflightAttachDetachPathRequestsProcessing, ui64,  1000            )\
    xxx(MaxInFlightCmsRequests,               ui32,        0                  )\
    xxx(VolumeBalancerMaxInProgress,          ui64,        0                  )\
    xxx(ReadBlockMaskOnCompactionOptimizationEnabled,                          \
        bool,                                                                  \
        false                                                                 )\
                                                                               \
    xxx(SplitCompactionTxEnabled,                   bool,       false         )\
    xxx(VolumeBalancerGentlePreemptionEnabled,      bool,       false         )\
    xxx(VolumeBalancerGentlePreemptionTimeout,      TDuration,  Hours(72)     )\
    xxx(SplitByCompactionRangeMaxBlobCount,         ui64,       0             )\
    xxx(VerifyRecreatedBlobMetasOnCleanup,          bool,       false         )\
                                                                               \
    xxx(AllowGentlePreemptionForRebindVolumesAction,    bool,   false         )\
                                                                               \
    xxx(MixedBlocksFilterEnabled,                   bool,       false         )\
    xxx(MixedBlocksFilterRangesToLoadPerTx,         ui64,       100           )\
    xxx(MixedBlocksFilterAllowedCpuTimePerSecond,   TDuration,  MSeconds(10)  )\
    xxx(CheckpointAwareCleanupEnabled,              bool,       false         )\
    xxx(ExtendedBlobCountersEnabled,                bool,       false         )\
    xxx(MixedBlocksCountCompactionEnabledHDD,       bool,       false         )\
    xxx(MixedBlocksCountCompactionEnabledSSD,       bool,       false         )\
    xxx(MixedBlocksCompactionMinUsedBytesHDD,       ui64,       1_MB          )\
    xxx(MixedBlocksCompactionMinUsedBytesSSD,       ui64,       128_KB        )\
    xxx(MixedBytesCountCompactionThresholdHDD,      ui32,       0             )\
    xxx(MixedBytesCountCompactionThresholdSSD,      ui32,       0             )\
    xxx(MixedBlocksCountCompactionRangeCountPerRun, ui32,       1             )\
    xxx(MixedBlocksCompactionThresholdPercentageSSD,                           \
        ui64,                                                                  \
        0                                                                     )\
    xxx(MixedBlocksCompactionThresholdPercentageHDD,                           \
        ui64,                                                                  \
        0                                                                     )\
    xxx(CompactionStatsTrackerEnabled,              bool,       false         )\
    xxx(MixedBlocksCompactionMinStoredBytesHDD,     ui64,       1_GB          )\
    xxx(MixedBlocksCompactionMinStoredBytesSSD,     ui64,       1_GB          )\
    xxx(MixedBlocksCompactionByteCountersEnabled,   bool,       false         )\
    xxx(IgnorePartitionCountInMaxBlobsPerRange,     bool,       false         )\
    xxx(VolumeBalancerEnabled,                      bool,       false         )\
    xxx(DiskRegistryBreakDevicesOnRemoveUnavailableHost,                       \
                                                 bool,      false           )\
    xxx(VolumeBalancerAutoWarningEnabled,           bool,       false         )\
    xxx(VolumeBalancerSufferCountThreshold,         ui32,       10            )\
    xxx(VolumeBalancerWarningSampleCount,           ui32,       20            )\
    xxx(VolumeBalancerSkipPushBasedOnLoad,          bool,       false         )\
    xxx(VolumeBalancerMinLoadPercentage,            ui32,       50            )\
                                                                               \
    xxx(MergedBlobsCompressionEnabled,             bool,      false           )\
    xxx(MergedBlobsCompressionChunkSize,           ui64,      32_KB           )\
    xxx(MergedBlobsCompressionMinSavingsPercent,   ui64,      0               )\
    xxx(MinHugeBlobPartSizeSSD,                    ui32,      64_KB + 1       )\
    xxx(MinHugeBlobPartSizeHDD,                    ui32,      512_KB + 1      )\

// NOTE!
// Mark the protobuf field for each RW parameter in
// cloud/blockstore/config/storage.proto with
// [(NMarkers.AllowRuntimeUpdate) = true].
// This is required for dynamic configuration.
// The corresponding unit test fails if the RW parameter's marker is missing
// or false.

// BLOCKSTORE_STORAGE_CONFIG_RW
// clang-format on

#define BLOCKSTORE_STORAGE_CONFIG(xxx)                                         \
    BLOCKSTORE_STORAGE_CONFIG_RO(xxx)                                          \
    BLOCKSTORE_STORAGE_CONFIG_RW(xxx)                                          \
    // BLOCKSTORE_STORAGE_CONFIG

#define BLOCKSTORE_STORAGE_DECLARE_CONFIG(name, type, value)                   \
    Y_DECLARE_UNUSED static const type Default##name = value;                  \
    // BLOCKSTORE_STORAGE_DECLARE_CONFIG

BLOCKSTORE_STORAGE_CONFIG(BLOCKSTORE_STORAGE_DECLARE_CONFIG)

#undef BLOCKSTORE_STORAGE_DECLARE_CONFIG

#define BLOCKSTORE_BINARY_FEATURES(xxx)                                        \
    xxx(Balancer)                                                              \
    xxx(IncrementalCompaction)                                                 \
    xxx(MultipartitionVolumes)                                                 \
    xxx(FreshChannelWriteRequests)                                             \
    xxx(MixedIndexCacheV1)                                                     \
    xxx(BatchCompaction)                                                       \
    xxx(BlobPatching)                                                          \
    xxx(UseRdma)                                                               \
    xxx(ChangeThrottlingPolicy)                                                \
    xxx(ReplaceDevice)                                                         \
    xxx(UseNonReplicatedHDDInsteadOfReplicated)                                \
    xxx(AddingUnconfirmedBlobs)                                                \
    xxx(EncryptionAtRestForDiskRegistryBasedDisks)                             \
    xxx(RootKmsEncryptionForDiskRegistryBasedDisks)                            \
    xxx(LaggingDevicesForMirror2Disks)                                         \
    xxx(LaggingDevicesForMirror3Disks)                                         \
    xxx(EnableVhostDiscardForNewVolumes)                                       \
    xxx(EnableVhostDiscardOnVolumeRestart)                                     \
    xxx(FreshBlocksWriter)                                                     \
    xxx(ReadBlockMaskOnCompactionOptimization)                                 \
    xxx(SplitCompactionTx)                                                     \
    xxx(VerifyRecreatedBlobMetasOnCleanup)                                     \
    xxx(UseRecreatedBlobMetasOnCleanup)                                        \
    xxx(DynamicGarbageCompactionThrottling)                                    \
    xxx(MixedBlocksFilter)                                                     \
    xxx(CheckpointAwareCleanup)                                                \
    xxx(CompactionStatsTracker)                                                \
    xxx(MixedBlocksCountCompactionSSD)                                         \
    xxx(MixedBlocksCountCompactionHDD)                                         \
    xxx(MergedBlobsCompression)

// BLOCKSTORE_BINARY_FEATURES

#define BLOCKSTORE_DURATION_FEATURES(xxx) xxx(MaxTimedOutDeviceStateDuration)

// BLOCKSTORE_DURATION_FEATURES

#define BLOCKSTORE_STRING_FEATURES(xxx)                                        \
    xxx(SSDSystemChannelPoolKind)                                              \
    xxx(SSDLogChannelPoolKind)                                                 \
    xxx(SSDIndexChannelPoolKind)                                               \
    xxx(SSDFreshChannelPoolKind)

// BLOCKSTORE_STRING_FEATURES

////////////////////////////////////////////////////////////////////////////////

template <typename TTarget, typename TSource>
TTarget ConvertValue(const TSource& value)
{
    return static_cast<TTarget>(value);
}

// Validate enum overrides before narrowing; accept other override types.
template <typename TValue>
bool IsValidEnumOverrideValue(i64 value)
{
    if constexpr (std::is_enum_v<TValue>) {
        if (!std::in_range<int>(value)) {
            return false;
        }

        static const auto* const descriptor =
            google::protobuf::GetEnumDescriptor<TValue>();
        return descriptor->FindValueByNumber(static_cast<int>(value)) !=
               nullptr;
    }

    return true;
}

template <>
TDuration ConvertValue<TDuration, i64>(const i64& value)
{
    return TDuration::MilliSeconds(value);
}

template <>
TDuration ConvertValue<TDuration, ui64>(const ui64& value)
{
    return TDuration::MilliSeconds(value);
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

template <>
TVector<ui32> ConvertValue(const google::protobuf::RepeatedField<ui32>& value)
{
    return TVector<ui32>(value.begin(), value.end());
}

template <>
TCertificate ConvertValue(const NCloud::NProto::TCertificate& value)
{
    return {value.GetCertFile(), value.GetCertPrivateKeyFile()};
}

template <>
TVector<NProto::TLinkedDiskFillBandwidth> ConvertValue(
    const google::protobuf::RepeatedPtrField<NProto::TLinkedDiskFillBandwidth>&
        value)
{
    TVector<NProto::TLinkedDiskFillBandwidth> v;
    for (const auto& x: value) {
        v.push_back(x);
    }
    return v;
}

template <>
THashMap<TString, NCloud::NProto::EStorageMediaKind> ConvertValue(
    const google::protobuf::RepeatedPtrField<NProto::TPoolKindToMediaKindMapping>& value)
{
    THashMap<TString, NCloud::NProto::EStorageMediaKind> res;
    for (const auto& pool: value) {
        res.emplace(pool.GetPoolKind(), pool.GetMediaKind());
    }
    return res;
}

////////////////////////////////////////////////////////////////////////////////

IOutputStream& operator <<(
    IOutputStream& out,
    NCloud::NProto::EAuthorizationMode mode)
{
    return out << EAuthorizationMode_Name(mode);
}

IOutputStream& operator <<(
    IOutputStream& out,
    NProto::ECompactionType ct)
{
    return out << ECompactionType_Name(ct);
}

IOutputStream& operator <<(
    IOutputStream& out,
    NProto::EVolumePreemptionType pt)
{
    return out << EVolumePreemptionType_Name(pt);
}

IOutputStream& operator<<(IOutputStream& out, NProto::EResyncPolicy pt)
{
    return out << NProto::EResyncPolicy_Name(pt);
}

IOutputStream& operator<<(
    IOutputStream& out,
    NProto::ENonreplAllocationPolicy pt)
{
    return out << NProto::ENonreplAllocationPolicy_Name(pt);
}

IOutputStream& operator<<(
    IOutputStream& out,
    NProto::EOverlappingRequestsPolicy orp)
{
    return out << NProto::EOverlappingRequestsPolicy_Name(orp);
}

IOutputStream& operator<<(
    IOutputStream& out,
    NProto::ERequestSplitterPolicy rsp)
{
    return out << NProto::ERequestSplitterPolicy_Name(rsp);
}

////////////////////////////////////////////////////////////////////////////////

template <typename T>
void DumpImpl(const T& t, IOutputStream& os)
{
    os << t;
}

template <typename T>
void DumpImpl(const TVector<T>& value, IOutputStream& os)
{
    for (size_t i = 0; i < value.size(); ++i) {
        if (i) {
            os << ",";
        }
        os << value[i];
    }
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
void DumpImpl(
    const TVector<NProto::TLinkedDiskFillBandwidth>& value,
    IOutputStream& os)
{
    for (size_t i = 0; i < value.size(); ++i) {
        if (i) {
            os << ",<br>";
        }
        os << value[i];
    }
}

template <>
void DumpImpl(
    const TPoolKindToMediaKindMapping& value,
    IOutputStream& os)
{
    ui32 i = 0;
    os << "{ ";
    for (const auto& [pool, kind]: value) {
        if (i++) {
            os << ",<br>";
        }
        os << "{ "
            << pool
            << ", "
            << NCloud::NProto::EStorageMediaKind_Name(kind)
            << " }";
    }
    os << "}";
}

////////////////////////////////////////////////////////////////////////////////

#define CONFIG_ITEM_IS_SET_CHECKER(name, ...)                                  \
    template <typename TProto>                                                 \
    [[nodiscard]] bool Is##name##Set(const TProto& proto)                      \
    {                                                                          \
        if constexpr (requires() { proto.name##Size(); }) {                    \
            return proto.name##Size() > 0;                                     \
        } else {                                                               \
            return proto.Has##name();                                          \
        }                                                                      \
    }

BLOCKSTORE_STORAGE_CONFIG(CONFIG_ITEM_IS_SET_CHECKER);

#undef CONFIG_ITEM_IS_SET_CHECKER

#define BLOCKSTORE_CONFIG_GET_CONFIG_VALUE(config, name, type, value) \
    (Is##name##Set(config) ? ConvertValue<type>(config.Get##name()) : value)

////////////////////////////////////////////////////////////////////////////////

template <typename TValue>
constexpr TAtomicBase ConvertToAtomicBase(const TValue& value)
{
    static_assert(std::is_nothrow_convertible<TValue, TAtomicBase>::value);
    return value;
}

template <>
constexpr TAtomicBase ConvertToAtomicBase(const TDuration& value)
{
    return value.MilliSeconds();
}

// Convert a double to the saturated ICB representation, see head comment.
template <>
TAtomicBase ConvertToAtomicBase(const double& value)
{
    // Handle unordered values before comparing against integer bounds.
    if (std::isnan(value)) {
        return 0;
    }

    // Use an exclusive upper bound: double(Max<TAtomicBase>()) may round up.
    // Return integer limits directly, without converting them through double.
    // upper == 2^63 when TAtomicBase is i64
    const double upper =
        std::ldexp(1.0, std::numeric_limits<TAtomicBase>::digits);
    if (value <= -upper) {
        return Min<TAtomicBase>();
    }
    if (value >= upper) {
        return Max<TAtomicBase>();
    }
    return static_cast<TAtomicBase>(value);
}

// ICB wrapper that retains the double default before ICB integer conversion.
// The wrapper is owned by a storage control set. Initialization and updates
// use UpdateControlDefault().
struct TDoubleControlWrapper: TControlWrapper
{
    // Last configuration value after compiled fallback and before ICB
    // conversion. Only initialization and default updates access it.
    double ConfigValue = 0;

    i64 operator=(i64 value)
    {
        return TControlWrapper::operator=(value);
    }
};

template <typename TValue>
using TStorageControlWrapper = std::conditional_t<
    std::is_same_v<TValue, double>,
    TDoubleControlWrapper,
    TControlWrapper>;

// Reset the override only when the configuration value changes. Compare double
// values in their original type; other types use the native ICB default.
// Serialize calls for each control; concurrent ICB value writes are allowed.
template <typename TValue>
void UpdateControlDefault(
    TStorageControlWrapper<TValue>& control,
    TValue configValue)
{
    const auto defaultValue = ConvertToAtomicBase(configValue);
    if constexpr (std::is_same_v<TValue, double>) {
        // Compare raw values and treat all NaNs as equal, see head comment.
        if (control.ConfigValue == configValue ||
            (std::isnan(control.ConfigValue) && std::isnan(configValue)))
        {
            return;
        }
        control.ConfigValue = configValue;
    } else {
        if (control.GetDefault() == defaultValue) {
            return;
        }
    }

    // Reset Value even when the changed double has the same integer default.
    control = defaultValue;
}

////////////////////////////////////////////////////////////////////////////////

// Holder for a feature configuration pointer.
// Intrusive reference counting allows this holder to be stored in THotSwap.
using TFeaturesConfigHolder = TWithRefCount<
    TEmbedPolicy<const NFeatures::TFeaturesConfigPtr>,
    TAtomicCounter>;

// Holder for a consistent configuration pointer.
using TStorageConfigHolder =
    TWithRefCount<TEmbedPolicy<const TStorageConfigPtr>, TAtomicCounter>;

// Combine RO and RW fields, preserving field presence.
TStorageServiceConfigPtr MakeStorageConfigProto(
    const TStorageServiceConfigPtr& roConfig,
    const TStorageServiceConfigPtr& rwConfig)
{
    if (roConfig == rwConfig) {
        return roConfig;
    }

    // Replace RW fields completely so absent fields do not retain old values.
    auto config = std::make_shared<NProto::TStorageServiceConfig>(*roConfig);
#define BLOCKSTORE_COPY_RW_FIELD(name, ...)                                    \
    if (rwConfig->Has##name()) {                                               \
        config->Set##name(rwConfig->Get##name());                              \
    } else {                                                                   \
        config->Clear##name();                                                 \
    }

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_COPY_RW_FIELD)
#undef BLOCKSTORE_COPY_RW_FIELD

    return config;
}

// Preserve double bits and native duration precision in the same scalar cell.
template <typename T>
ui64 EncodeRawValue(T value)
{
    if constexpr (std::is_same_v<T, double>) {
        return std::bit_cast<ui64>(value);
    } else if constexpr (std::is_same_v<T, TDuration>) {
        return value.GetValue();
    } else {
        return static_cast<ui64>(value);
    }
}

// Recover the getter type without scaling or truncating the stored value.
template <typename T>
T DecodeRawValue(ui64 value)
{
    if constexpr (std::is_same_v<T, double>) {
        return std::bit_cast<double>(value);
    } else if constexpr (std::is_same_v<T, TDuration>) {
        return TDuration::FromValue(value);
    } else {
        return static_cast<T>(value);
    }
}

// Raw RW values resolved from a configuration, using compiled defaults for
// absent fields.
class TRwStorageConfig
{
public:
    // Each atomic scalar contains the resolved raw RW value.
#define BLOCKSTORE_DECLARE_RAW_VALUE(name, ...)                                \
    std::atomic<ui64> name##RawValue{0};
    // BLOCKSTORE_DECLARE_RAW_VALUE

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_DECLARE_RAW_VALUE)

#undef BLOCKSTORE_DECLARE_RAW_VALUE

    // Initialize raw RW values from the supplied proto.
    explicit TRwStorageConfig(TStorageServiceConfigPtr config);

    // Set raw RW values from 'config' and retain the input proto.
    // Raw RW values are replaced, with compiled defaults used for absent
    // RW fields. Updates and access to the stored proto pointer are serialized.
    void Set(TStorageServiceConfigPtr config);

    // Return the RW proto.
    [[nodiscard]] TStorageServiceConfigPtr Get() const;

private:
    // Lock protecting updates and access to the raw configuration pointer.
    mutable TAdaptiveLock ConfigLock;
    // RW proto, with all input fields preserved.
    // Readers can retain previous versions returned by Get().
    TStorageServiceConfigPtr Config;

    // Resolve all raw RW values, using compiled defaults for absent fields.
    void StoreRawValues(const NProto::TStorageServiceConfig& config);
};

TRwStorageConfig::TRwStorageConfig(TStorageServiceConfigPtr config)
    : Config(std::move(config))
{
    StoreRawValues(*Config);
}

void TRwStorageConfig::Set(TStorageServiceConfigPtr config)
{
    with_lock (ConfigLock) {
        Config = std::move(config);
        StoreRawValues(*Config);
    }
}

TStorageServiceConfigPtr TRwStorageConfig::Get() const
{
    with_lock (ConfigLock) {
        return Config;
    }
}

void TRwStorageConfig::StoreRawValues(
    const NProto::TStorageServiceConfig& config)
{
#define BLOCKSTORE_STORE_RAW_VALUE(name, type, ...)                            \
    {                                                                          \
        const ui64 value =                                                     \
            EncodeRawValue<type>(BLOCKSTORE_CONFIG_GET_CONFIG_VALUE(           \
                config,                                                        \
                name,                                                          \
                type,                                                          \
                Default##name));                                               \
        name##RawValue.store(value, std::memory_order_relaxed);                \
    }

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_STORE_RAW_VALUE)
#undef BLOCKSTORE_STORE_RAW_VALUE
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

// The control collection owned by TStorageConfigControls and shared by storage
// configurations. It initializes one wrapper per read-write field from a raw
// proto and tracks registration with one non-owning board pointer.
struct TStorageConfigControls::TImpl
{
    // Registration-state lock. It serializes the first registration and
    // protects RegisteredBoard.
    TAdaptiveLock RegistrationLock;

    // Non-owning address of the registered board. It is null before Register(),
    // then remains equal to that board for the lifetime of this control set.
    // Access requires RegistrationLock.
    TControlBoard* RegisteredBoard = nullptr;

    // One wrapper per BLOCKSTORE_STORAGE_CONFIG_RW field. Each wrapper stores
    // the field's ICB default, allowed range, and current ICB value. Double
    // wrappers also retain the configuration value before integer conversion.
#define BLOCKSTORE_CONFIG_CONTROL(name, type, ...)                             \
    TStorageControlWrapper<type> Control##name;

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_CONFIG_CONTROL)

#undef BLOCKSTORE_CONFIG_CONTROL

    explicit TImpl(const NProto::TStorageServiceConfig& storageServiceConfig)
    {
#define BLOCKSTORE_CONFIG_RESET(name, type, value)                             \
    UpdateControlDefault<type>(                                                \
        Control##name,                                                         \
        BLOCKSTORE_CONFIG_GET_CONFIG_VALUE(                                    \
            storageServiceConfig,                                              \
            name,                                                              \
            type,                                                              \
            value));                                                           \
    // BLOCKSTORE_CONFIG_RESET

        BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_CONFIG_RESET)

#undef BLOCKSTORE_CONFIG_RESET
    }

    // Capture an explicit override with its enum-validation result.
    template <typename TValue>
    std::optional<TOverrideInfo> ReadOverrideInfo(
        const TControlWrapper& control) const
    {
        const TAtomicBase value = static_cast<TAtomicBase>(control);
        if (value == control.GetDefault()) {
            return std::nullopt;
        }

        // Retain invalid operator values so monitoring can explain the
        // fallback.
        return TOverrideInfo{
            .Value = static_cast<i64>(value),
            .IsValid = IsValidEnumOverrideValue<TValue>(value),
        };
    }

    // Return only overrides that can be applied to the field type.
    template <typename TValue>
    std::optional<i64> ReadOverride(const TControlWrapper& control) const
    {
        const auto info = ReadOverrideInfo<TValue>(control);
        return info && info->IsValid ? std::optional<i64>(info->Value)
                                     : std::nullopt;
    }
};

TStorageConfigControls::TStorageConfigControls(
    const NProto::TStorageServiceConfig& storageServiceConfig)
    : Impl(std::make_unique<TImpl>(storageServiceConfig))
{}

TStorageConfigControls::~TStorageConfigControls() = default;

void TStorageConfigControls::Register(TControlBoard& controlBoard)
{
    TGuard<TAdaptiveLock> guard(Impl->RegistrationLock);

    // Another board could replace wrappers with controls registered under the
    // same names there, so this control set remains bound to its first board.
    Y_ABORT_UNLESS(
        !Impl->RegisteredBoard || Impl->RegisteredBoard == &controlBoard);

    if (Impl->RegisteredBoard) {
        return;
    }

    bool allControlsWereInserted = true;

#define BLOCKSTORE_CONFIG_REGISTER(name, ...)                                  \
    allControlsWereInserted &= controlBoard.RegisterSharedControl(             \
        Impl->Control##name,                                                   \
        "BlockStore_" #name);                                                  \
    // BLOCKSTORE_CONFIG_REGISTER

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_CONFIG_REGISTER)

#undef BLOCKSTORE_CONFIG_REGISTER

    // Reject collisions: adopting another set's controls would replace the
    // defaults and wrappers already shared by TStorageConfig instances.
    Y_ABORT_UNLESS(allControlsWereInserted);
    Impl->RegisteredBoard = &controlBoard;
}

// Update changed defaults from the raw configuration and compiled fallbacks.
//  - compare defaults rather than values to preserve overrides of unchanged
//    parameters
//  - compare double defaults in their original type to detect fractional
//    changes
//  - write Value before Default for changed parameters; concurrent ICB value
//    writes may win or be overwritten.
void TStorageConfigControls::UpdateDefaults(
    const NProto::TStorageServiceConfig& config)
{
#define BLOCKSTORE_CONFIG_UPDATE_DEFAULT(name, type, value)                    \
    UpdateControlDefault<type>(                                                \
        Impl->Control##name,                                                   \
        BLOCKSTORE_CONFIG_GET_CONFIG_VALUE(config, name, type, value));

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_CONFIG_UPDATE_DEFAULT)

#undef BLOCKSTORE_CONFIG_UPDATE_DEFAULT
}

void TStorageConfigControls::ApplyOverridesTo(
    NProto::TStorageServiceConfig& config) const
{
#define BLOCKSTORE_APPLY_OVERRIDE(name, type, ...)                             \
    if (const auto value = Impl->ReadOverride<type>(Impl->Control##name)) {    \
        using T = decltype(config.Get##name());                                \
        config.Set##name(ConvertValue<T>(*value));                             \
    }

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_APPLY_OVERRIDE)
#undef BLOCKSTORE_APPLY_OVERRIDE
}

// Capture an override and its validation result using the field's declared
// type.
std::optional<TStorageConfigControls::TOverrideInfo>
TStorageConfigControls::GetOverrideInfo(TStringBuf name) const
{
#define BLOCKSTORE_CONFIG_GET_OVERRIDE(field, type, ...)                       \
    if (name == #field) {                                                      \
        return Impl->ReadOverrideInfo<type>(Impl->Control##field);             \
    }                                                                          \
    // BLOCKSTORE_CONFIG_GET_OVERRIDE

    BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_CONFIG_GET_OVERRIDE)

#undef BLOCKSTORE_CONFIG_GET_OVERRIDE

    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

struct TStorageConfig::TImpl
{
    // Lock serializing updates of:
    //  - RwConfig
    //  - Features
    //  - ConsistentConfig
    TAdaptiveLock UpdateLock;

    // Construction-time proto used by RO getters throughout this lifetime.
    TStorageServiceConfigPtr RoConfig;
    // RW config containing atomic raw values and the input proto.
    std::unique_ptr<TRwStorageConfig> RwConfig;
    // Latest feature rules.
    THotSwap<TFeaturesConfigHolder> Features;
    // ICB controls, or nullptr if ICB is disabled.
    // May be shared between several TStorageConfig instances.
    TStorageConfigControlsPtr Controls;

    // Prepared consistent configuration; empty within a consistent
    // configuration itself.
    THotSwap<TStorageConfigHolder> ConsistentConfig;
    // Feature rules retained for direct lookup in a consistent
    // configuration. Unset in a live configuration.
    std::optional<NFeatures::TFeaturesConfigPtr> ConsistentFeatures;
    // Reference used by a consistent configuration to return itself without
    // creating an ownership cycle.
    std::weak_ptr<const TStorageConfig> Self;

    // Prepare both parts before changing live state, then publish the result.
    // Hold UpdateLock when updating an instance already visible to readers.
    void Update(
        TStorageServiceConfigPtr rwConfig,
        NFeatures::TFeaturesConfigPtr featuresConfig);
};

void TStorageConfig::TImpl::Update(
    TStorageServiceConfigPtr rwConfig,
    NFeatures::TFeaturesConfigPtr featuresConfig)
{
    // Prepare the consistent configuration before modifying live values.
    const bool storageChanged = rwConfig != RwConfig->Get();
    const auto current = ConsistentConfig.AtomicLoad();
    const auto configProto = current && !storageChanged
                                 ? (*current->Ptr())->Impl->RoConfig
                                 : MakeStorageConfigProto(RoConfig, rwConfig);

    auto config = TStorageConfigMutablePtr(new TStorageConfig(
        std::make_unique<TImpl>(TImpl{
            .RoConfig = configProto,
            .RwConfig = std::make_unique<TRwStorageConfig>(configProto),
            .Controls = Controls,
            .ConsistentFeatures = featuresConfig})));

    config->Impl->Self = config;

    const auto configHolder =
        MakeIntrusive<TStorageConfigHolder>(std::move(config));
    const auto featuresHolder =
        MakeIntrusive<TFeaturesConfigHolder>(std::move(featuresConfig));

    // Commit without allocating after either live part has changed.
    if (storageChanged) {
        RwConfig->Set(std::move(rwConfig));
    }
    Features.AtomicStore(featuresHolder);
    ConsistentConfig.AtomicStore(configHolder);
}

////////////////////////////////////////////////////////////////////////////////

NCloud::NProto::TError TStorageConfig::VerifyParameterMarkers()
{
    const auto* descriptor = NProto::TStorageServiceConfig::descriptor();
    const auto check =
        [descriptor](const char* name, bool isRwParam) -> NCloud::NProto::TError
    {
        const auto* field = descriptor->FindFieldByName(name);
        if (!field) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder() << "Storage parameter '" << name
                                 << "' has no field in protobuf type '"
                                 << descriptor->full_name() << "'");
        }

        const auto& options = field->options();
        const bool allowed =
            options.GetExtension(NCloud::NMarkers::AllowRuntimeUpdate);
        if (allowed != isRwParam) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << (isRwParam ? "Read-Write (RW)" : "Read-Only (RO)")
                    << " storage parameter '" << name << "' "
                    << (isRwParam ? "must have " : "must not have ")
                    << "[(NMarkers.AllowRuntimeUpdate) = true] proto marker "
                    << "in '" << descriptor->full_name() << "' protobuf type");
        }

        return {};
    };

#define CHECK_RW(name, type, value)                                            \
    if (auto error = check(#name, /*isRwParam=*/true); HasError(error)) {      \
        return error;                                                          \
    }
    BLOCKSTORE_STORAGE_CONFIG_RW(CHECK_RW)
#undef CHECK_RW

#define CHECK_RO(name, type, value)                                            \
    if (auto error = check(#name, /*isRwParam=*/false); HasError(error)) {     \
        return error;                                                          \
    }
    BLOCKSTORE_STORAGE_CONFIG_RO(CHECK_RO)
#undef CHECK_RO

    return {};
}

TStorageConfig::TStorageConfig(
    NProto::TStorageServiceConfig storageServiceConfig,
    NFeatures::TFeaturesConfigPtr featuresConfig)
    : TStorageConfig(
          storageServiceConfig,
          std::move(featuresConfig),
          std::make_shared<TStorageConfigControls>(storageServiceConfig))
{}

TStorageConfig::TStorageConfig(
    NProto::TStorageServiceConfig storageServiceConfig,
    NFeatures::TFeaturesConfigPtr featuresConfig,
    TStorageConfigControlsPtr controls)
{
    auto config = std::make_shared<const NProto::TStorageServiceConfig>(
        std::move(storageServiceConfig));
    Impl = std::make_unique<TImpl>(TImpl{
        .RoConfig = config,
        .RwConfig = std::make_unique<TRwStorageConfig>(config),
        .Features = THotSwap<TFeaturesConfigHolder>(
            MakeIntrusive<TFeaturesConfigHolder>(std::move(featuresConfig))),
        .Controls = std::move(controls)});

    Impl->Update(std::move(config), GetFeaturesConfig());
}

TStorageConfig::TStorageConfig(std::unique_ptr<TImpl> impl)
    : Impl(std::move(impl))
{}

TStorageConfig::TStorageConfig(
    const TStorageConfig& other,
    NProto::TStorageServiceConfig storageServiceConfig)
    : TStorageConfig(
          std::move(storageServiceConfig),
          other.GetFeaturesConfig(),
          other.GetControls())
{}

TStorageConfig::TStorageConfig(const TStorageConfig& other)
{
    TStorageServiceConfigPtr roConfig;
    TStorageServiceConfigPtr rwConfig;
    NFeatures::TFeaturesConfigPtr featuresConfig;
    TStorageConfigControlsPtr controls;

    // Capture the consistent state under the source update lock.
    with_lock (other.Impl->UpdateLock) {
        roConfig = other.Impl->RoConfig;
        rwConfig = other.Impl->RwConfig->Get();
        featuresConfig = other.GetFeaturesConfig();
        controls = other.GetControls();
    }

    Impl = std::make_unique<TImpl>(TImpl{
        .RoConfig = std::move(roConfig),
        .RwConfig = std::make_unique<TRwStorageConfig>(rwConfig),
        .Features = THotSwap<TFeaturesConfigHolder>(
            MakeIntrusive<TFeaturesConfigHolder>(std::move(featuresConfig))),
        .Controls = std::move(controls)});

    Impl->Update(std::move(rwConfig), GetFeaturesConfig());
}

TStorageConfig::~TStorageConfig() = default;

const TStorageConfigControls::TImpl* TStorageConfig::ControlsImpl() const
{
    return Impl->Controls ? Impl->Controls->Impl.get() : nullptr;
}

TStorageConfigControlsPtr TStorageConfig::GetControls() const
{
    return Impl->Controls;
}

void TStorageConfig::UpdateControlsDefaults() const
{
    if (Impl->Controls) {
        Impl->Controls->UpdateDefaults(*GetRwStorageConfigProto());
    }
}

void TStorageConfig::SetFeaturesConfig(
    NFeatures::TFeaturesConfigPtr featuresConfig)
{
    with_lock (Impl->UpdateLock) {
        Impl->Update(Impl->RwConfig->Get(), std::move(featuresConfig));
    }
}

NFeatures::TFeaturesConfigPtr TStorageConfig::GetFeaturesConfig() const
{
    if (Impl->ConsistentFeatures) {
        return *Impl->ConsistentFeatures;
    }

    const TIntrusivePtr<TFeaturesConfigHolder> featuresHolder =
        Impl->Features.AtomicLoad();
    return *featuresHolder->Ptr();
}

void TStorageConfig::SetRwStorageConfig(NProto::TStorageServiceConfig config)
{
    auto rwConfig = std::make_shared<const NProto::TStorageServiceConfig>(
        std::move(config));

    with_lock (Impl->UpdateLock) {
        Impl->Update(std::move(rwConfig), GetFeaturesConfig());
    }
}

void TStorageConfig::SetRwStorageAndFeaturesConfig(
    NProto::TStorageServiceConfig config,
    NFeatures::TFeaturesConfigPtr featuresConfig)
{
    auto rwConfig = std::make_shared<const NProto::TStorageServiceConfig>(
        std::move(config));

    with_lock (Impl->UpdateLock) {
        Impl->Update(std::move(rwConfig), std::move(featuresConfig));
    }
}

TStorageConfigPtr TStorageConfig::GetConsistentConfig() const
{
    if (const auto config = Impl->ConsistentConfig.AtomicLoad()) {
        return *config->Ptr();
    }

    // Return this instance because it is already a consistent configuration.
    return Impl->Self.lock();
}

#define BLOCKSTORE_CONFIG_GETTER(name, type, ...)                              \
    type TStorageConfig::Get##name() const                                     \
    {                                                                          \
        return BLOCKSTORE_CONFIG_GET_CONFIG_VALUE(                             \
            (*Impl->RoConfig),                                                 \
            name,                                                              \
            type,                                                              \
            Default##name);                                                    \
    }

BLOCKSTORE_STORAGE_CONFIG_RO(BLOCKSTORE_CONFIG_GETTER)

#undef BLOCKSTORE_CONFIG_GETTER

// Return raw values (not ICB Default) when no valid ICB override exists, see
// head comment.
#define BLOCKSTORE_CONFIG_GETTER(name, type, ...)                              \
    type TStorageConfig::Get##name() const                                     \
    {                                                                          \
        if (const auto* controls = ControlsImpl()) {                           \
            if (const auto value =                                             \
                    controls->ReadOverride<type>(controls->Control##name))     \
            {                                                                  \
                return ConvertValue<type>(*value);                             \
            }                                                                  \
        }                                                                      \
        return DecodeRawValue<type>(                                           \
            Impl->RwConfig->name##RawValue.load(std::memory_order_relaxed));   \
    }                                                                          \
    // BLOCKSTORE_CONFIG_GETTER

BLOCKSTORE_STORAGE_CONFIG_RW(BLOCKSTORE_CONFIG_GETTER)

#undef BLOCKSTORE_CONFIG_GETTER

void TStorageConfig::Dump(IOutputStream& out) const
{
#define BLOCKSTORE_CONFIG_DUMP(name, ...)                                      \
    out << #name << ": ";                                                      \
    DumpImpl(Get##name(), out);                                                \
    out << Endl;                                                               \
    // BLOCKSTORE_CONFIG_DUMP

    BLOCKSTORE_STORAGE_CONFIG(BLOCKSTORE_CONFIG_DUMP);

#undef BLOCKSTORE_CONFIG_DUMP
}

void TStorageConfig::DumpHtml(IOutputStream& out) const
{
#define BLOCKSTORE_CONFIG_DUMP(name, ...)                                      \
    TABLER () {                                                                \
        TABLED () {                                                            \
            out << #name;                                                      \
        }                                                                      \
        TABLED () {                                                            \
            DumpImpl(Get##name(), out);                                        \
        }                                                                      \
    }                                                                          \
    // BLOCKSTORE_CONFIG_DUMP

    HTML (out) {
        TABLE_CLASS ("table table-condensed") {
            TABLEBODY () {
                BLOCKSTORE_STORAGE_CONFIG(BLOCKSTORE_CONFIG_DUMP);
            }
        }
    }

#undef BLOCKSTORE_CONFIG_DUMP
}

#define BLOCKSTORE_BINARY_FEATURE_GETTER(name)                                 \
    bool TStorageConfig::Is##name##FeatureEnabled(                             \
        const TString& cloudId,                                                \
        const TString& folderId,                                               \
        const TString& diskId) const                                           \
    {                                                                          \
        /* Accessing ConsistentFeatures without lock */                        \
        const TIntrusivePtr<TFeaturesConfigHolder> featuresHolder =            \
            Impl->ConsistentFeatures ? TIntrusivePtr<TFeaturesConfigHolder>()  \
                                     : Impl->Features.AtomicLoad();            \
        const auto& features = Impl->ConsistentFeatures                        \
                                   ? *Impl->ConsistentFeatures                 \
                                   : *featuresHolder->Ptr();                   \
        return features->IsFeatureEnabled(cloudId, folderId, diskId, #name);   \
    }

// BLOCKSTORE_BINARY_FEATURE_GETTER

BLOCKSTORE_BINARY_FEATURES(BLOCKSTORE_BINARY_FEATURE_GETTER)

#undef BLOCKSTORE_BINARY_FEATURE_GETTER

#define BLOCKSTORE_DURATION_FEATURE_GETTER(name)                               \
    TDuration TStorageConfig::Get##name##FeatureValue(                         \
        const TString& cloudId,                                                \
        const TString& folderId,                                               \
        const TString& diskId) const                                           \
    {                                                                          \
        /* Accessing ConsistentFeatures without lock */                        \
        const TIntrusivePtr<TFeaturesConfigHolder> featuresHolder =            \
            Impl->ConsistentFeatures ? TIntrusivePtr<TFeaturesConfigHolder>()  \
                                     : Impl->Features.AtomicLoad();            \
        const auto& features = Impl->ConsistentFeatures                        \
                                   ? *Impl->ConsistentFeatures                 \
                                   : *featuresHolder->Ptr();                   \
        const auto v =                                                         \
            features->GetFeatureValue(cloudId, folderId, diskId, #name);       \
        if (v) {                                                               \
            return TDuration::Parse(v);                                        \
        }                                                                      \
                                                                               \
        return TDuration::Zero();                                              \
    }

// BLOCKSTORE_DURATION_FEATURE_GETTER

BLOCKSTORE_DURATION_FEATURES(BLOCKSTORE_DURATION_FEATURE_GETTER)

#undef BLOCKSTORE_DURATION_FEATURE_GETTER

#define BLOCKSTORE_STRING_FEATURE_GETTER(name)                                 \
    TString TStorageConfig::Get##name##FeatureValue(                           \
        const TString& cloudId,                                                \
        const TString& folderId,                                               \
        const TString& diskId) const                                           \
    {                                                                          \
        /* Accessing ConsistentFeatures without lock */                        \
        const TIntrusivePtr<TFeaturesConfigHolder> featuresHolder =            \
            Impl->ConsistentFeatures ? TIntrusivePtr<TFeaturesConfigHolder>()  \
                                     : Impl->Features.AtomicLoad();            \
        const auto& features = Impl->ConsistentFeatures                        \
                                   ? *Impl->ConsistentFeatures                 \
                                   : *featuresHolder->Ptr();                   \
        return features->GetFeatureValue(cloudId, folderId, diskId, #name);    \
    }

// BLOCKSTORE_STRING_FEATURE_GETTER

BLOCKSTORE_STRING_FEATURES(BLOCKSTORE_STRING_FEATURE_GETTER)

#undef BLOCKSTORE_STRING_FEATURE_GETTER

TStorageConfigPtr TStorageConfig::Merge(
    TStorageConfigPtr config,
    const NProto::TStorageServiceConfig& patch)
{
    // Use one configuration state for the patch base and feature rules.
    const auto consistentConfig = config->GetConsistentConfig();
    const auto configProto = consistentConfig->GetStorageConfigProto();
    auto patchedConfigProto = *configProto;
    patchedConfigProto.MergeFrom(patch);
    if (google::protobuf::util::MessageDifferencer::Equals(
            patchedConfigProto,
            *configProto))
    {
        return config;
    }

    return std::make_shared<TStorageConfig>(
        *consistentConfig,
        std::move(patchedConfigProto));
}

ui64 GetAllocationUnit(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind mediaKind)
{
    using namespace NCloud::NProto;

    ui64 unit = 0;
    switch (mediaKind) {
        case STORAGE_MEDIA_SSD:
            unit = config.GetAllocationUnitSSD() * 1_GB;
            break;

        case STORAGE_MEDIA_SSD_NONREPLICATED:
            unit = config.GetAllocationUnitNonReplicatedSSD() * 1_GB;
            break;

        case STORAGE_MEDIA_HDD_NONREPLICATED:
            unit = config.GetAllocationUnitNonReplicatedHDD() * 1_GB;
            break;

        case STORAGE_MEDIA_SSD_MIRROR2:
            unit = config.GetAllocationUnitMirror2SSD() * 1_GB;
            break;

        case STORAGE_MEDIA_SSD_MIRROR3:
            unit = config.GetAllocationUnitMirror3SSD() * 1_GB;
            break;

        case STORAGE_MEDIA_SSD_LOCAL:
        case STORAGE_MEDIA_HDD_LOCAL:
            unit = 4_KB;   // custom pool can have any size
            break;

        default:
            unit = config.GetAllocationUnitHDD() * 1_GB;
            break;
    }

    Y_ABORT_UNLESS(
        unit != 0);   // TODO: this check should be moved to nbs startup

    return unit;
}

ui32 GetFlushThreshold(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind mediaKind,
    ui64 partitionByteCount)
{
    const bool isSSD = mediaKind == NCloud::NProto::STORAGE_MEDIA_SSD;
    const ui32 thresholdPerUnit =
        isSSD ? config.GetFlushThresholdPerAllocationUnitSSD()
              : config.GetFlushThresholdPerAllocationUnitHDD();
    const ui32 maxThreshold = isSSD ? config.GetMaxFlushThresholdSSD()
                                    : config.GetMaxFlushThresholdHDD();
    if (!thresholdPerUnit || !maxThreshold) {
        return isSSD ? config.GetFlushThresholdSSD()
                     : config.GetFlushThresholdHDD();
    }

    const ui64 unit = GetAllocationUnit(config, mediaKind);
    const double unitCount =
        static_cast<double>(Max(partitionByteCount, unit)) / unit;
    const double scaledThreshold = unitCount * thresholdPerUnit;

    return static_cast<ui32>(
        Min(scaledThreshold, static_cast<double>(maxThreshold)));
}

TStorageConfig::TValueByName TStorageConfig::GetValueByName(
    const TString& name) const
{
    const auto config = GetStorageConfigProto();
    auto descriptor = config->GetDescriptor()->FindFieldByName(name);
    using TStatus = TStorageConfig::TValueByName::ENameStatus;

    if (descriptor == nullptr) {
        return TStorageConfig::TValueByName{TStatus::NotFound};
    }

    const auto* reflection = NProto::TStorageServiceConfig::GetReflection();
    if (!reflection->HasField(*config, descriptor)) {
        return TStorageConfig::TValueByName{TStatus::FoundInDefaults};
    }

    TString value;
    google::protobuf::TextFormat::PrintFieldValueToString(
        *config,
        descriptor,
        -1,
        &value);

    return {value};
}

TStorageServiceConfigPtr TStorageConfig::GetStorageConfigProto() const
{
    // A consistent configuration is built from the combined raw RO/RW proto,
    // retained in its RoConfig with field presence preserved. That proto has
    // the construction-time RO and current RW fields required by this method.
    const auto config = Impl->ConsistentConfig.AtomicLoad();
    // When called on a consistent configuration, ConsistentConfig is empty, so
    // read RoConfig directly.
    return config ? (*config->Ptr())->Impl->RoConfig : Impl->RoConfig;
}

TStorageServiceConfigPtr TStorageConfig::GetRoStorageConfigProto() const
{
    return Impl->RoConfig;
}

TStorageServiceConfigPtr TStorageConfig::GetRwStorageConfigProto() const
{
    return Impl->RwConfig->Get();
}

NProto::TStorageServiceConfig
TStorageConfig::GetEffectiveStorageConfigProto() const
{
    auto proto = *GetStorageConfigProto();
    if (Impl->Controls) {
        Impl->Controls->ApplyOverridesTo(proto);
    }
    return proto;
}

void AdaptNodeRegistrationParams(
    const TString& overriddenNodeType,
    const NProto::TServerConfig& serverConfig,
    NProto::TStorageServiceConfig& storageConfig)
{
    if (!storageConfig.HasNodeRegistrationMaxAttempts() &&
        serverConfig.HasNodeRegistrationMaxAttempts())
    {
        storageConfig.SetNodeRegistrationMaxAttempts(
            serverConfig.GetNodeRegistrationMaxAttempts());
    }

    if (!storageConfig.HasNodeRegistrationTimeout() &&
        serverConfig.HasNodeRegistrationTimeout())
    {
        storageConfig.SetNodeRegistrationTimeout(
            serverConfig.GetNodeRegistrationTimeout());
    }

    if (!storageConfig.HasNodeRegistrationErrorTimeout() &&
        serverConfig.HasNodeRegistrationErrorTimeout())
    {
        storageConfig.SetNodeRegistrationErrorTimeout(
            serverConfig.GetNodeRegistrationErrorTimeout());
    }

    if (!storageConfig.HasNodeRegistrationToken() &&
        serverConfig.HasNodeRegistrationToken())
    {
        storageConfig.SetNodeRegistrationToken(
            serverConfig.GetNodeRegistrationToken());
    }

    if (!storageConfig.HasEnableVhostDiscardForNewVolumes() &&
        serverConfig.HasVhostDiscardEnabled())
    {
        storageConfig.SetEnableVhostDiscardForNewVolumes(
            serverConfig.GetVhostDiscardEnabled());
    }

    if (overriddenNodeType) {
        storageConfig.SetNodeType(overriddenNodeType);
    }

    if (!storageConfig.HasNodeType() && serverConfig.HasNodeType()) {
        storageConfig.SetNodeType(serverConfig.GetNodeType());
    }
}

TLinkedDiskFillBandwidth GetLinkedDiskFillBandwidth(
    const TStorageConfig& config,
    NCloud::NProto::EStorageMediaKind leaderMediaKind,
    NCloud::NProto::EStorageMediaKind followerMediaKind)
{
    const auto leaderBandwidth = GetBandwidth(config, leaderMediaKind);
    const auto followerBandwidth = GetBandwidth(config, followerMediaKind);

    return TLinkedDiskFillBandwidth{
        .Bandwidth =
            Min(leaderBandwidth.GetReadBandwidth(),
                followerBandwidth.GetWriteBandwidth()),
        .IoDepth =
            Min(leaderBandwidth.GetReadIoDepth(),
                followerBandwidth.GetWriteIoDepth())};
}

}   // namespace NCloud::NBlockStore::NStorage
