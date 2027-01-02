#include "tablet_counters.h"

#include <cloud/filestore/libs/diagnostics/config.h>
#include <cloud/filestore/libs/diagnostics/metrics/label.h>
#include <cloud/filestore/libs/diagnostics/metrics/operations.h>

#include <util/generic/singleton.h>

namespace NCloud::NFileStore::NStorage {

using namespace NMetrics;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

void RegisterSensor(
    IMetricsRegistry& registry,
    TString name,
    const std::atomic<i64>& source,
    EAggregationType aggrType,
    EMetricType metrType)
{
    registry.Register(
        {CreateSensor(std::move(name))},
        source,
        aggrType,
        metrType);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_COUNTER_NAME(name, category, ...)    #category "/" #name,

const char* const TIndexTabletCounters::TransactionTypeNames[] = {
    FILESTORE_TABLET_TRANSACTIONS(FILESTORE_COUNTER_NAME, Tx)
};

#undef FILESTORE_COUNTER_NAME

////////////////////////////////////////////////////////////////////////////////

TTabletCountersPtr CreateIndexTabletCounters()
{
    struct TInitializer
    {
        TTabletCountersDesc SimpleCounters = BuildTabletCounters(
            0 /* counter */,
            nullptr /* counterNames */,
            TIndexTabletCounters::TX_SIZE,
            TIndexTabletCounters::TransactionTypeNames,
            TxSimpleCounters());

        TTabletCountersDesc CumulativeCounters = BuildTabletCounters(
            0 /* counter */,
            nullptr /* counterNames */,
            TIndexTabletCounters::TX_SIZE,
            TIndexTabletCounters::TransactionTypeNames,
            TxCumulativeCounters());

        TTabletCountersDesc PercentileCounters = BuildTabletCounters(
            0 /* counter */,
            nullptr /* counterNames */,
            TIndexTabletCounters::TX_SIZE,
            TIndexTabletCounters::TransactionTypeNames,
            TxPercentileCounters());
    };

    const auto& initializer = Default<TInitializer>();

    return CreateTabletCountersWithTxTypes(
        initializer.SimpleCounters,
        initializer.CumulativeCounters,
        initializer.PercentileCounters);
}

////////////////////////////////////////////////////////////////////////////////

TTabletMetrics::TTabletMetrics(IMetricsRegistryPtr metricsRegistry)
    : StorageRegistry(CreateScopedMetricsRegistry(
        {CreateLabel("component", "storage")},
        metricsRegistry))
    , StorageFsRegistry(CreateScopedMetricsRegistry({
        CreateLabel("component", "storage_fs"),
        CreateLabel("host", "cluster")},
        metricsRegistry))
    , FsRegistry(CreateMetricsRegistryStub())
    , AggregatableFsRegistry(CreateMetricsRegistryStub())
{}

TTabletMetrics::~TTabletMetrics()
{
    MaxUsedQuota.Unregister(MaxUsedQuotaKey);
    ReadDataPostponed.Unregister(ReadDataPostponedKey);
    WriteDataPostponed.Unregister(WriteDataPostponedKey);
}

////////////////////////////////////////////////////////////////////////////////

void TTabletMetrics::Register(
    const TString& fsId,
    const TString& cloudId,
    const TString& folderId,
    const TString& mediaKind,
    bool isFastShard)
{
    if (Initialized) {
        return;
    }

    auto totalKindRegistry = CreateScopedMetricsRegistry(
        {CreateLabel("type", mediaKind)},
        StorageRegistry);

    FsRegistry = CreateScopedMetricsRegistry(
        {
            CreateLabel("filesystem", fsId),
            CreateLabel("cloud", cloudId),
            CreateLabel("folder", folderId),
        },
        StorageFsRegistry);
    AggregatableFsRegistry = CreateScopedMetricsRegistry(
        {},
        {std::move(totalKindRegistry), FsRegistry});

#define REGISTER(registry, name, aggrType, metrType)                           \
    RegisterSensor(*registry, #name, name, aggrType, metrType)                 \
// REGISTER

#define REGISTER_AGGREGATABLE_SUM(name, metrType)                              \
    REGISTER(                                                                  \
        AggregatableFsRegistry,                                                \
        name,                                                                  \
        EAggregationType::AT_SUM,                                              \
        metrType)                                                              \
// REGISTER_AGGREGATABLE_SUM

#define REGISTER_AGGREGATABLE_SUM_EXT(name, metrName, metrType)                \
    RegisterSensor(                                                            \
        *AggregatableFsRegistry,                                               \
        metrName,                                                              \
        name,                                                                  \
        EAggregationType::AT_SUM,                                              \
        metrType)                                                              \
// REGISTER_AGGREGATABLE_SUM_EXT

#define REGISTER_AGGREGATABLE_MAX(name, metrType)                              \
    REGISTER(AggregatableFsRegistry, name, EAggregationType::AT_MAX, metrType) \
    // REGISTER_AGGREGATABLE_MAX

#define REGISTER_LOCAL(name, metrType)                                         \
    REGISTER(                                                                  \
        FsRegistry,                                                            \
        name,                                                                  \
        EAggregationType::AT_SUM,                                              \
        metrType)                                                              \
// REGISTER_LOCAL

    REGISTER_AGGREGATABLE_SUM(TotalBytesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UsedBytesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        AggregateUsedBytesCount,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(TotalNodesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UsedNodesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        AggregateUsedNodesCount,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(UsedSessionsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UsedHandlesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UsedDirectHandlesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(SevenBytesHandlesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        NodeExistsWhileCreatingInShardCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        CreateNodeInShardRetryCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        ReplayedCreateNodeInShardRequestsCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UsedLocksCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(StatefulSessionsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(StatelessSessionsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(ActiveSessionsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(OrphanSessionsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(SessionTimeouts, EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(SessionCleanupAttempts, EMetricType::MT_DERIVATIVE);

    //
    // Only FastShard tablets report the FastShard stats. IsFastShard doesn't
    // change during the life of the tablet actor: the tablet restarts when it
    // becomes a FastShard.
    //

    if (isFastShard) {
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedNodesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalNodesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedNamesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalNamesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedHandlesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalHandlesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedPagesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalPagesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedSessionsCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalSessionsCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedLocksCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalLocksCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardUsedDupCacheEntriesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardTotalDupCacheEntriesCount,
            EMetricType::MT_ABSOLUTE);
        REGISTER_AGGREGATABLE_SUM(
            FastShardStatsCollectionErrors,
            EMetricType::MT_DERIVATIVE);
    }

    REGISTER_LOCAL(
        StrictFileSystemSizeEnforcementEnabled,
        EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(DirectoryCreationInShardsEnabled, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(ServerWriteBackCacheEnabled, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(
        ServerWriteBackCacheFlushWritesInParallelEnabled,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(ReassignCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(WritableChannelCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UnwritableChannelCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(ChannelsToMoveCount, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(
        ReadAheadCacheHitCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        ReadAheadCacheNodeCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        ReadNodeCacheBypassCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        ReadAheadCacheBypassCount,
        EMetricType::MT_DERIVATIVE);

    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateROCacheHitCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateROCacheMissCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateRWCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodesCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodesCapacity,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodeRefsCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodeRefsCapacity,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodeAttrsCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodeAttrsCapacity,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodeRefsExhaustivenessCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateNodeRefsExhaustivenessCapacity,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        InMemoryIndexStateIsExhaustive,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(
        MixedIndexLoadedRanges,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        MixedIndexOffloadedRanges,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(FreshBytesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(FreshBytesItemCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(DeletedFreshBytesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(MixedBytesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(MixedBlobsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(DeletionMarkersCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        LargeDeletionMarkersCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(GarbageQueueSize, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(GarbageBytesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(FreshBlocksCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(CMMixedBlobsCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(CMDeletionMarkersCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(CMGarbageBlocksCount, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(IsWriteAllowed, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(FlushBackpressureValue, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(FlushBackpressureThreshold, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(FlushBytesBackpressureValue, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(FlushBytesBackpressureThreshold, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(
        FlushBytesItemCountBackpressureValue,
        EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(
        FlushBytesItemCountBackpressureThreshold,
        EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(CompactionBackpressureValue, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(CompactionBackpressureThreshold, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(CleanupBackpressureValue, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(CleanupBackpressureThreshold, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(CollectGarbageBackpressureValue, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(
        CollectGarbageBackpressureThreshold,
        EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(CollectCommitId, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(IdleTime, EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(BusyTime, EMetricType::MT_DERIVATIVE);

    REGISTER_LOCAL(TabletStartTimestamp, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(TabletId, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(TabletGeneration, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(HasOverrides, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(ShardsCount, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(AllocatedCompactionRangesCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(UsedCompactionRangesCount, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_MAX(
        HandleStatsByNodeMaxSize,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        HandleStatsByNodeSumSize,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_MAX(
        HandleStatsByNodeMaxTotalSize,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        HandleStatsByNodeSumTotalSize,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(
        NodesOpenForWritingBySingleSession,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        NodesOpenForWritingByMultipleSessions,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        NodesOpenForReadingBySingleSession,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        NodesOpenForReadingByMultipleSessions,
        EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(OrphanNodesCount, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(
        DeferredNodeDestructionCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        DeferredNodeDestructionsCompleted,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        DeferredNodeDestructionsCancelled,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        NodeDestructionsDeferralSkipped,
        EMetricType::MT_DERIVATIVE);

    REGISTER_AGGREGATABLE_SUM(
        InvalidateNodeEventSendCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        InvalidateNodeRefEventSendCount,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        InvalidateNodeXAttrEventSendCount,
        EMetricType::MT_DERIVATIVE);

    REGISTER_AGGREGATABLE_SUM(
        FileSystemEventsSubscriberRegistryNodeCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        FileSystemEventsSubscriberRegistryNodeRefCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        FileSystemEventsSubscriberRegistryClientCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        FileSystemEventsSubscriberRegistryExtraPageCount,
        EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(
        FileSystemEventsSubscriberRegistryNodeXAttrCount,
        EMetricType::MT_ABSOLUTE);

    // Throttling
    REGISTER_LOCAL(MaxReadBandwidth, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(MaxWriteBandwidth, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(MaxReadIops, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(MaxWriteIops, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(RejectedRequests, EMetricType::MT_DERIVATIVE);
    REGISTER_LOCAL(PostponedRequests, EMetricType::MT_DERIVATIVE);
    REGISTER_LOCAL(UsedQuota, EMetricType::MT_DERIVATIVE);
    MaxUsedQuotaKey = MaxUsedQuota.Register(
        FsRegistry,
        {CreateSensor("MaxUsedQuota")},
        EAggregationType::AT_MAX);
    ReadDataPostponedKey = ReadDataPostponed.Register(
        FsRegistry,
        {CreateLabel("request", "ReadData"), CreateLabel("histogram", "ThrottlerDelay")});
    WriteDataPostponedKey = WriteDataPostponed.Register(
        FsRegistry,
        {CreateLabel("request", "WriteData"), CreateLabel("histogram", "ThrottlerDelay")});

    REGISTER_AGGREGATABLE_SUM(
        UncompressedBytesWritten,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        CompressedBytesWritten,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        CompressedBytesCalculated,
        EMetricType::MT_DERIVATIVE);
    REGISTER_AGGREGATABLE_SUM(
        ZeroBytesWritten,
        EMetricType::MT_DERIVATIVE);

#define FILESTORE_TABLET_METRICS_REGISTER_REQUEST(name, ...)                   \
    AggregatableFsRegistry->Register(                                          \
        {CreateLabel("request", #name), CreateSensor("Count")},                \
        name.Count,                                                            \
        EAggregationType::AT_SUM,                                              \
        EMetricType::MT_DERIVATIVE);                                           \
                                                                               \
    AggregatableFsRegistry->Register(                                          \
        {CreateLabel("request", #name), CreateSensor("RequestBytes")},         \
        name.RequestBytes,                                                     \
        EAggregationType::AT_SUM,                                              \
        EMetricType::MT_DERIVATIVE);                                           \
                                                                               \
    AggregatableFsRegistry->Register(                                          \
        {CreateLabel("request", #name), CreateSensor("TimeSumUs")},            \
        name.TimeSumUs,                                                        \
        EAggregationType::AT_SUM,                                              \
        EMetricType::MT_DERIVATIVE);                                           \
                                                                               \
// FILESTORE_TABLET_METRICS_REGISTER_REQUEST

    FILESTORE_TABLET_METRICS_REQUESTS(FILESTORE_TABLET_METRICS_REGISTER_REQUEST)

#undef FILESTORE_TABLET_METRICS_REGISTER_REQUEST

    AggregatableFsRegistry->Register(
        {CreateLabel("request", "ListNodes"), CreateSensor("RequestedBytesPrecharge")},
        ListNodesExtra.RequestedBytesPrecharge,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);
    AggregatableFsRegistry->Register(
        {CreateLabel("request", "ListNodes"), CreateSensor("PrepareAttempts")},
        ListNodesExtra.PrepareAttempts,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);
    AggregatableFsRegistry->Register(
        {CreateLabel("request", "ListNodes"), CreateSensor("ResponseNodeRefs")},
        ListNodesExtra.ResponseNodeRefs,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);
    AggregatableFsRegistry->Register(
        {CreateLabel("request", "LoadNodeRefs"),
         CreateSensor("RequestedRowsPrecharge")},
        LoadNodeRefsExtra.RequestedRowsPrecharge,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);
    AggregatableFsRegistry->Register(
        {CreateLabel("request", "LoadNodeRefs"),
         CreateSensor("PrepareAttempts")},
        LoadNodeRefsExtra.PrepareAttempts,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);
    AggregatableFsRegistry->Register(
        {CreateLabel("request", "LoadNodeRefs"),
         CreateSensor("LoadedNodeRefs")},
        LoadNodeRefsExtra.LoadedNodeRefs,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);

    AggregatableFsRegistry->Register(
        {CreateLabel("request", "CreateHandle"), CreateSensor("GuestKeepCacheSet")},
        CreateHandleExtra.GuestKeepCacheSet,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);
    AggregatableFsRegistry->Register(
        {CreateLabel("request", "CreateHandle"),
         CreateSensor("AsyncDeferredByPendingWrite")},
        CreateHandleExtra.AsyncDeferredByPendingWrite,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);

    AggregatableFsRegistry->Register(
        {CreateLabel("request", "Compaction"), CreateSensor("DudCount")},
        CompactionExtra.DudCount,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);

    AggregatableFsRegistry->Register(
        {CreateLabel("request", "ConfirmAddData"), CreateSensor("DeferredCount")},
        ConfirmAddDataExtra.DeferredCount,
        EAggregationType::AT_SUM,
        EMetricType::MT_DERIVATIVE);

    REGISTER_LOCAL(MaxBlobsInRange, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(MaxDeletionsInRange, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(MaxGarbageBlocksInRange, EMetricType::MT_ABSOLUTE);

    REGISTER_LOCAL(CurrentLoad, EMetricType::MT_ABSOLUTE);
    REGISTER_LOCAL(Suffer, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(OverloadedCount, EMetricType::MT_DERIVATIVE);

    //
    // Exporting this metric to be able to see what's our tablet actor's opinion
    // about its own CPU usage. ActorSystem's ElapsedMicrosecByActivity metric
    // should in theory give the same value but being able to verify it via
    // an explicit counter is useful.
    //

    REGISTER_AGGREGATABLE_SUM(CPUUsageMicros, EMetricType::MT_DERIVATIVE);
    REGISTER_LOCAL(CPUUsageRate, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(OpLogEntryCount, EMetricType::MT_ABSOLUTE);
    REGISTER_AGGREGATABLE_SUM(ResponseLogEntryCount, EMetricType::MT_ABSOLUTE);

    REGISTER_AGGREGATABLE_SUM(
        RenameNotSupportedErrorCount,
        EMetricType::MT_DERIVATIVE);

    REGISTER_AGGREGATABLE_SUM(
        ShardBalancerUpdateErrorCount,
        EMetricType::MT_DERIVATIVE);

#undef REGISTER_LOCAL
#undef REGISTER_AGGREGATABLE_SUM
#undef REGISTER

    BusyIdleCalc.Register(&BusyTime, &IdleTime);

    Initialized = true;
}

////////////////////////////////////////////////////////////////////////////////

void TTabletMetrics::UpdatePerformanceMetrics(
    TInstant now,
    const TDiagnosticsConfig& diagConfig,
    const NProto::TFileSystem& fileSystem)
{
    const ui32 expectedParallelism = 32;
    double load = 0;
    bool suffer = false;
    auto calcSufferAndLoadCustom = [&] (
        const TRequestPerformanceProfile& rpp,
        const TTabletRequestMetrics& rm,
        ui64 averageRequestWeight,
        double weightRate)
    {
        if (!rpp.RPS) {
            return;
        }

        load += rm.RPS(now) / rpp.RPS;
        ui64 expectedLatencyUs = 1'000'000 / rpp.RPS;
        if (rpp.Throughput) {
            expectedLatencyUs +=
                1'000'000 * averageRequestWeight / rpp.Throughput;
            load += weightRate / rpp.Throughput;
        }

        const auto averageLatency = rm.AverageLatency();
        suffer |= TDuration::MicroSeconds(expectedLatencyUs)
            < averageLatency / expectedParallelism;
    };
    auto calcSufferAndLoad = [&] (
        const TRequestPerformanceProfile& rpp,
        const TTabletRequestMetrics& rm)
    {
        calcSufferAndLoadCustom(
            rpp,
            rm,
            rm.AverageRequestSize(),
            rm.Throughput(now));
    };

    const auto& pp =
        fileSystem.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
        ? diagConfig.GetSSDFileSystemPerformanceProfile()
        : diagConfig.GetHDDFileSystemPerformanceProfile();

    calcSufferAndLoad(pp.Read, ReadData);
    calcSufferAndLoad(pp.Read, DescribeData);
    calcSufferAndLoad(pp.Write, WriteData);
    calcSufferAndLoad(pp.Write, AddData);
    calcSufferAndLoad(pp.Write, AddDataUnconfirmed);
    calcSufferAndLoadCustom(
        pp.ListNodes,
        ListNodes,
        ListNodes.AveragePerRequest(
            ListNodesExtra.ResponseNodeRefs,
            ListNodesExtra.PrevResponseNodeRefs),
        ListNodes.Rate(
            now,
            ListNodesExtra.ResponseNodeRefs,
            ListNodesExtra.PrevResponseNodeRefs));
    calcSufferAndLoad(pp.GetNodeAttr, GetNodeAttr);
    calcSufferAndLoad(pp.CreateHandle, CreateHandle);
    calcSufferAndLoad(pp.DestroyHandle, DestroyHandle);
    calcSufferAndLoad(pp.CreateNode, CreateNode);
    calcSufferAndLoad(pp.RenameNode, RenameNode);
    calcSufferAndLoad(pp.UnlinkNode, UnlinkNode);
    calcSufferAndLoad(pp.StatFileStore, StatFileStore);

    Store(CurrentLoad, load * 1000);
    Store(Suffer, load < 1 ? suffer : 0);
}

////////////////////////////////////////////////////////////////////////////////

i64 TTabletMetrics::CalculateNetworkRequestBytes(
    ui32 nonNetworkMetricsBalancingFactor)
{
    i64 sumRequestBytes =
        ReadBlob.RequestBytes + WriteBlob.RequestBytes +
        WriteData.RequestBytes +
        (DescribeData.Count + AddData.Count + AddDataUnconfirmed.Count + ReadData.Count) *
            nonNetworkMetricsBalancingFactor;
    auto delta = sumRequestBytes - LastNetworkMetric;
    LastNetworkMetric = sumRequestBytes;
    return delta;
}

}   // namespace NCloud::NFileStore::NStorage
