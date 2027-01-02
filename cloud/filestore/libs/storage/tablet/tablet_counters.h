#pragma once

#include "public.h"

#include "tablet_tx.h"

#include <cloud/filestore/libs/diagnostics/metrics/histogram.h>
#include <cloud/filestore/libs/diagnostics/metrics/key.h>
#include <cloud/filestore/libs/diagnostics/metrics/public.h>
#include <cloud/filestore/libs/diagnostics/metrics/window_calculator.h>

#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/core/tablet_counters.h>
#include <cloud/filestore/libs/storage/model/block_buffer.h>
#include <cloud/filestore/libs/storage/tablet/model/request_metrics.h>

#include <cloud/storage/core/libs/diagnostics/busy_idle_calculator.h>

#include <contrib/ydb/core/tablet/tablet_counters_protobuf.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_TABLET_STATS(xxx, ...)                                       \
    xxx(UsedNodesCount,         __VA_ARGS__)                                   \
    xxx(UsedSessionsCount,      __VA_ARGS__)                                   \
    xxx(UsedHandlesCount,       __VA_ARGS__)                                   \
    xxx(UsedLocksCount,         __VA_ARGS__)                                   \
    xxx(UsedBlocksCount,        __VA_ARGS__)                                   \
                                                                               \
    xxx(FreshBlocksCount,           __VA_ARGS__)                               \
    xxx(MixedBlocksCount,           __VA_ARGS__)                               \
    xxx(MixedBlobsCount,            __VA_ARGS__)                               \
    xxx(DeletionMarkersCount,       __VA_ARGS__)                               \
    xxx(GarbageQueueSize,           __VA_ARGS__)                               \
    xxx(GarbageBlocksCount,         __VA_ARGS__)                               \
    xxx(CheckpointNodesCount,       __VA_ARGS__)                               \
    xxx(CheckpointBlocksCount,      __VA_ARGS__)                               \
    xxx(CheckpointBlobsCount,       __VA_ARGS__)                               \
    xxx(FreshBytesCount,            __VA_ARGS__)                               \
    xxx(DeletedFreshBytesCount,     __VA_ARGS__)                               \
    xxx(LastCollectCommitId,        __VA_ARGS__)                               \
    xxx(LargeDeletionMarkersCount,  __VA_ARGS__)                               \
// FILESTORE_TABLET_STATS

////////////////////////////////////////////////////////////////////////////////

struct TIndexTabletCounters
{
    enum ETransactionType
    {
#define FILESTORE_TRANSACTION_TYPE(name, ...)      TX_##name,

        FILESTORE_TABLET_TRANSACTIONS(FILESTORE_TRANSACTION_TYPE)
        TX_SIZE

#undef FILESTORE_TRANSACTION_TYPE
    };
    static const char* const TransactionTypeNames[TX_SIZE];
};

////////////////////////////////////////////////////////////////////////////////

using TTabletCountersPtr = std::unique_ptr<NKikimr::TTabletCountersWithTxTypes>;
TTabletCountersPtr CreateIndexTabletCounters();

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_TABLET_METRICS_REQUESTS_INTERNAL(xxx, ...)                   \
    xxx(ReadBlob,                                       __VA_ARGS__)           \
    xxx(WriteBlob,                                      __VA_ARGS__)           \
    xxx(PatchBlob,                                      __VA_ARGS__)           \
// FILESTORE_TABLET_METRICS_REQUESTS_INTERNAL

#define FILESTORE_TABLET_METRICS_REQUESTS_PRIVATE(xxx, ...)                    \
    xxx(DescribeData,                                   __VA_ARGS__)           \
    xxx(GenerateBlobIds,                                __VA_ARGS__)           \
    xxx(AddData,                                        __VA_ARGS__)           \
    xxx(AddDataUnconfirmed,                             __VA_ARGS__)           \
    xxx(ConfirmAddData,                                 __VA_ARGS__)           \
    xxx(CancelAddData,                                  __VA_ARGS__)           \
    xxx(GetStorageStats,                                __VA_ARGS__)           \
    xxx(GetNodeAttrBatch,                               __VA_ARGS__)           \
    xxx(RenameNodeInDestination,                        __VA_ARGS__)           \
    xxx(PrepareUnlinkDirectoryNodeInShard,              __VA_ARGS__)           \
    xxx(AbortUnlinkDirectoryNodeInShard,                __VA_ARGS__)           \
// FILESTORE_TABLET_METRICS_REQUESTS_PRIVATE

#define FILESTORE_TABLET_METRICS_REQUESTS_PUBLIC(xxx, ...)                     \
    xxx(ReadData,                                       __VA_ARGS__)           \
    xxx(WriteData,                                      __VA_ARGS__)           \
    xxx(ListNodes,                                      __VA_ARGS__)           \
    xxx(GetNodeAttr,                                    __VA_ARGS__)           \
    xxx(GetNodeAttrInShard,                             __VA_ARGS__)           \
    xxx(CreateHandle,                                   __VA_ARGS__)           \
    xxx(CreateHandleInShard,                            __VA_ARGS__)           \
    xxx(ConfirmCreateHandle,                            __VA_ARGS__)           \
    xxx(DestroyHandle,                                  __VA_ARGS__)           \
    xxx(CreateNode,                                     __VA_ARGS__)           \
    xxx(CreateNodeInShard,                              __VA_ARGS__)           \
    xxx(RenameNode,                                     __VA_ARGS__)           \
    xxx(UnlinkNode,                                     __VA_ARGS__)           \
    xxx(UnlinkNodeInShard,                              __VA_ARGS__)           \
    xxx(StatFileStore,                                  __VA_ARGS__)           \
    xxx(GetNodeXAttr,                                   __VA_ARGS__)           \
// FILESTORE_TABLET_METRICS_REQUESTS_PUBLIC

#define FILESTORE_TABLET_METRICS_REQUESTS_BACKGROUND(xxx, ...)                 \
    xxx(Compaction,                                     __VA_ARGS__)           \
    xxx(Cleanup,                                        __VA_ARGS__)           \
    xxx(Flush,                                          __VA_ARGS__)           \
    xxx(FlushBytes,                                     __VA_ARGS__)           \
    xxx(TrimBytes,                                      __VA_ARGS__)           \
    xxx(CollectGarbage,                                 __VA_ARGS__)           \
// FILESTORE_TABLET_METRICS_REQUESTS_BACKGROUND

#define FILESTORE_TABLET_METRICS_REQUESTS(xxx, ...)                            \
    FILESTORE_TABLET_METRICS_REQUESTS_INTERNAL(xxx,     __VA_ARGS)             \
    FILESTORE_TABLET_METRICS_REQUESTS_PRIVATE(xxx,      __VA_ARGS)             \
    FILESTORE_TABLET_METRICS_REQUESTS_PUBLIC(xxx,       __VA_ARGS)             \
    FILESTORE_TABLET_METRICS_REQUESTS_BACKGROUND(xxx,   __VA_ARGS)             \
// FILESTORE_TABLET_METRICS_REQUESTS_BACKGROUND

////////////////////////////////////////////////////////////////////////////////

/**
 * This data structure holds index tablet actor-level metrics. Tracking new
 * requests is thread-safe. Initialization/registration and complex functions
 * that iterate various metrics are supposed to be called only by the tablet
 * actor and are not thread-safe. So it's ok to pass a smart pointer to this
 * structure to some other thread/actor for request completion tracking.
 */
struct TTabletMetrics: TAtomicRefCount<TTabletMetrics>
{
    bool Initialized{false};

    std::atomic<i64> TotalBytesCount{0};
    std::atomic<i64> UsedBytesCount{0};
    std::atomic<i64> AggregateUsedBytesCount{0};

    std::atomic<i64> TotalNodesCount{0};
    std::atomic<i64> UsedNodesCount{0};
    std::atomic<i64> AggregateUsedNodesCount{0};

    std::atomic<i64> UsedSessionsCount{0};
    std::atomic<i64> UsedHandlesCount{0};
    std::atomic<i64> UsedDirectHandlesCount{0};
    // TODO(#8241): drop 7th byte protection
    std::atomic<i64> SevenBytesHandlesCount{0};
    std::atomic<i64> UsedLocksCount{0};

    std::atomic<i64> NodeExistsWhileCreatingInShardCount{0};
    std::atomic<i64> CreateNodeInShardRetryCount{0};
    std::atomic<i64> ReplayedCreateNodeInShardRequestsCount{0};

    std::atomic<i64> StrictFileSystemSizeEnforcementEnabled{0};
    std::atomic<i64> DirectoryCreationInShardsEnabled{0};
    std::atomic<i64> ServerWriteBackCacheEnabled{0};
    std::atomic<i64> ServerWriteBackCacheFlushWritesInParallelEnabled{0};

    // Session stats
    std::atomic<i64> StatefulSessionsCount{0};
    std::atomic<i64> StatelessSessionsCount{0};
    std::atomic<i64> ActiveSessionsCount{0};
    std::atomic<i64> OrphanSessionsCount{0};
    std::atomic<i64> SessionTimeouts{0};
    std::atomic<i64> SessionCleanupAttempts{0};

    // FastShard basic stats (Adapter mode)
    std::atomic<i64> FastShardUsedNodesCount{0};
    std::atomic<i64> FastShardTotalNodesCount{0};
    std::atomic<i64> FastShardUsedNamesCount{0};
    std::atomic<i64> FastShardTotalNamesCount{0};
    std::atomic<i64> FastShardUsedHandlesCount{0};
    std::atomic<i64> FastShardTotalHandlesCount{0};
    std::atomic<i64> FastShardUsedPagesCount{0};
    std::atomic<i64> FastShardTotalPagesCount{0};
    std::atomic<i64> FastShardUsedSessionsCount{0};
    std::atomic<i64> FastShardTotalSessionsCount{0};
    std::atomic<i64> FastShardUsedLocksCount{0};
    std::atomic<i64> FastShardTotalLocksCount{0};
    std::atomic<i64> FastShardUsedDupCacheEntriesCount{0};
    std::atomic<i64> FastShardTotalDupCacheEntriesCount{0};
    std::atomic<i64> FastShardStatsCollectionErrors{0};

    std::atomic<i64> AllocatedCompactionRangesCount{0};
    std::atomic<i64> UsedCompactionRangesCount{0};

    std::atomic<i64> ReassignCount{0};
    std::atomic<i64> WritableChannelCount{0};
    std::atomic<i64> UnwritableChannelCount{0};
    std::atomic<i64> ChannelsToMoveCount{0};

    std::atomic<i64> ReadAheadCacheHitCount{0};
    std::atomic<i64> ReadAheadCacheNodeCount{0};
    std::atomic<i64> ReadNodeCacheBypassCount{0};
    std::atomic<i64> ReadAheadCacheBypassCount{0};

    // Read-only transactions that used fast path (in-memory index state)
    std::atomic<i64> InMemoryIndexStateROCacheHitCount{0};
    // Read-only transactions that used slow path
    std::atomic<i64> InMemoryIndexStateROCacheMissCount{0};
    // Read-write transactions
    std::atomic<i64> InMemoryIndexStateRWCount{0};

    std::atomic<i64> InMemoryIndexStateNodesCount;
    std::atomic<i64> InMemoryIndexStateNodesCapacity;
    std::atomic<i64> InMemoryIndexStateNodeRefsCount;
    std::atomic<i64> InMemoryIndexStateNodeRefsCapacity;
    std::atomic<i64> InMemoryIndexStateNodeAttrsCount;
    std::atomic<i64> InMemoryIndexStateNodeAttrsCapacity;
    std::atomic<i64> InMemoryIndexStateNodeRefsExhaustivenessCount;
    std::atomic<i64> InMemoryIndexStateNodeRefsExhaustivenessCapacity;
    std::atomic<i64> InMemoryIndexStateIsExhaustive;

    // Mixed index in-memory stats
    std::atomic<i64> MixedIndexLoadedRanges{0};
    std::atomic<i64> MixedIndexOffloadedRanges{0};

    // Data stats
    std::atomic<i64> FreshBytesCount{0};
    std::atomic<i64> FreshBytesItemCount{0};
    std::atomic<i64> DeletedFreshBytesCount{0};
    std::atomic<i64> MixedBytesCount{0};
    std::atomic<i64> MixedBlobsCount{0};
    std::atomic<i64> DeletionMarkersCount{0};
    std::atomic<i64> LargeDeletionMarkersCount{0};
    std::atomic<i64> GarbageQueueSize{0};
    std::atomic<i64> GarbageBytesCount{0};
    std::atomic<i64> FreshBlocksCount{0};
    std::atomic<i64> CMMixedBlobsCount{0};
    std::atomic<i64> CMDeletionMarkersCount{0};
    std::atomic<i64> CMGarbageBlocksCount{0};
    std::atomic<i64> CollectCommitId{0};

    // Backpressure Write throttling
    std::atomic<i64> IsWriteAllowed{0};
    std::atomic<i64> FlushBackpressureValue{0};
    std::atomic<i64> FlushBackpressureThreshold{0};
    std::atomic<i64> FlushBytesBackpressureValue{0};
    std::atomic<i64> FlushBytesBackpressureThreshold{0};
    std::atomic<i64> FlushBytesItemCountBackpressureValue{0};
    std::atomic<i64> FlushBytesItemCountBackpressureThreshold{0};
    std::atomic<i64> CompactionBackpressureValue{0};
    std::atomic<i64> CompactionBackpressureThreshold{0};
    std::atomic<i64> CleanupBackpressureValue{0};
    std::atomic<i64> CleanupBackpressureThreshold{0};
    std::atomic<i64> CollectGarbageBackpressureValue{0};
    std::atomic<i64> CollectGarbageBackpressureThreshold{0};

    // Throttling
    std::atomic<i64> MaxReadBandwidth{0};
    std::atomic<i64> MaxWriteBandwidth{0};
    std::atomic<i64> MaxReadIops{0};
    std::atomic<i64> MaxWriteIops{0};
    std::atomic<i64> RejectedRequests{0};
    std::atomic<i64> PostponedRequests{0};
    std::atomic<i64> UsedQuota{0};

    // Tablet busy/idle time
    std::atomic<i64> BusyTime{0};
    std::atomic<i64> IdleTime{0};
    TBusyIdleTimeCalculatorAtomics BusyIdleCalc;

    // Tablet-specific stats
    std::atomic<i64> TabletStartTimestamp{0};
    std::atomic<i64> TabletId{0};
    std::atomic<i64> TabletGeneration{0};
    std::atomic<i64> HasOverrides{0};
    std::atomic<i64> ShardsCount{0};

    // Blob compression stats
    std::atomic<i64> UncompressedBytesWritten{0};
    std::atomic<i64> CompressedBytesWritten{0};
    std::atomic<i64> CompressedBytesCalculated{0};
    std::atomic<i64> ZeroBytesWritten{0};

    // HandleStatsByNode size stats
    std::atomic<i64> HandleStatsByNodeMaxSize{0};
    std::atomic<i64> HandleStatsByNodeSumSize{0};
    std::atomic<i64> HandleStatsByNodeMaxTotalSize{0};
    std::atomic<i64> HandleStatsByNodeSumTotalSize{0};

    // Opened nodes stats
    std::atomic<i64> NodesOpenForWritingBySingleSession{0};
    std::atomic<i64> NodesOpenForWritingByMultipleSessions{0};
    std::atomic<i64> NodesOpenForReadingBySingleSession{0};
    std::atomic<i64> NodesOpenForReadingByMultipleSessions{0};

    std::atomic<i64> OrphanNodesCount{0};

    // Deferred node destruction stats
    std::atomic<i64> DeferredNodeDestructionCount{0};
    std::atomic<i64> DeferredNodeDestructionsCompleted{0};
    std::atomic<i64> DeferredNodeDestructionsCancelled{0};
    std::atomic<i64> NodeDestructionsDeferralSkipped{0};

    // FileSystemEvents stats: the number of (event, client) pairs, i.e. the
    // number of event sends. Counted in dry run mode as well.
    std::atomic<i64> InvalidateNodeEventSendCount{0};
    std::atomic<i64> InvalidateNodeRefEventSendCount{0};
    std::atomic<i64> InvalidateNodeXAttrEventSendCount{0};

    // FileSystemEvents stats: subscriber registry stats
    std::atomic<i64> FileSystemEventsSubscriberRegistryNodeCount{0};
    std::atomic<i64> FileSystemEventsSubscriberRegistryNodeRefCount{0};
    std::atomic<i64> FileSystemEventsSubscriberRegistryClientCount{0};
    std::atomic<i64> FileSystemEventsSubscriberRegistryExtraPageCount{0};
    std::atomic<i64> FileSystemEventsSubscriberRegistryNodeXAttrCount{0};

    NMetrics::TDefaultWindowCalculator MaxUsedQuota{0};

    using TLatHistogram =
        NMetrics::THistogram<NMetrics::EHistUnit::HU_TIME_MICROSECONDS>;
    TLatHistogram ReadDataPostponed;
    TLatHistogram WriteDataPostponed;

#define FILESTORE_TABLET_METRICS_REQUEST(name, ...)                            \
    TTabletRequestMetrics name;                                                \
// FILESTORE_TABLET_METRICS_REQUEST

    FILESTORE_TABLET_METRICS_REQUESTS(FILESTORE_TABLET_METRICS_REQUEST)

#undef FILESTORE_TABLET_METRICS_REQUEST

    struct TExtraCompactionMetrics
    {
        std::atomic<i64> DudCount{0};
    } CompactionExtra;

    struct TExtraListNodesMetrics
    {
        std::atomic<i64> RequestedBytesPrecharge{0};
        std::atomic<i64> PrepareAttempts{0};
        std::atomic<i64> ResponseNodeRefs{0};

        ui64 PrevResponseNodeRefs = 0;

        void UpdatePrev()
        {
            PrevResponseNodeRefs =
                ResponseNodeRefs.load(std::memory_order_relaxed);
        }
    } ListNodesExtra;

    struct TExtraLoadNodeRefsMetrics
    {
        std::atomic<i64> RequestedRowsPrecharge{0};
        std::atomic<i64> PrepareAttempts{0};
        std::atomic<i64> LoadedNodeRefs{0};
    } LoadNodeRefsExtra;

    struct TExtraCreateHandleMetrics
    {
        std::atomic<i64> GuestKeepCacheSet{0};
        // Async replies deferred until a size-changing update completes
        std::atomic<i64> AsyncDeferredByPendingWrite{0};
    } CreateHandleExtra;

    struct TExtraConfirmAddDataMetrics
    {
        std::atomic<i64> DeferredCount{0};
    } ConfirmAddDataExtra;

    i64 LastNetworkMetric = 0;

    // Compaction/Cleanup stats
    std::atomic<i64> MaxBlobsInRange{0};
    std::atomic<i64> MaxDeletionsInRange{0};
    std::atomic<i64> MaxGarbageBlocksInRange{0};

    // performance evaluation
    std::atomic<i64> CurrentLoad{0};
    std::atomic<i64> Suffer{0};
    std::atomic<i64> OverloadedCount{0};

    TInstant PrevCPUUsageMicrosTs;
    i64 PrevCPUUsageMicros{0};
    std::atomic<i64> CPUUsageMicros{0};
    std::atomic<i64> CPUUsageRate{0};

    std::atomic<i64> OpLogEntryCount{0};
    std::atomic<i64> ResponseLogEntryCount{0};

    std::atomic<i64> RenameNotSupportedErrorCount{0};

    std::atomic<i64> ShardBalancerUpdateErrorCount{0};

    const NMetrics::IMetricsRegistryPtr StorageRegistry;
    const NMetrics::IMetricsRegistryPtr StorageFsRegistry;

    NMetrics::IMetricsRegistryPtr FsRegistry;
    NMetrics::IMetricsRegistryPtr AggregatableFsRegistry;

    // Keys of the registrations that hold FsRegistry alive, needed by ~TTabletMetrics().
    NMetrics::TMetricKey MaxUsedQuotaKey;
    NMetrics::TMetricKey ReadDataPostponedKey;
    NMetrics::TMetricKey WriteDataPostponedKey;

    explicit TTabletMetrics(NMetrics::IMetricsRegistryPtr metricsRegistry);
    ~TTabletMetrics();

    void Register(
        const TString& fsId,
        const TString& cloudId,
        const TString& folderId,
        const TString& mediaKind,
        bool isFastShard);

    void UpdatePerformanceMetrics(
        TInstant now,
        const TDiagnosticsConfig& diagConfig,
        const NProto::TFileSystem& fileSystem);

    i64 CalculateNetworkRequestBytes(ui32 nonNetworkMetricsBalancingFactor);
};

using TTabletMetricsPtr = TIntrusivePtr<TTabletMetrics>;

}   // namespace NCloud::NFileStore::NStorage
