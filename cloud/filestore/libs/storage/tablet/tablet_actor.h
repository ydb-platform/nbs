#pragma once

#include "public.h"

#include "tablet_counters.h"
#include "tablet_state.h"
#include "tablet.h"
#include "tablet_tx.h"

#include <cloud/filestore/libs/diagnostics/metrics/histogram.h>
#include <cloud/filestore/libs/diagnostics/metrics/public.h>
#include <cloud/filestore/libs/diagnostics/metrics/window_calculator.h>
#include <cloud/filestore/libs/diagnostics/public.h>
#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/core/blob_id.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/core/system_counters.h>
#include <cloud/filestore/libs/storage/core/tablet.h>
#include <cloud/filestore/libs/storage/fastshard/iface/fs.h>
#include <cloud/filestore/libs/storage/fastshard/server/server.h>
#include <cloud/filestore/libs/storage/model/public.h>
#include <cloud/filestore/libs/storage/model/utils.h>
#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
#include <cloud/filestore/libs/storage/tablet/model/filesystem_event_subscriptions.h>
#include <cloud/filestore/libs/storage/tablet/model/throttler_logger.h>
#include <cloud/filestore/libs/storage/tablet/model/verify.h>

#include <cloud/storage/core/libs/common/byte_range.h>
#include <cloud/storage/core/libs/diagnostics/busy_idle_calculator.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/throttling/public.h>

#include <contrib/ydb/core/base/tablet_pipe.h>
#include <contrib/ydb/core/filestore/core/filestore.h>
#include <contrib/ydb/core/mind/local.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/executor_thread.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/actors/core/mon.h>

#include <util/generic/size_literals.h>
#include <util/generic/string.h>
#include <util/system/hostname.h>

#include <atomic>

namespace NBlockCodecs {

////////////////////////////////////////////////////////////////////////////////

struct ICodec;

}   // namespace NBlockCodecs

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

inline bool IsTabletOverloaded(
    const TStorageConfig& config,
    const TSystemCounters& systemCounters,
    ui32 tabletActorCpuUsageRate)
{
    const ui64 cl = systemCounters.CpuLack.load(std::memory_order_relaxed);
    return tabletActorCpuUsageRate >=
               config.GetTabletActorCpuUsageOverloadThreshold() ||
           cl >= config.GetCpuLackOverloadThreshold();
}

inline void BuildBackendInfo(
    const TStorageConfig& config,
    const TSystemCounters& systemCounters,
    TString fileSystemId,
    bool isFastShard,
    ui32 tabletActorCpuUsageRate,
    NProto::TBackendInfo* backendInfo)
{
    backendInfo->SetIsOverloaded(
        IsTabletOverloaded(config, systemCounters, tabletActorCpuUsageRate));

    const ui32 fastShardPort = config.GetFastShardServerPort();
    if (isFastShard && fastShardPort) {
        backendInfo->SetFastShardHost(FQDNHostName());
        backendInfo->SetFastShardPort(fastShardPort);
    }

    backendInfo->SetActualFileSystemId(std::move(fileSystemId));
}

template <typename T>
void BuildBackendInfo(
    const TStorageConfig& config,
    const TSystemCounters& systemCounters,
    TString fileSystemId,
    bool isFastShard,
    ui32 tabletActorCpuUsageRate,
    T& response)
{
    if constexpr (HasResponseHeaders<T>()) {
        auto* responseHeaders = response.MutableHeaders();
        auto* backendInfo = responseHeaders->MutableBackendInfo();
        BuildBackendInfo(
            config,
            systemCounters,
            std::move(fileSystemId),
            isFastShard,
            tabletActorCpuUsageRate,
            backendInfo);
    }
}

////////////////////////////////////////////////////////////////////////////////

NProtoPrivate::TRenameNodeInDestinationRequest
MakeRenameNodeInDestinationRequest(
    ui64 tabletId,
    ui64 commitId,
    NProto::TRenameNodeRequest originalRequest,
    TString sourceNodeShardId,
    TString sourceNodeShardNodeName,
    TString newParentShardId,
    ui32 sourceParentQuotaId);

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void CompleteResponse(
    const TStorageConfig& config,
    const ITraceSerializerPtr& traceSerializer,
    TSystemCounters& systemCounters,
    const TString& fileSystemId,
    bool isFastShard,
    TTabletMetrics& metrics,
    typename TMethod::TResponse::ProtoRecordType& response,
    const TCallContextPtr& callContext,
    bool* builtTraceInfo);

////////////////////////////////////////////////////////////////////////////////

class TIndexTabletActor final
    : public NActors::TActor<TIndexTabletActor>
    , public TTabletBase<TIndexTabletActor>
    , public TIndexTabletState
{
    static constexpr size_t MaxBlobStorageBlobSize = 40_MB;

    enum EState
    {
        STATE_BOOT,
        STATE_INIT,
        STATE_WORK,
        STATE_ADAPTER_INIT,
        STATE_ADAPTER,
        STATE_ZOMBIE,
        STATE_BROKEN,
        STATE_ADAPTER_BROKEN,
        STATE_MAX,
    };

    struct TStateInfo
    {
        TString Name;
        NActors::IActor::TReceiveFunc Func;
    };

private:
    TTabletMetricsPtr Metrics;
    TCPUUsageTimer CPUUsageTimer;

    NProtoPrivate::TStorageStats CachedAggregateStats;
    TInstant CachedStatsFetchingStartTs;
    TInstant CachedAggregateStatsTs;

    const IProfileLogPtr ProfileLog;
    const ITraceSerializerPtr TraceSerializer;
    const TSystemCountersPtr SystemCounters;

    static const TStateInfo States[];
    EState CurrentState = STATE_BOOT;

    NKikimr::TTabletCountersWithTxTypes* Counters = nullptr;
    bool UpdateCountersScheduled = false;
    bool UpdateLeakyBucketCountersScheduled = false;
    bool SyncSessionsScheduled = false;
    bool CleanupSessionsScheduled = false;
    bool EnqueueBlobIndexOpIfNeededScheduled = false;

    // the sync of the shard sessions is running
    bool SyncSessionsInProgress = false;
    // the sync should be started as soon as it's possible
    bool SyncSessionsRequested = false;
    // The shards which have failed during the last sync. They are synced
    // again soon, without waiting for the next regular sync.
    TVector<TString> SyncSessionsFailedShardIds;
    bool SyncSessionsRetryScheduled = false;

    // The batch which the sync of the shard sessions is sending to the
    // shards: a set of shards with the sessions which each of them needs.
    // The sync sends the batches one by one.
    struct TSyncSessionsBatch
    {
        // A request of the batch which its shard hasn't responded to yet. A
        // shard gets all the sessions which it needs in a single request or,
        // if it can't, a request per session.
        struct TShard
        {
            TString ShardId;
            // The (client, shard) pairs of the batch: the clients whose
            // sessions the request has.
            TVector<TString> ClientIds;
        };

        // The sync gets the response when all the shards have responded. A
        // shard which doesn't respond in time is not waited for.
        TRequestInfoPtr RequestInfo;
        TVector<TEvIndexTabletPrivate::TShardSessionsInfo> ShardSessionsInfos;
        // by the actor which sends the request
        THashMap<NActors::TActorId, TShard> Shards;
    };
    TSyncSessionsBatch SyncSessionsBatch;

    // The sync of the shard sessions doesn't overlap with the session requests
    // which the main tablet sends to all the shards (CreateSession which
    // changes the parameters of an existing session, ResetSession,
    // DestroySession) if the shard sessions are created lazily. Only the
    // (client, shard) pairs which overlap are affected. The state of a
    // client:
    struct TSessionSyncState
    {
        // CreateSession, ResetSession and DestroySession requests of the
        // client which haven't been completed yet, including their requests
        // to the shards. The sync leaves out the session of the client.
        ui32 InProgress = 0;
        // The (client, shard) pairs of the batch which the sync is sending:
        // the shards which are getting the session of the client and haven't
        // responded yet. Such requests of the client are rejected.
        ui32 BeingSynced = 0;
        // The sync has left out the session of the client, so it's launched
        // again when the requests are completed.
        bool SkippedBySync = false;
    };
    // by client id
    THashMap<TString, TSessionSyncState> SessionSyncStates;

    TDeque<NActors::IEventHandlePtr> WaitReadyRequests;

    TSet<NActors::TActorId> WorkerActors;
    TIntrusiveList<TRequestInfo> ActiveRequests;

    TInstant ReassignRequestSentTs;

    TInstant TabletStartTs;
    // The largest node id that existed when this tablet incarnation started.
    // A handle lost by the restart can only refer to this or an earlier node.
    ui64 MaxNodeIdAtTabletStart = 0;

    TThrottlerLogger ThrottlerLogger;
    ITabletThrottlerPtr Throttler;

    TStorageConfigPtr Config;
    TDiagnosticsConfigPtr DiagConfig;

    //
    // PipeServerId -> ActorId of the client on the other side of the pipe
    // (IndexTabletProxyActor). FileSystemEvents are sent to these clients.
    //

    THashMap<NActors::TActorId, NActors::TActorId> FileSystemEventClients;

    //
    // Which clients (identified by the pipe servers) have read which Nodes and
    // NodeRefs. FileSystemEvents are sent only to these clients. The clients
    // that have disconnected are filtered out via FileSystemEventClients upon
    // sending, their registrations go away with the generation rotation.
    //

    TFileSystemEventSubscriptions FileSystemEventSubscriptions;

    struct TCompactionStateLoadStatus
    {
        TDeque<TEvIndexTabletPrivate::TLoadCompactionMapChunkRequest> LoadQueue;
        ui32 MaxLoadedInOrderRangeId = 0;
        THashSet<ui32> LoadedOutOfOrderRangeIds;
        bool LoadChunkInProgress = false;
        bool Finished = false;
    } CompactionStateLoadStatus;

    // used on monpages
    NProto::TStorageConfig StorageConfigOverride;
    NProto::TStorageConfig BaseStorageConfig;

    ui32 BackpressureErrorCount = 0;
    TInstant BackpressurePeriodStart;

    const NBlockCodecs::ICodec* BlobCodec;

    TVector<ui32> RangesWithEmptyCompactionScore;

    TProtoMessagePrinter ProtoMessagePrinter;

    NFastShard::IFileSystemShardPtr FastShard;
    NFastShard::IServerPtr FastShardServer;
    NFastShard::IFileSystemShardFactoryPtr FastShardFactory;

    IRdmaTabletRegistryPtr RdmaTabletRegistry;

public:
    TIndexTabletActor(
        const NActors::TActorId& owner,
        NKikimr::TTabletStorageInfoPtr storage,
        TStorageConfigPtr config,
        TDiagnosticsConfigPtr diagConfig,
        IProfileLogPtr profileLog,
        ITraceSerializerPtr traceSerializer,
        TSystemCountersPtr systemCounters,
        NMetrics::IMetricsRegistryPtr metricsRegistry,
        NFastShard::IServerPtr fastShardServer,
        NFastShard::IFileSystemShardFactoryPtr fastShardFactory,
        IRdmaTabletRegistryPtr rdmaTabletRegistry,
        ITxReschedulerPtr txRescheduler);
    ~TIndexTabletActor() override;

    static constexpr ui32 LogComponent = TFileStoreComponents::TABLET;
    using TCounters = TIndexTabletCounters;

    static TString GetStateName(ui32 state);

    void ScheduleRebootTabletOnCommitIdOverflow(
        const NActors::TActorContext& ctx,
        const TString& request);

    void SendPendingConfirmAddDataResponse(
        const NActors::TActorContext& ctx,
        ui64 commitId,
        const NProto::TError& error);

    void UnconfirmedAddBlobSafePointReached(
        const NActors::TActorContext& ctx,
        ui64 commitId,
        const NProto::TError& error);

private:
    void Enqueue(STFUNC_SIG) override;
    void DefaultSignalTabletActive(const NActors::TActorContext& ctx) override;
    void OnActivateExecutor(const NActors::TActorContext& ctx) override;
    bool ReassignChannelsEnabled() const override;
    void RegisterEvPutResult(
        const NActors::TActorContext& ctx,
        ui32 generation,
        ui32 channel,
        const NKikimr::TStorageStatusFlags flags,
        double freeSpaceShare);

    template <typename TBlobIds, typename TRecord>
    void ProcessStorageStatusFlags(
        const NActors::TActorContext& ctx,
        const TBlobIds& blobIds,
        const TRecord& record)
    {
        const auto& flags = record.GetStorageStatusFlags();
        const auto& shares = record.GetApproximateFreeSpaceShares();
        const auto count = Min<int>(blobIds.size(), flags.size());
        for (int i = 0; i < count; ++i) {
            const auto blobId =
                LogoBlobIDFromLogoBlobID(blobIds.Get(i));
            const double share = i < shares.size() ? shares.Get(i) : 0;
            RegisterEvPutResult(
                ctx,
                blobId.Generation(),
                blobId.Channel(),
                flags.Get(i),
                share);
        }
    }

    void ReassignDataChannelsIfNeeded(const NActors::TActorContext& ctx);
    bool OnRenderAppHtmlPage(
        NActors::NMon::TEvRemoteHttpInfo::TPtr ev,
        const NActors::TActorContext& ctx) override;
    void OnDetach(const NActors::TActorContext& ctx) override;
    void OnTabletDead(
        NKikimr::TEvTablet::TEvTabletDead::TPtr& ev,
        const NActors::TActorContext& ctx) override;

    void Suicide(const NActors::TActorContext& ctx);
    void BecomeAux(const NActors::TActorContext& ctx, EState state);
    void ReportTabletState(const NActors::TActorContext& ctx);

    void RegisterStatCounters(TInstant now);
    void RegisterCounters(const NActors::TActorContext& ctx);
    void ScheduleUpdateCounters(const NActors::TActorContext& ctx);
    void UpdateMetrics(
        TInstant now,
        const TDiagnosticsConfig& diagConfig,
        const NProto::TFileSystem& fileSystem,
        const NProto::TFileSystemStats& stats,
        const NProto::TFileStorePerformanceProfile& performanceProfile,
        const TCompactionMapStats& compactionStats,
        const TSessionsStats& sessionsStats,
        const TChannelsStats& channelsStats,
        const TReadAheadCacheStats& readAheadStats,
        const TNodeToSessionCounters& nodeToSessionCounters,
        const TMiscNodeStats& miscNodeStats,
        const TInMemoryIndexStateStats& inMemoryIndexStateStats,
        const TBlobMetaMapStats& blobMetaMapStats,
        const TIndexTabletState::TBackpressureThresholds&
            backpressureThresholds,
        const TIndexTabletState::TBackpressureValues& backpressureValues,
        const THandlesStats& handlesStats,
        const TFileSystemEventSubscriptions::TStats& subscriptionsStats);
    void UpdateDelayCounter(
        TThrottlingPolicy::EOpType opType,
        TDuration time);
    void CalculateActorCPUUsage(const NActors::TActorContext& ctx);

    void DeleteOldResponseLogEntries(const NActors::TActorContext& ctx);
    void DestroyDeferredNodes(const NActors::TActorContext& ctx);
    void RunRegularTasks(const NActors::TActorContext& ctx);

    void ScheduleSyncSessions(const NActors::TActorContext& ctx);
    void ScheduleSyncSessionsRetry(const NActors::TActorContext& ctx);
    void RequestSyncSessions(const NActors::TActorContext& ctx);
    void StartSyncSessionsIfRequested(const NActors::TActorContext& ctx);
    void StartSyncSessions(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        bool failedShardsOnly);
    void OnSessionRequestStarted(const TString& clientId);
    void OnSessionRequestCompleted(
        const NActors::TActorContext& ctx,
        const TString& clientId);
    void OnSessionSyncStarted(const TString& clientId);
    void OnSessionSyncCompleted(const TString& clientId);
    bool IsSessionBeingSynced(const TString& clientId) const;
    void ScheduleCleanupSessions(const NActors::TActorContext& ctx);
    // returns the actor which sends the request to the shards
    NActors::TActorId CreateSessionsInShards(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        NProtoPrivate::TCreateSessionRequest request,
        std::unique_ptr<TEvIndexTablet::TEvCreateSessionResponse> response,
        TVector<TString> shardIds,
        TString clientId = {},
        TDuration timeout = {});
    void CreateSessionInShard(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        const NProtoPrivate::TCreateSessionRequest& request);
    TEvIndexTabletPrivate::TShardSessionsInfo SendSessionsToShard(
        const NActors::TActorContext& ctx,
        TEvIndexTabletPrivate::TSyncShardSessionsRequest::TShard& shard);
    void CompleteSyncSessionsBatch(const NActors::TActorContext& ctx);
    void RestartCheckpointDestruction(const NActors::TActorContext& ctx);

    void EnqueueFlushIfNeeded(const NActors::TActorContext& ctx);
    void EnqueueBlobIndexOpIfNeeded(const NActors::TActorContext& ctx);
    void AddBlobIndexOpIfNeeded(
        const NActors::TActorContext& ctx,
        const TCompactionInfo& compactionInfo,
        const TCleanupInfo& cleanupInfo);
    void EnqueueCollectGarbageIfNeeded(const NActors::TActorContext& ctx);
    void EnqueueForcedOperationIfNeeded(const NActors::TActorContext& ctx);
    void LoadNextCompactionMapChunkIfNeeded(const NActors::TActorContext& ctx);
    void ScheduleEnqueueBlobIndexOpIfNeeded(const NActors::TActorContext& ctx);

    TVector<ui32> GenerateForceDeleteZeroCompactionRanges() const;

    std::unique_ptr<TEvIndexTablet::TEvForcedOperationResponse>
    ProcessForcedRangeOperationRequest(
        const NProtoPrivate::TForcedOperationRequest& request,
        const NActors::TActorContext& ctx);

    std::unique_ptr<TEvIndexTablet::TEvForcedOperationResponse>
    ProcessForcedTabletOperationRequest(
        const NProtoPrivate::TForcedOperationRequest& request,
        const NActors::TActorContext& ctx);

    void HandleForcedOperationCompletedImpl(
        const NActors::TActorId& sender,
        const NProto::TError& error,
        const NActors::TActorContext& ctx);

    void AddInFlightRequest(
        TRequestInfo& requestInfo,
        TRequestInfo::TCancelRoutine cancelRoutine);

    template <typename TMethod>
    void AddInFlightRequest(TRequestInfo& requestInfo)
    {
        auto cancelRoutine = [] (
            const NActors::TActorContext& ctx,
            TRequestInfo& requestInfo)
        {
            auto response = std::make_unique<typename TMethod::TResponse>(
                MakeError(E_REJECTED, "tablet is shutting down"));

            NCloud::Reply(ctx, requestInfo, std::move(response));
        };

        AddInFlightRequest(requestInfo, cancelRoutine);
    }

    // Depending on whether the transaction is RO or RW, we will either attempt
    // to execute it using the in-memory index state, or it will be executed in
    // a regular way.

    template <typename TTx, typename... TArgs>
    std::enable_if_t<TTx::IsReadOnly, void> ExecuteTx(
        const NActors::TActorContext& ctx,
        TArgs&&... args)
    {
        TCPUUsageTimerGuard t(CPUUsageTimer);

        typename TTx::TArgs tx(std::forward<TArgs>(args)...);

        // if we can execute the transaction using the in-memory index state,
        // we will do so and return immediately.
        auto* indexState = AccessInMemoryIndexState();
        if (!indexState) {
            ReportInMemoryIndexStateNotInitialized();
        }

        if (indexState && TryExecuteTx(ctx, *indexState, tx)) {
            Metrics->InMemoryIndexStateROCacheHitCount.fetch_add(
                1,
                std::memory_order_relaxed);
            return;
        }
        Metrics->InMemoryIndexStateROCacheMissCount.fetch_add(
            1,
            std::memory_order_relaxed);
        TTabletBase<TIndexTabletActor>::ExecuteTx<TTx>(ctx, tx);
    }

    template <typename TTx, typename... TArgs>
    std::enable_if_t<!TTx::IsReadOnly, void> ExecuteTx(
        const NActors::TActorContext& ctx,
        TArgs&&... args)
    {
        Metrics->InMemoryIndexStateRWCount.fetch_add(
            1,
            std::memory_order_relaxed);
        TTabletBase<TIndexTabletActor>::ExecuteTx<TTx>(
            ctx,
            std::forward<TArgs>(args)...);
    }

    void RemoveInFlightRequest(TRequestInfo& requestInfo);
    void RejectInFlightRequests(const NActors::TActorContext& ctx);
    void ReleaseInFlightRequests();

    // Updates in-memory index state with the given node updates. Is to be
    // called upon every operation that changes node-related data. As of now, it
    // is called upon completion of every RW transaction that can change the
    // node-related data. Failure to perform this operation will lead to
    // inconsistent cache state between the localDB and the in-memory index
    // state
    template <typename T>
    void UpdateInMemoryIndexState(const T& args)
    {
        if constexpr (std::is_base_of_v<TIndexStateNodeUpdates, T>) {
            if (Config->GetInMemoryIndexCacheEnabled()) {
                TIndexTabletState::UpdateInMemoryIndexState(args.NodeUpdates);
            }
        }
    }

    NActors::TActorId RegisterFileSystemEventClient(
        const NActors::TActorId& recipient,
        const NActors::TActorId& clientId,
        const NProto::THeaders& headers);

    void AddFileSystemEventNodeSubscriber(
        const NActors::TActorContext& ctx,
        const NActors::TActorId& pipeServerId,
        ui64 nodeId);

    void AddFileSystemEventNodeRefSubscriber(
        const NActors::TActorContext& ctx,
        const NActors::TActorId& pipeServerId,
        ui64 parentNodeId,
        const TString& name);

    void AddFileSystemEventNodeXAttrSubscriber(
        const NActors::TActorContext& ctx,
        const NActors::TActorId& pipeServerId,
        ui64 nodeId,
        const TString& name);

    void RemoveFileSystemEventClient(const NActors::TActorId& pipeServerId);

    TDuration GetFileSystemEventsCacheTTL(
        const NActors::TActorId& pipeServerId) const;

    TDuration GetFileSystemListingEventsCacheTTL(
        const NActors::TActorId& pipeServerId) const;

    ui32 SendFileSystemEvents(
        const NActors::TActorContext& ctx,
        const TVector<NProto::TFileSystemEvent>& events);

    template <typename T>
    void SendTxFileSystemEvents(
        const NActors::TActorContext& ctx,
        const T& args)
    {
        //
        // Must be called after UpdateInMemoryIndexState(args): otherwise a
        // client, having received an event, may re-read the stale data from
        // the in-memory index cache.
        //

        if constexpr (std::is_base_of_v<TIndexStateNodeUpdates, T>) {
            if (!args.FileSystemEvents.empty()) {
                SendFileSystemEvents(ctx, args.FileSystemEvents);
            }
        }
    }

    TBackpressureThresholds BuildBackpressureThresholds() const;
    TBackpressureThresholds BuildBackpressureSoftThresholds() const;
    TBackpressureValues GetBackpressureValues() const;

    void ResetThrottlingPolicy();
    double CalculateWriteCostMultiplierBackpressure() const;
    void UpdateWriteCostMultiplierDueToBackpressure();

    void ExecuteTx_AddBlob_Write(
        const NActors::TActorContext& ctx,
        NKikimr::NTabletFlatExecutor::TTransactionContext& tx,
        TTxIndexTablet::TAddBlob& args);

    void ExecuteTx_AddBlob_Flush(
        const NActors::TActorContext& ctx,
        NKikimr::NTabletFlatExecutor::TTransactionContext& tx,
        TTxIndexTablet::TAddBlob& args);

    void ExecuteTx_AddBlob_FlushBytes(
        const NActors::TActorContext& ctx,
        NKikimr::NTabletFlatExecutor::TTransactionContext& tx,
        TTxIndexTablet::TAddBlob& args);

    void ExecuteTx_AddBlob_Compaction(
        const NActors::TActorContext& ctx,
        NKikimr::NTabletFlatExecutor::TTransactionContext& tx,
        TTxIndexTablet::TAddBlob& args);

    bool CheckSessionForDestroy(const TSession* session, ui64 seqNo);

    bool ReadNodesToRemoveForSessionHandles(
        IIndexTabletDatabase& db,
        const TSession& session,
        ui32 maxHandlesPerTx,
        TNodeSet& nodesToRemove);

    void DestroySessionHandlesAndRemoveNodes(
        IIndexTabletDatabase& db,
        TVector<NProto::TFileSystemEvent>& fileSystemEvents,
        const NActors::TActorContext& ctx,
        TSession* session,
        ui64 commitId,
        ui32 maxHandlesPerTx,
        bool isContinuation,
        const TNodeSet& nodesToRemove,
        const char* operation);

    //
    // Helper actor factory funcs.
    //

    void RegisterCreateNodeInShardActor(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        NProto::TCreateNodeRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        ui64 requestId,
        ui64 opLogEntryId,
        TCreateNodeInShardResult result);

    void RegisterUnlinkNodeInShardActor(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        NProtoPrivate::TUnlinkNodeInShardRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        ui64 requestId,
        ui64 opLogEntryId,
        TUnlinkNodeInShardResult result);

    void RegisterRenameNodeInDestinationActor(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        NProtoPrivate::TRenameNodeInDestinationRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        ui64 requestId,
        ui64 opLogEntryId);

    void RegisterAbortUnlinkDirectoryInShardActor(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        NProtoPrivate::TRenameNodeInDestinationRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        NProto::TError originalError,
        TString shardId,
        ui64 nodeId,
        ui64 opLogEntryId,
        bool isLocalRename);

    void RegisterGetNodeInfoAndPrepareUnlinkActor(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        NProtoPrivate::TRenameNodeInDestinationRequest request,
        NProto::TProfileLogRequestInfo profileLogRequest,
        TString dstShardId,
        TString dstShardNodeName,
        bool isLocalRename);

    //
    // Misc.
    //

    void CreateFastShard(const NActors::TActorContext& ctx);

    void ReplayOpLog(
        const NActors::TActorContext& ctx,
        const TVector<NProto::TOpLogEntry>& opLog);

    void CompleteAdapterLoadState(
        const NActors::TActorContext& ctx,
        TTxIndexTablet::TLoadState& args);

    void ApplyStorageConfigOverrides(
        const NActors::TActorContext& ctx,
        const TString& cloudId,
        const TString& folderId,
        const TString& fileSystemId);

    bool BehaveAsShard(const NProto::THeaders& headers) const;

    void FillSelfStorageStats(NProtoPrivate::TStorageStats* stats);

private:
    template <typename TMethod>
    TSession* AcceptRequest(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx,
        const std::function<NProto::TError(
            const typename TMethod::TRequest::ProtoRecordType&)>& validator);

    template <typename TMethod>
    bool AcceptRequestNoSession(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx,
        const std::function<NProto::TError(
            const typename TMethod::TRequest::ProtoRecordType&)>& validator);

    template <typename TMethod>
    void CompleteResponse(
        typename TMethod::TResponse::ProtoRecordType& response,
        const TCallContextPtr& callContext,
        bool* builtTraceInfo);

    template <typename TMethod>
    void CompleteResponse(
        typename TMethod::TResponse::ProtoRecordType& response,
        const TCallContextPtr& callContext,
        const NActors::TActorContext& ctx);

    template <typename TMethod>
    NProto::TError Throttle(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TMethod>
    bool ThrottleIfNeeded(
        const typename TMethod::TRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TRequest>
    NProto::TError ValidateWriteRequest(
        const NActors::TActorContext& ctx,
        const TRequest& request,
        const TByteRange& range,
        bool validateHandle);

    NProto::TError IsDataOperationAllowed() const;
    NProto::TError CheckUnconfirmedDataOverlap(
        ui64 nodeId,
        const TByteRange& range) const;
    NProto::TError ForceLoadRangeIfNeeded(ui64 nodeId, const TByteRange& range);
    // Update shard creation state only when the requested version matches;
    // an unset or stale version leaves the stored state unchanged.
    NProto::TError TryUpdateShardCreationState(
        IIndexTabletDatabase& db,
        const NProtoPrivate::TFileSystemShardCreationState& requested);
    bool IsInUnconfirmedCreateHandleGracePeriod(
        const NActors::TActorContext& ctx) const;
    bool NeedsNodeDestructionDeferral(
        const NActors::TActorContext& ctx,
        const INodeIndexTabletDatabase::TNode& node) const;
    // True if unlinking this node should keep it in the index until the grace
    // period is over. Reports a critical event if the node needs the deferral
    // but the limit leaves no room for it.
    bool ShouldDeferNodeDestruction(
        const NActors::TActorContext& ctx,
        const INodeIndexTabletDatabase::TNode& node,
        TStringBuf operation);
    // Returns true if the node was actually removed, false if its destruction
    // was deferred or failed (in the latter case an orphan node is written).
    bool DeferNodeDestructionOrRemoveNode(
        IIndexTabletDatabase& db,
        TVector<NProto::TFileSystemEvent>& fileSystemEvents,
        const NActors::TActorContext& ctx,
        const INodeIndexTabletDatabase::TNode& node,
        ui64 commitId,
        const TString& operation);
    NProto::TError ErrorHandleNotFound(
        const NActors::TActorContext& ctx,
        ui64 handle) const;
    bool CanUseUnconfirmedData() const;
    bool IsTabletConsideredOverloaded() const;

    ui32 ScaleCompactionThreshold(ui32 t) const;
    TCompactionInfo GetCompactionInfo() const;
    TCleanupInfo GetCleanupInfo() const;
    bool ShouldThrottleCleanup(
        const NActors::TActorContext& ctx,
        const TCleanupInfo& cleanupInfo,
        const TBackgroundOpsBackpressureStatus& bpStatus) const;
    EBackgroundOpBackpressureStatus GetBackgroundOpBackpressureStatus(
        ui64 threshold,
        ui64 value) const;
    TBackgroundOpsBackpressureStatus GetBackgroundOpsBackpressureStatus() const;

    void ReplyListNodes(
        const NActors::TActorContext& ctx,
        TTxIndexTablet::TListNodes& args);

    void ReplyListNodesInternal(
        const NActors::TActorContext& ctx,
        TTxIndexTablet::TListNodes& args);

    void CompleteCreateHandle(
        const NActors::TActorContext& ctx,
        TTxIndexTablet::TCreateHandle& args);

    void CompleteDestroyHandle(
        const NActors::TActorContext& ctx,
        TTxIndexTablet::TDestroyHandle& args);

    //
    // Common event handlers.
    //

    void HandleWakeup(
        const NActors::TEvents::TEvWakeup::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePoisonPill(
        const NActors::TEvents::TEvPoisonPill::TPtr& ev,
        const NActors::TActorContext& ctx);

    //
    // Monpage handlers.
    //

    void HandleHttpInfo(
        const NActors::NMon::TEvRemoteHttpInfo::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleHttpInfo_Default(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void RenderHttpInfo_OverviewTab(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        IOutputStream& out);
    void RenderHttpInfo_QuotasTab(IOutputStream& out);
    void HandleHttpInfo_ForceOperation(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void HandleHttpInfo_DumpCompactionRange(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void HandleHttpInfo_DirViewer(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void HandleHttpInfo_Locks(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void HandleHttpInfo_FastShardStatsJson(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);

    void HandleHttpInfo_FastShardLayoutJson(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void HandleHttpInfo_FastShardLayout(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);
    void HandleHttpInfo_Diagnostics(
        const NActors::TActorContext& ctx,
        const TCgiParameters& params,
        TRequestInfoPtr requestInfo);

    //
    // Custom event handlers.
    //

    void HandleSessionDisconnected(
        const NKikimr::TEvTabletPipe::TEvServerDisconnected::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleSessionDisconnectedInWork(
        const NKikimr::TEvTabletPipe::TEvServerDisconnected::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleTabletMetrics(
        const NKikimr::TEvLocal::TEvTabletMetrics::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateConfig(
        const NKikimr::TEvFileStore::TEvUpdateConfig::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateCounters(
        const TEvIndexTabletPrivate::TEvUpdateCounters::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateLeakyBucketCounters(
        const TEvIndexTabletPrivate::TEvUpdateLeakyBucketCounters::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleRunRegularTasks(
        const TEvIndexTabletPrivate::TEvRunRegularTasks::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleReleaseCollectBarrier(
        const TEvIndexTabletPrivate::TEvReleaseCollectBarrier::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleCancelUnconfirmedData(
        const TEvIndexTabletPrivate::TEvCancelUnconfirmedData::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleReadDataCompleted(
        const TEvIndexTabletPrivate::TEvReadDataCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFastShardInitCompleted(
        const TEvIndexTabletPrivate::TEvFastShardInitCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleWriteDataCompleted(
        const TEvIndexTabletPrivate::TEvWriteDataCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleAddDataCompleted(
        const TEvIndexTabletPrivate::TEvAddDataCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    bool ValidateAddDataRequest(
        NKikimr::NTabletFlatExecutor::TTransactionContext& tx,
        TTxIndexTablet::TAddDataBase& args);

    void HandleForcedRangeOperationProgress(
        const TEvIndexTabletPrivate::TEvForcedRangeOperationProgress::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleLoadNodeRefsRequest(
        const TEvIndexTabletPrivate::TEvLoadNodeRefsRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleLoadNodesRequest(
        const TEvIndexTabletPrivate::TEvLoadNodesRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleNodeCreatedInShard(
        const TEvIndexTabletPrivate::TEvNodeCreatedInShard::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleNodeUnlinkedInShard(
        const TEvIndexTabletPrivate::TEvNodeUnlinkedInShard::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUnlinkDirectoryNodeAbortedInShard(
        const TEvIndexTabletPrivate::TEvUnlinkDirectoryNodeAbortedInShard::TPtr& ev,
        const NActors::TActorContext& ctx);

    NProto::TError HandleCrossShardRenameNodeImpl(
        TRequestInfoPtr& requestInfo,
        NProto::TRenameNodeRequest& record,
        NProto::TProfileLogRequestInfo profileLogRequest,
        const NActors::TActorContext& ctx);

    void HandleDoRenameNodeInDestination(
        const TEvIndexTabletPrivate::TEvDoRenameNodeInDestination::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleDoRenameNode(
        const TEvIndexTabletPrivate::TEvDoRenameNode::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleNodeRenamedInDestination(
        const TEvIndexTabletPrivate::TEvNodeRenamedInDestination::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleResponseLogEntryDeleted(
        const TEvIndexTabletPrivate::TEvResponseLogEntryDeleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleAggregateStatsCompleted(
        const TEvIndexTabletPrivate::TEvAggregateStatsCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleShardRequestCompleted(
        const TEvIndexTabletPrivate::TEvShardRequestCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleLoadCompactionMapChunkResponse(
        const TEvIndexTabletPrivate::TEvLoadCompactionMapChunkResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleEnqueueBlobIndexOpIfNeeded(
        const TEvIndexTabletPrivate::TEvEnqueueBlobIndexOpIfNeeded::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFakeDescribeData(
        const TEvIndexTablet::TEvDescribeDataRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    std::unique_ptr<TEvIndexTabletPrivate::TEvAddBlobRequest>
    BuildAddBlobRequest(ui64 commitId, const NProto::TUnconfirmedData& entry);

    //
    // Unconfirmed flow.
    //

    void AddBlobForUnconfirmedData(
        const NActors::TActorContext& ctx,
        ui64 commitId,
        const NProto::TUnconfirmedData& entry);
    void ConfirmData(ui64 commitId, const NActors::TActorContext& ctx);
    void ConfirmNextRecoveredData(const NActors::TActorContext& ctx);
    void SendDeferredConfirmAddDataResponse(
        const NActors::TActorContext& ctx,
        TPendingConfirmAddData pending,
        const NProto::TError& error);

    void ConfirmBlobs(const NActors::TActorContext& ctx);
    void HandleConfirmBlobsCompleted(
        const TEvIndexTabletPrivate::TEvConfirmBlobsCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);
    void BlobsConfirmed(const NActors::TActorContext& ctx);

    void DeleteUnconfirmedData(
        const NActors::TActorContext& ctx,
        const char* entityLogTag,
        const TString& entityLogValue,
        const std::function<bool(ui64, const TTrackedUnconfirmedData&)>&
            shouldDelete);

    void DeleteUnconfirmedDataForSession(
        const TString& sessionId,
        const NActors::TActorContext& ctx);

    void DeleteUnconfirmedDataForPipeServer(
        const NActors::TActorId& pipeServerId,
        const NActors::TActorContext& ctx);

    void SendMetricsToExecutor(const NActors::TActorContext& ctx);

    TCPUUsageTimer& AccessCPUUsageTimer();

    //
    // Request handlers.
    //

    bool HandleRequests(STFUNC_SIG);
    bool HandleRequestsByFrozenTablet(STFUNC_SIG);
    bool HandleRequestsByAdapter(STFUNC_SIG);
    bool RejectRequests(STFUNC_SIG);
    bool RejectRequestsByBrokenTablet(STFUNC_SIG);

    bool HandleCompletions(STFUNC_SIG);
    bool IgnoreCompletions(STFUNC_SIG);

    FILESTORE_TABLET_REQUESTS(FILESTORE_IMPLEMENT_REQUEST, TEvIndexTablet)
    FILESTORE_SERVICE_REQUESTS(FILESTORE_IMPLEMENT_REQUEST, TEvService)
    FILESTORE_SERVICE_ADAPTER_REQUESTS(
        FILESTORE_IMPLEMENT_ADAPTER_REQUEST,
        TEvService)
    FILESTORE_TABLET_ADAPTER_REQUESTS(
        FILESTORE_IMPLEMENT_ADAPTER_REQUEST,
        TEvIndexTablet)

    FILESTORE_TABLET_REQUESTS_PRIVATE_SYNC(
        FILESTORE_IMPLEMENT_REQUEST,
        TEvIndexTabletPrivate)
    FILESTORE_TABLET_REQUESTS_PRIVATE_ASYNC(
        FILESTORE_IMPLEMENT_ASYNC_REQUEST,
        TEvIndexTabletPrivate)

    FILESTORE_TABLET_RW_TRANSACTIONS(
        FILESTORE_IMPLEMENT_RW_TRANSACTION,
        TTxIndexTablet);
    FILESTORE_TABLET_INDEX_RO_TRANSACTIONS(
        FILESTORE_IMPLEMENT_RO_TRANSACTION,
        TTxIndexTablet,
        INodeIndexTabletDatabase);

    STFUNC(StateBoot);
    STFUNC(StateInit);
    STFUNC(StateWork);
    STFUNC(StateAdapter);
    STFUNC(StateAdapterInit);
    STFUNC(StateZombie);
    STFUNC(StateBroken);
    STFUNC(StateAdapterBroken);

    void RegisterFileStore(const NActors::TActorContext& ctx);
    void UnregisterFileStore(const NActors::TActorContext& ctx);

    void UnregisterRdmaPipe(const NActors::TActorId& pipeServerId);
    void UnregisterRdmaTablet();

    void UpdateLogTag();

    bool HasSpaceLeft(ui64 prevSize, ui64 newSize, ui32 quotaId) const;
    bool HasNodesLeft(ui32 quotaId) const;

    std::unique_ptr<IIndexTabletDatabase> CreateIndexTabletDatabase(
        NKikimr::NTable::TDatabase& database);

    std::unique_ptr<IIndexTabletDatabase> CreateIndexTabletDatabaseProxy(
        NKikimr::NTable::TDatabase& database,
        TVector<IInMemoryIndexState::TIndexStateRequest>& nodeUpdates);
};

}   // namespace NCloud::NFileStore::NStorage
