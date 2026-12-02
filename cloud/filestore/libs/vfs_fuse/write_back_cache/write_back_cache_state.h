#pragma once

#include "hanging_requests.h"
#include "node_cache.h"
#include "node_state.h"
#include "node_state_holder.h"
#include "persistent_storage.h"
#include "queued_operations.h"
#include "sequence_id_generator.h"
#include "write_back_cache_state_stats.h"
#include "write_data_request.h"
#include "write_data_request_manager.h"

#include <cloud/filestore/public/api/protos/data.pb.h>

#include <cloud/storage/core/libs/common/timer.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/threading/future/core/future.h>

#include <util/generic/deque.h>
#include <util/generic/function_ref.h>
#include <util/generic/hash_set.h>
#include <util/generic/intrlist.h>

#include <atomic>
#include <optional>

namespace NCloud::NFileStore::NFuse::NWriteBackCache {

////////////////////////////////////////////////////////////////////////////////

enum class EFlushRetryStatus
{
    // Flusher should stop trying to flush data and wait for the next
    // IQueuedOperationProcessor::ScheduleFlushNode call.
    // This may happen when a client has requested to release all handles with
    // active requests and flush fails.
    ShouldNotRetry,

    // TNodeState::FlushStatus remains in ENodeFlushStatus::FlushRequested
    // state, the flusher should retry attempts to flush data
    ShouldRetry
};

////////////////////////////////////////////////////////////////////////////////

struct TNodeCachedDataPin
{
    const ui64 MaxEvictableSequenceId;
};

////////////////////////////////////////////////////////////////////////////////

// The class is thread safe
class TWriteBackCacheState
{
private:
    const ISequenceIdGeneratorPtr SequenceIdGenerator;
    const ITimerPtr Timer;
    const IWriteBackCacheStateStatsPtr Stats;
    const TFlushBatchLimits FlushBatchLimits;
    const TLog Log;
    const TString LogTag;

    TNodeStateHolder Nodes;
    TDeque<TFlushRequest> FlushAllRequestQueue;

    // FlushAll request that isn't associated with a promise
    ui64 FlushAllSequenceId = 0;

    // Nodes that has unflushed data but are not scheduled for flush
    // Used for optimization: avoid checking flush condition for all nodes when
    // FlushAll is requested
    THashSet<ui64> NodesReadyToFlush;

    TWriteDataRequestManager RequestManager;
    TQueuedOperations QueuedOperations;

    // The following lists hold references to objects owned by TNodeState for
    // all nodes. They are used to track and report MaxTime.
    TIntrusiveList<TBarrier> ActiveBarriers;
    TIntrusiveList<TBarrier> PendingBarriers;
    TIntrusiveList<TFlushRequest> FlushRequests;
    TIntrusiveList<TReleaseHandleRequest> ReleaseHandleRequests;

    // Requests that are hanging due to WriteBackCache failed state
    // It will be used in the future to prevent hanging on session destroy.
    THangingRequests HangingRequests;

    // Either the persistent storage is corrupted or an internal problem in
    // the logic has happened. This is fatal and should result in suspending all
    // operations until manual resolution takes place.
    bool IsFailed = false;

    // Set by Drain() or Shutdown() and never cleared: reject new cached writes
    // and flush existing data.
    std::atomic<bool> DrainRequested = false;

    // Set by Shutdown() and never cleared: permits dropping cached data on
    // flush errors even with live handles.
    bool ShutdownRequested = false;

    // Counts all shutdown drops, including those without live handles.
    ui64 ShutdownDroppedRequestCount = 0;

    // Published when the cache is healthy and no pending writes or cached
    // entries remain.
    std::atomic<bool> Drained = false;

    // Completed by the first successful drain, whether requested by Drain()
    // or Shutdown().
    NThreading::TPromise<void> DrainedPromise = NThreading::NewPromise<void>();

public:
    using TEntryVisitor = TFunctionRef<void(const TCachedWriteDataRequest*)>;

    TWriteBackCacheState(
        IQueuedOperationsProcessor& processor,
        std::unique_ptr<IWriteBackCacheLock> lock,
        IPersistentStoragePtr persistentStorage,
        ITimerPtr timer,
        IWriteBackCacheStateStatsPtr writeBackCacheStateStats,
        IWriteDataRequestManagerStatsPtr writeDataRequestManagerStats,
        INodeStateHolderStatsPtr nodeStateHolderStats,
        const TFlushBatchLimits& flushBatchLimits,
        TLog log,
        TString logTag);

    // Reads state from the persistent storage and schedules node flush
    NProto::TError Init();

    // Stops accepting buffered writes and starts flushing cached data.
    void Drain();

    // Shutdown() is a variation of Drain() that allows dropping cached data on
    // flush errors. The future completes once the cache is drained.
    NThreading::TFuture<void> Shutdown();

    // Lock-free check for drain/shutdown requests
    bool IsDrainRequested() const;

    // Checks without locking whether drain was completed
    bool IsDrained() const;

    // Queues a write and returns a future that completes when the persistent
    // cache stores the write.
    //
    // On admission, the cache takes ownership of the write request. The caller
    // can no longer access the write through that pointer.
    //
    // Once drain starts, returns std::nullopt without reporting a critical
    // event. The request remains available for direct execution.
    std::optional<NThreading::TFuture<NProto::TWriteDataResponse>>
    TryAddWriteDataRequest(std::shared_ptr<NProto::TWriteDataRequest>& request);

    NThreading::TFuture<NCloud::NProto::TError> AddFlushRequest(ui64 nodeId);

    NThreading::TFuture<NCloud::NProto::TError> AddFlushAllRequest();

    NThreading::TFuture<NCloud::NProto::TError> AddReleaseHandleRequest(
        ui64 nodeId,
        ui64 handle);

    void AddHangingRequest(
        NThreading::TPromise<NProto::TReadDataResponse> promise);

    void TriggerPeriodicFlushAll();

    // Includes both flushed and unflushed data.
    // TCachedData::Parts is calculated over pinned data.
    // TCachedData::ReadDataByteCount is calculated over all data.
    // Returns std::nullopt in a failed state
    std::optional<TCachedData> GetCachedData(
        ui64 nodeId,
        ui64 offset,
        ui64 byteCount,
        TNodeCachedDataPin pin) const;

    // Used to adjust node size according to cached data
    ui64 GetMaxWrittenOffset(ui64 nodeId) const;

    // Used to clear max written offset in SetNodeAttr handler
    // Note: a barrier should be acquired via AcquireBarrier
    void ResetMaxWrittenOffset(ui64 nodeId);

    // Keep pinned entries in the cache after a flush. These entries can
    // delay drain and shutdown until the pin is released.
    TNodeCachedDataPin PinCachedData(ui64 nodeId);
    void UnpinCachedData(ui64 nodeId, TNodeCachedDataPin pin);

    // Keep NodeStates alive
    // Used to prevent data race and return correct node size
    TNodeStatePin PinNodeStates();
    void UnpinNodeStates(TNodeStatePin pinId);

    // Visits the requests from the front flush batch that are not prevented
    // from flushing by barriers.
    // Forces completion of an incomplete flush batch if there are no completed
    // flush batches.
    // Returns true on success or false when TWriteBackCacheState::IsFailed is
    // set
    bool VisitUnflushedRequestsFromFrontFlushBatch(
        ui64 nodeId,
        const TEntryVisitor& visitor);

    // Selects and retains a live handle until FlushSucceeded or FlushFailed.
    // Returns NProto::E_INVALID_HANDLE if no handle is available or the cache
    // is in a failed state. Only one flush attempt may hold a handle per node.
    ui64 AcquireFlushHandle(ui64 nodeId);

    // Inform that the first |requestCount| unflushed changes requests have
    // been flushed
    void FlushSucceeded(ui64 nodeId, size_t requestCount);

    // Inform that the flush has failed - the error should be propagated to
    // Flush, FlushAll and ReleaseHandle requests, as well as unallocated
    // pending WriteData requests for the node. In the case of E_FS_NOSPC,
    // unallocated pending requests will be failed for all nodes.
    EFlushRetryStatus FlushFailed(
        ui64 nodeId,
        const NCloud::NProto::TError& error);

    // Barriers enforce sequencing and allow execution of operations without
    // interfering with cache (such as SetNodeAttr or ReadData/WriteData with
    // O_DIRECT/O_SYNC/O_DSYNC)
    // Successfully acquired barrier ensures that:
    // - all prior WriteData requests are flushed and evicted;
    // - no flush will take place until the barrier is released.
    // Returns barrierId on success - it should be released by ReleaseBarrier
    NThreading::TFuture<TResultOrError<ui64>> AcquireBarrier(ui64 nodeId);

    // The barrier should be valid and previously acquired via AcquireBarrier
    void ReleaseBarrier(ui64 nodeId, ui64 barrierId);

    // UpdateStats under lock
    void UpdateStats() const;

private:
    EOperationalState GetOperationalState() const;

    // Combines acquiring mutex and executing queued operations on mutex release
    // TQueuedOperations has custom Release method that:
    // 1. Copies the accumulated operations to a temporary vector.
    // 2. Releases mutex.
    // 3. Executes the operations from the temporary vector.
    TGuard<TQueuedOperations> LockStateAndPostponeQueuedOperations() const;

    NThreading::TFuture<NProto::TWriteDataResponse> AddRequest(
        std::unique_ptr<TCachedWriteDataRequest> request,
        bool handleReleased);

    void TriggerFlushAll(bool includePendingRequests);

    bool GetBackpressureStatus(const TNodeState& nodeState) const;
    void UpdateFlushStatus(ui64 nodeId, TNodeState& nodeState);
    void TriggerFlushCompletions(TNodeState& nodeState);
    void CompleteDrainIfNeeded();

    void EvictUnpinnedFlushedEntries(ui64 nodeId, TNodeState& nodeState);
    void CheckAndAcquireBarriers(TNodeState& nodeState);

    // Callback from QueuedOperations under lock
    void ProcessSerializedRequests();
    void ProcessPendingRequests();
    std::unique_ptr<TCachedWriteDataRequest> GetNextReadyCachedRequest();
    void ProcessReadyCachedRequest(
        std::unique_ptr<TCachedWriteDataRequest> request);

    void EnqueueUnflushedRequest(
        ui64 nodeId,
        TNodeState& nodeState,
        std::unique_ptr<TCachedWriteDataRequest> request);

    void RemoveActiveRequestFromHandleState(
        TNodeState& nodeState,
        TPendingWriteDataRequest* request);

    void RemoveActiveRequestFromHandleState(
        TNodeState& nodeState,
        TCachedWriteDataRequest* request);

    void TriggerReleaseHandleCompletion(
        TNodeState& nodeState,
        ui64 handle,
        THandleState& handleState);

    // Removes the handle from nodeState.Handles when it has no pending or
    // unflushed requests and is not retained by an in-flight flush attempt.
    // Completes any pending ReleaseHandle request before removing the handle.
    // Does nothing if the handle is absent or still in use.
    void TryRemoveUnusedHandle(TNodeState& nodeState, ui64 handle);

    void DropCachedData(
        ui64 nodeId,
        TNodeState& nodeState,
        const NCloud::NProto::TError& error);

    void FailUnallocatedPendingRequest(
        TNodeState& nodeState,
        std::unique_ptr<TPendingWriteDataRequest> request,
        const NCloud::NProto::TError& error);

    void FailNodeUnallocatedPendingRequests(
        TNodeState& nodeState,
        const NCloud::NProto::TError& error);

    void FailAllUnallocatedPendingRequests(const NCloud::NProto::TError& error);

    void RequestDrain();
    void SetFailedFlag();
};

}   // namespace NCloud::NFileStore::NFuse::NWriteBackCache
