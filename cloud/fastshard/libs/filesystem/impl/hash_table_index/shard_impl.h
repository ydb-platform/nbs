#pragma once

#include <cloud/filestore/public/api/protos/node.pb.h>
#include <cloud/filestore/public/api/protos/session.pb.h>

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/fiber_bridge/fiber_shard.h>
#include <cloud/fastshard/libs/filesystem/impl/model/component.h>
#include <cloud/fastshard/libs/filesystem/impl/model/dup_cache.h>
#include <cloud/fastshard/libs/filesystem/impl/model/dup_cache_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/handle_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/hash_table_page_index.h>
#include <cloud/fastshard/libs/filesystem/impl/model/helpers.h>
#include <cloud/fastshard/libs/filesystem/impl/model/lock_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/name_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/node_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/page_store.h>
#include <cloud/fastshard/libs/filesystem/impl/model/session_table.h>
#include <cloud/fastshard/libs/filesystem/impl/model/superblock.h>
#include <cloud/fastshard/libs/storage_group/storage_group.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/error.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/fibers/event.h>
#include <silk/fibers/mutex.h>
#include <silk/util/logger.h>

#include <util/generic/buffer.h>
#include <util/generic/deque.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/system/spinlock.h>

#include <atomic>
#include <mutex>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// Limits of a single log record which releases the page clusters of a node.

constexpr ui64 MaxReleasedPageClusterCount = 1024;
constexpr ui64 MaxReleaseLookupCount = 16384;
constexpr ui64 MaxReleasePageGroupCount = 64;

////////////////////////////////////////////////////////////////////////////////

struct TComponentLayout
{
    // Component tag; the upcoming per-component statistics method will
    // accept these tags, so they must stay stable.
    TString Name;

    ui64 OffsetBytes = 0;
    ui64 SizeBytes = 0;

    // Slot size and count in the component's own units: hash table
    // slots for the tables, page clusters for the data region. Zero
    // when not applicable (the allocator bitmap counts bits).
    ui64 SlotSize = 0;
    ui64 SlotCount = 0;

    IComponent* Component = nullptr;

    // Init reads the whole component into the page cache before the shard
    // gets ready.
    bool LoadUponInit = false;
};

silk::LogLevel LogLevel(const NProto::TError& e);

////////////////////////////////////////////////////////////////////////////////

class THashTableIndexShardImpl
{
private:
    const TString FileSystemId;
    const ui32 ShardNo;
    const ui64 Generation;
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig Config;
    const ui64 PageSize;
    const ui64 PageClusterSize;
    ui64 DataPageClusterCount = 0;

    IStorageGroupPtr Storage;
    std::atomic<bool> Initialized = false;
    std::atomic<bool> Ready = false;
    IPageStorePtr PageStore;
    TSuperBlock SuperBlock;
    TNodeTable Nodes;
    TNameTable Names;
    THandleTable Handles;
    TLockTable Locks;
    TSessionTable Sessions;
    TDupCacheTable DupCacheTable;
    THashTablePageIndex PageIndex;
    TPageAllocator PageAllocator;

    mutable silk::FiberMutex Mutex;

    // The in-memory copy of DupCacheTable, guarded by Mutex.
    TDupCache DupCache;

    //
    // The number of the entries of the committed state of DupCacheTable,
    // guarded by Mutex. Counted upon LoadDupCache, updated after the log
    // record of each change is written.
    //

    ui64 UsedDupCacheEntryCount = 0;

    TVector<TComponentLayout> Layout;
    mutable silk::FiberMutex LayoutMutex;

    silk::FiberMutex CleanupMutex;
    TDeque<ui64> CleanupNodeIds;

    std::atomic<bool> CleanupStopRequested = false;
    std::atomic<bool> CleanupStarted = false;
    silk::FiberEvent CleanupWakeup;
    silk::FiberEvent CleanupExited;

public:
    THashTableIndexShardImpl(
        TString fileSystemId,
        ui32 shardNo,
        ui64 generation,
        IStorageGroupPtr storageGroup,
        NCloud::NProto::NFastShard::TPersistentFastShardConfig config);

private:
    static ui64 CalcRequiredMetadataPageCount(
        const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config,
        ui32 pageSize,
        ui64* dataPageClusterCount);

    void InitDataStructures();

    TLoggingContext MakeLoggingContext() const;

public:
    void DumpLayoutHtml(IOutputStream& out) const;

    void DumpLayoutJson(IOutputStream& out) const;

    [[nodiscard]] NCloud::NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig) const;

public:
    NFileStore::NProto::TGetNodeAttrBatchResponse GetNodeAttrBatch(
        NFileStore::NProto::TGetNodeAttrBatchRequest request);

    NProto::TError GetNodeAttr(
        TLoggingContext& lc,
        ui64 nodeId,
        const TString& name,
        NFileStore::NProto::TNodeAttr* attr);

    NFileStore::NProto::TGetNodeAttrResponse GetNodeAttr(
        NFileStore::NProto::TGetNodeAttrRequest request);

    NFileStore::NProto::TSetNodeAttrResponse SetNodeAttr(
        NFileStore::NProto::TSetNodeAttrRequest request);

    NProto::TError ZeroNodeDataTail(
        TLoggingContext& lc,
        ui64 nodeId,
        ui64 prevSize,
        ui64 newSize,
        TWriteContext& writeContext);

    NProto::TError UpdateNodeAttr(
        TLoggingContext& lc,
        ui64 nodeId,
        ui32 flags,
        const NFileStore::NProto::TSetNodeAttrRequest::TUpdate& update,
        TWriteContext& writeContext,
        NFileStore::NProto::TNodeAttr* attr,
        bool* truncateDone);

    NProto::TError CreateNodeImpl(
        TLoggingContext& lc,
        const TString& name,
        ui32 mode,
        ui64 uid,
        ui64 gid,
        TWriteContext& writeContext,
        NFileStore::NProto::TNodeAttr* attr);

    NProto::TError LinkNode(
        TLoggingContext& lc,
        const TString& name,
        ui64 targetNodeId,
        TWriteContext& writeContext,
        NFileStore::NProto::TNodeAttr* attr);

    NFileStore::NProto::TCreateNodeResponse CreateNode(
        NFileStore::NProto::TCreateNodeRequest request);

    NProto::TError ReleasePageClusters(
        TLoggingContext& lc,
        ui64 nodeId,
        ui64 firstPageClusterId,
        TWriteContext& writeContext,
        ui64* endPageClusterId,
        ui64* releasedCount);

    NProto::TError TruncateNode(
        TLoggingContext& lc,
        ui64 nodeId,
        TWriteContext& writeContext,
        bool* done);

    NProto::TError DestroyNode(
        TLoggingContext& lc,
        ui64 nodeId,
        TWriteContext& writeContext,
        bool* done);

    NProto::TError UnrefNode(
        TLoggingContext& lc,
        ui64 nodeId,
        TWriteContext& writeContext,
        bool* orphaned);

    void EnqueueNodeForCleanup(ui64 nodeId);

    void RunCleanup();
    void StopCleanup();

    NFileStore::NProto::TUnlinkNodeResponse UnlinkNode(
        NFileStore::NProto::TUnlinkNodeRequest request);

    NFileStore::NProto::TCreateHandleResponse CreateHandle(
        NFileStore::NProto::TCreateHandleRequest request);

    NFileStore::NProto::TDestroyHandleResponse DestroyHandle(
        NFileStore::NProto::TDestroyHandleRequest request);

    NFileStore::NProto::TWriteDataResponse WriteData(
        NFileStore::NProto::TWriteDataRequest request);

    NFileStore::NProto::TReadDataResponse ReadData(
        NFileStore::NProto::TReadDataRequest request);

    NFileStore::NProto::TAccessNodeResponse AccessNode(
        NFileStore::NProto::TAccessNodeRequest request);

    // Writes zeroes to the range [beginInCluster, endInCluster) of a storage
    // page cluster. The offsets are relative to the start of the page cluster.
    NProto::TError ZeroPageClusterRange(
        TLoggingContext& lc,
        ui64 storagePageClusterId,
        ui64 beginInCluster,
        ui64 endInCluster,
        TWriteContext& writeContext);

    // Zeroes the data of the node in [offset, end). Stops early if the rest
    // does not fit the log record, offset tells where to continue.
    NProto::TError ZeroNodeDataRange(
        TLoggingContext& lc,
        ui64 nodeId,
        ui64 dataEnd,
        ui64 end,
        TWriteContext& writeContext,
        ui64& offset);

    // Does the part of the request which fits a single log record. offset is
    // the start of the range which is not zeroed yet.
    NProto::TError AllocateDataStep(
        TLoggingContext& lc,
        const NFileStore::NProto::TAllocateDataRequest& request,
        ui64& offset,
        bool* done);

    NFileStore::NProto::TAllocateDataResponse AllocateData(
        NFileStore::NProto::TAllocateDataRequest request);

    NFileStore::NProto::TAcquireLockResponse AcquireLock(
        NFileStore::NProto::TAcquireLockRequest request);

    NFileStore::NProto::TReleaseLockResponse ReleaseLock(
        NFileStore::NProto::TReleaseLockRequest request);

    NFileStore::NProto::TTestLockResponse TestLock(
        NFileStore::NProto::TTestLockRequest request);

    NFileStore::NProto::TRemoveNodeXAttrResponse RemoveNodeXAttr(
        NFileStore::NProto::TRemoveNodeXAttrRequest request);

    NFileStore::NProto::TGetNodeXAttrResponse GetNodeXAttr(
        NFileStore::NProto::TGetNodeXAttrRequest request);

    NFileStore::NProto::TSetNodeXAttrResponse SetNodeXAttr(
        NFileStore::NProto::TSetNodeXAttrRequest request);

    NFileStore::NProto::TListNodeXAttrResponse ListNodeXAttr(
        NFileStore::NProto::TListNodeXAttrRequest request);

    NFileStore::NProto::TCreateSessionInternalResponse CreateSessionInternal(
        NFileStore::NProto::TCreateSessionInternalRequest request);

    NFileStore::NProto::TResetSessionResponse ResetSession(
        NFileStore::NProto::TResetSessionRequest request);

    NFileStore::NProto::TDestroySessionInternalResponse DestroySessionInternal(
        NFileStore::NProto::TDestroySessionInternalRequest request);

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;

    [[nodiscard]] NProto::TError CollectBasicStats(
        TFileSystemShardStats* stats) const;

private:
    template <typename TResponse, typename TRequest>
    TResponse NotImplemented(TRequest request)
    {
        Y_UNUSED(request);

        TResponse response;
        *response.MutableError() = MakeError(E_FS_NOTSUPP);
        return response;
    }

    NProto::TError CheckInitialized() const;

    template <typename TResponse>
    bool CheckInitialized(TResponse& response) const
    {
        auto error = CheckInitialized();
        if (HasError(error)) {
            *response.MutableError() = std::move(error);
            return false;
        }

        return true;
    }

    NProto::TError CleanupStep(bool* idle);

    NProto::TError CleanupNode(ui64 nodeId, bool* done);

    bool HasNodesForCleanup();

    void CompleteDeallocations(const TWriteContext& writeContext);

    NProto::TError CheckReady() const;

    template <typename TResponse>
    bool CheckReady(TResponse& response) const
    {
        auto error = CheckReady();
        if (HasError(error)) {
            *response.MutableError() = std::move(error);
            return false;
        }

        return true;
    }

    NProto::TError AddSession(
        const TString& clientId,
        const TString& sessionId,
        TWriteContext& writeContext,
        TSessionTableSlot* slot);

    NProto::TError ReplaceSession(
        const TString& sessionId,
        ui64 slotNo,
        TWriteContext& writeContext,
        TSessionTableSlot* slot,
        ui64* deletedDupCacheEntryCount);

    NProto::TError InitSession(
        const TString& sessionId,
        TWriteContext& writeContext,
        TSessionTableSlot* slot);

    NProto::TError EnsureSession(
        const TLoggingContext& lc,
        const char* methodName,
        const NFileStore::NProto::THeaders& headers,
        TWriteContext& writeContext,
        TSessionTableSlot* session);

    bool ReplayCreateHandle(
        const TLoggingContext& lc,
        const NFileStore::NProto::TCreateHandleRequest& request,
        const TSessionTableSlot& session,
        TWriteContext& writeContext,
        NFileStore::NProto::TCreateHandleResponse* response);

    NProto::TError AddDupCacheEntry(
        const TLoggingContext& lc,
        const TSessionTableSlot& session,
        ui64 requestId,
        const NFileStore::NProto::TCreateHandleResponse& response,
        TWriteContext& writeContext,
        ui64* entryId,
        bool* entryAdded);

    NProto::TError LoadDupCache();

public:
    NProto::TError Init();

    void TearDown();

    NProto::TError CheckFormat();

    NProto::TError LoadComponents();

    NProto::TError Format();
};

}   // namespace NCloud::NFastShard
