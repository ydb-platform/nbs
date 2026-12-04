#pragma once

#include <cloud/filestore/libs/storage/fastshard/iface/fs.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/component.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/handle_table.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/hash_table_page_index.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/helpers.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/name_table.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/node_table.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/page_store.h>
#include <cloud/filestore/libs/storage/fastshard/impl/model/superblock.h>
#include <cloud/filestore/public/api/protos/node.pb.h>
#include <cloud/filestore/public/api/protos/session.pb.h>

#include <cloud/fastshard/libs/storage_group/storage_group.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/error.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <silk/fibers/mutex.h>
#include <silk/util/logger.h>

#include <util/generic/buffer.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/stream/output.h>
#include <util/string/builder.h>

#include <atomic>
#include <mutex>

namespace NCloud::NFileStore::NStorage::NFastShard {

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

    IStorageGroupPtr Storage;
    std::atomic<bool> Initialized = false;
    std::atomic<bool> Ready = false;
    IPageStorePtr PageStore;
    TSuperBlock SuperBlock;
    TNodeTable Nodes;
    TNameTable Names;
    THandleTable Handles;
    THashTablePageIndex PageIndex;
    TPageAllocator PageAllocator;

    mutable silk::FiberMutex Mutex;

    TVector<TComponentLayout> Layout;
    mutable silk::FiberMutex LayoutMutex;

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
        ui32 pageSize);

    void InitDataStructures();

    TLoggingContext MakeLoggingContext() const;

public:
    void DumpLayoutHtml(IOutputStream& out) const;

    void DumpLayoutJson(IOutputStream& out) const;

    [[nodiscard]] NCloud::NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig) const;

public:
    NProto::TGetNodeAttrBatchResponse GetNodeAttrBatch(
        NProto::TGetNodeAttrBatchRequest request);

    NProto::TError GetNodeAttr(
        TLoggingContext& lc,
        ui64 nodeId,
        const TString& name,
        NProto::TNodeAttr* attr);

    NProto::TGetNodeAttrResponse GetNodeAttr(
        NProto::TGetNodeAttrRequest request);

    NProto::TSetNodeAttrResponse SetNodeAttr(
        NProto::TSetNodeAttrRequest request);

    NProto::TError CreateNodeImpl(
        TLoggingContext& lc,
        const TString& name,
        ui32 mode,
        ui64 uid,
        ui64 gid,
        TWriteContext& writeContext,
        NProto::TNodeAttr* attr);

    NProto::TCreateNodeResponse CreateNode(NProto::TCreateNodeRequest request);

    NProto::TError DestroyNode(
        TLoggingContext& lc,
        ui64 nodeId,
        TWriteContext& writeContext);

    NProto::TError UnrefNode(
        TLoggingContext& lc,
        ui64 nodeId,
        TWriteContext& writeContext);

    NProto::TUnlinkNodeResponse UnlinkNode(NProto::TUnlinkNodeRequest request);

    NProto::TCreateHandleResponse CreateHandle(
        NProto::TCreateHandleRequest request);

    NProto::TDestroyHandleResponse DestroyHandle(
        NProto::TDestroyHandleRequest request);

    NProto::TWriteDataResponse WriteData(NProto::TWriteDataRequest request);

    NProto::TReadDataResponse ReadData(NProto::TReadDataRequest request);

    NProto::TAccessNodeResponse AccessNode(NProto::TAccessNodeRequest request);

    NProto::TAllocateDataResponse AllocateData(
        NProto::TAllocateDataRequest request);

    NProto::TAcquireLockResponse AcquireLock(
        NProto::TAcquireLockRequest request);

    NProto::TReleaseLockResponse ReleaseLock(
        NProto::TReleaseLockRequest request);

    NProto::TTestLockResponse TestLock(NProto::TTestLockRequest request);

    NProto::TRemoveNodeXAttrResponse RemoveNodeXAttr(
        NProto::TRemoveNodeXAttrRequest request);

    NProto::TGetNodeXAttrResponse GetNodeXAttr(
        NProto::TGetNodeXAttrRequest request);

    NProto::TSetNodeXAttrResponse SetNodeXAttr(
        NProto::TSetNodeXAttrRequest request);

    NProto::TListNodeXAttrResponse ListNodeXAttr(
        NProto::TListNodeXAttrRequest request);

    NProto::TCreateSessionInternalResponse CreateSessionInternal(
        NProto::TCreateSessionInternalRequest request);

    NProto::TResetSessionResponse ResetSession(
        NProto::TResetSessionRequest request);

    NProto::TDestroySessionInternalResponse DestroySessionInternal(
        NProto::TDestroySessionInternalRequest request);

    [[nodiscard]] NProto::TError CollectStats(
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

public:
    NProto::TError Init();

    void TearDown();

    NProto::TError CheckFormat();

    NProto::TError Format();
};

}   // namespace NCloud::NFileStore::NStorage::NFastShard
