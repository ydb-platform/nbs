#pragma once

#include "public.h"

#include "tablet_database.h"
#include "tablet_state_cache.h"

#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/core/request_info.h>
#include <cloud/filestore/libs/storage/model/block_buffer.h>
#include <cloud/filestore/libs/storage/model/public.h>
#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>
#include <cloud/filestore/libs/storage/tablet/model/block.h>
#include <cloud/filestore/libs/storage/tablet/model/internal_request_id.h>
#include <cloud/filestore/libs/storage/tablet/model/profile_log_events.h>
#include <cloud/filestore/libs/storage/tablet/model/range_locks.h>
#include <cloud/filestore/libs/storage/tablet/model/request_metrics.h>
#include <cloud/filestore/libs/storage/tablet/model/xattr_acl_helpers.h>
#include <cloud/filestore/libs/storage/tablet/protos/tablet.pb.h>
#include <cloud/filestore/libs/storage/tablet/query/executor.h>

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/byte_range.h>
#include <cloud/storage/core/libs/common/error.h>

#include <util/folder/pathsplit.h>
#include <util/generic/guid.h>
#include <util/generic/hash_set.h>
#include <util/generic/intrlist.h>
#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/generic/utility.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_VALIDATE_TX_SESSION(event, args)                             \
    if (auto session =                                                         \
            FindSession(args.ClientId, args.SessionId, args.SessionSeqNo);     \
        !session)                                                              \
    {                                                                          \
        args.Error = ErrorInvalidSession(                                      \
            args.ClientId,                                                     \
            args.SessionId,                                                    \
            args.SessionSeqNo);                                                \
        return true;                                                           \
    }                                                                          \
// FILESTORE_VALIDATE_TX_SESSION

#define FILESTORE_VALIDATE_DUPTX_SESSION(event, args)                          \
    FILESTORE_VALIDATE_TX_SESSION(event, args)                                 \
    else if (session->LookupDupEntry(args.RequestId)) {                        \
        args.Error = ErrorDuplicate();                                         \
        return true;                                                           \
    }                                                                          \
// FILESTORE_VALIDATE_TX_SESSION

#define FILESTORE_VALIDATE_TX_ERROR(event, args)                               \
    if (FAILED(args.Error.GetCode())) {                                        \
        return;                                                                \
    }                                                                          \
// FILESTORE_VALIDATE_TX_ERROR

////////////////////////////////////////////////////////////////////////////////

// read-only transactions can be executed atop of an in-memory cache
#define FILESTORE_TABLET_INDEX_RO_TRANSACTIONS(xxx, ...)                       \
    xxx(ResolvePath,                        __VA_ARGS__)                       \
    xxx(AccessNode,                         __VA_ARGS__)                       \
    xxx(ListNodes,                          __VA_ARGS__)                       \
    xxx(ReadLink,                           __VA_ARGS__)                       \
                                                                               \
    xxx(GetNodeAttr,                        __VA_ARGS__)                       \
    xxx(GetNodeAttrBatch,                   __VA_ARGS__)                       \
    xxx(GetNodeXAttr,                       __VA_ARGS__)                       \
    xxx(ListNodeXAttr,                      __VA_ARGS__)                       \
                                                                               \
    xxx(UnsafeGetNode,                      __VA_ARGS__)                       \
    xxx(UnsafeGetNodeRef,                   __VA_ARGS__)                       \
                                                                               \
    xxx(LoadNodeRefs,                       __VA_ARGS__)                       \
    xxx(LoadNodes,                          __VA_ARGS__)                       \
                                                                               \
    xxx(ReadData,                           __VA_ARGS__)                       \
                                                                               \
    xxx(ReadNodeRefs,                       __VA_ARGS__)                       \
// FILESTORE_TABLET_RO_TRANSACTIONS

#define FILESTORE_TABLET_RW_TRANSACTIONS(xxx, ...)                             \
    xxx(InitSchema,                         __VA_ARGS__)                       \
    xxx(LoadState,                          __VA_ARGS__)                       \
    xxx(LoadCompactionMapChunk,             __VA_ARGS__)                       \
    xxx(UpdateConfig,                       __VA_ARGS__)                       \
    xxx(ConfigureShards,                    __VA_ARGS__)                       \
    xxx(ConfigureAsShard,                   __VA_ARGS__)                       \
                                                                               \
    xxx(CreateSession,                      __VA_ARGS__)                       \
    xxx(SyncShardSessions,                  __VA_ARGS__)                       \
    xxx(ResetSession,                       __VA_ARGS__)                       \
    xxx(DestroySession,                     __VA_ARGS__)                       \
                                                                               \
    xxx(CreateCheckpoint,                   __VA_ARGS__)                       \
    xxx(DeleteCheckpoint,                   __VA_ARGS__)                       \
                                                                               \
    xxx(CreateQuota,                        __VA_ARGS__)                       \
    xxx(UpdateQuota,                        __VA_ARGS__)                       \
    xxx(DeleteQuota,                        __VA_ARGS__)                       \
                                                                               \
    xxx(CreateNode,                         __VA_ARGS__)                       \
    xxx(UnlinkNode,                         __VA_ARGS__)                       \
    xxx(CompleteUnlinkNode,                 __VA_ARGS__)                       \
    xxx(PrepareUnlinkDirectoryNode,         __VA_ARGS__)                       \
    xxx(AbortUnlinkDirectoryNode,           __VA_ARGS__)                       \
    xxx(LinkNodeInShard,                    __VA_ARGS__)                       \
    xxx(RenameNode,                         __VA_ARGS__)                       \
    xxx(PrepareRenameNodeInSource,          __VA_ARGS__)                       \
    xxx(RenameNodeInDestination,            __VA_ARGS__)                       \
    xxx(CommitRenameNodeInSource,           __VA_ARGS__)                       \
    xxx(DeleteResponseLogEntries,           __VA_ARGS__)                       \
    xxx(DestroyDeferredNodes,               __VA_ARGS__)                       \
    xxx(GetResponseLogEntry,                __VA_ARGS__)                       \
    xxx(WriteResponseLogEntry,              __VA_ARGS__)                       \
                                                                               \
    xxx(SetNodeAttr,                        __VA_ARGS__)                       \
    xxx(SetNodeXAttr,                       __VA_ARGS__)                       \
    xxx(RemoveNodeXAttr,                    __VA_ARGS__)                       \
    xxx(SetHasXAttrs,                       __VA_ARGS__)                       \
                                                                               \
    xxx(CreateHandle,                       __VA_ARGS__)                       \
    xxx(ConfirmCreateHandle,                __VA_ARGS__)                       \
    xxx(DestroyHandle,                      __VA_ARGS__)                       \
                                                                               \
    xxx(AcquireLock,                        __VA_ARGS__)                       \
    xxx(ReleaseLock,                        __VA_ARGS__)                       \
    xxx(TestLock,                           __VA_ARGS__)                       \
                                                                               \
    xxx(WriteData,                          __VA_ARGS__)                       \
    xxx(AddData,                            __VA_ARGS__)                       \
    xxx(AddDataUnconfirmed,                 __VA_ARGS__)                       \
    xxx(DeleteUnconfirmedData,              __VA_ARGS__)                       \
    xxx(AllocateData,                       __VA_ARGS__)                       \
                                                                               \
    xxx(AddBlob,                            __VA_ARGS__)                       \
    xxx(Cleanup,                            __VA_ARGS__)                       \
    xxx(Compaction,                         __VA_ARGS__)                       \
    xxx(DeleteZeroCompactionRanges,         __VA_ARGS__)                       \
    xxx(WriteCompactionMap,                 __VA_ARGS__)                       \
    xxx(DeleteGarbage,                      __VA_ARGS__)                       \
    xxx(DumpCompactionRange,                __VA_ARGS__)                       \
    xxx(ExecuteQuery,                       __VA_ARGS__)                       \
    xxx(FlushBytes,                         __VA_ARGS__)                       \
    xxx(TrimBytes,                          __VA_ARGS__)                       \
    xxx(ZeroRange,                          __VA_ARGS__)                       \
                                                                               \
    xxx(FilterAliveNodes,                   __VA_ARGS__)                       \
    xxx(ChangeStorageConfig,                __VA_ARGS__)                       \
                                                                               \
    xxx(DeleteOpLogEntry,                   __VA_ARGS__)                       \
    xxx(GetOpLogEntry,                      __VA_ARGS__)                       \
    xxx(ListOpLogEntries,                   __VA_ARGS__)                       \
    xxx(WriteOpLogEntry,                    __VA_ARGS__)                       \
    xxx(CommitNodeCreationInShard,          __VA_ARGS__)                       \
                                                                               \
    xxx(UnsafeCreateNode,                   __VA_ARGS__)                       \
    xxx(UnsafeDeleteNode,                   __VA_ARGS__)                       \
    xxx(UnsafeUpdateNode,                   __VA_ARGS__)                       \
    xxx(UnsafeCreateNodeRef,                __VA_ARGS__)                       \
    xxx(UnsafeDeleteNodeRef,                __VA_ARGS__)                       \
    xxx(UnsafeUpdateNodeRef,                __VA_ARGS__)                       \
    xxx(UnsafeCreateHandle,                 __VA_ARGS__)                       \
    xxx(UnsafeChangeTabletState,            __VA_ARGS__)                       \
// FILESTORE_TABLET_RW_TRANSACTIONS

#define FILESTORE_TABLET_TRANSACTIONS(xxx, ...)                                \
    FILESTORE_TABLET_INDEX_RO_TRANSACTIONS(xxx, __VA_ARGS__)                   \
    FILESTORE_TABLET_RW_TRANSACTIONS(xxx, __VA_ARGS__)                         \
// FILESTORE_TABLET_TRANSACTIONS

////////////////////////////////////////////////////////////////////////////////

struct TErrorAware
{
    NProto::TError Error;
    bool CommitIdOverflow = false;
    TString CommitIdOverflowMessage;

    void OnCommitIdOverflow()
    {
        Error = ErrorCommitIdOverflow();
        CommitIdOverflow = true;
    }

    void Clear()
    {
        Y_DEBUG_ABORT_UNLESS(!HasError(Error));
        Y_DEBUG_ABORT_UNLESS(!CommitIdOverflow);

        if (HasError(Error) || CommitIdOverflow) {
            Error = MakeError(E_INVALID_STATE, TStringBuilder()
                << "Attempt to clear tx context with an error"
                << ", Error: " << FormatError(Error)
                << ", CommitIdOverflow: " << CommitIdOverflow);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TSessionAware
{
    const TString ClientId;
    const TString FileSystemId;
    const TString SessionId;
    const ui64 RequestId;
    const ui64 SessionSeqNo;

    template<typename T>
    explicit TSessionAware(const T& request) noexcept
        : ClientId(GetClientId(request))
        , FileSystemId(GetFileSystemId(request))
        , SessionId(GetSessionId(request))
        , RequestId(GetRequestId(request))
        , SessionSeqNo(GetSessionSeqNo(request))
    {}
};

/**
 * @brief Transactions, derived from this class, may modify inode-related data.
 * Thus, to guarantee consistency, they store all the changes applied to this
 * data in the request log.
 */
struct TIndexStateNodeUpdates
{
    TVector<IInMemoryIndexState::TIndexStateRequest> NodeUpdates;

    // Sent to the tablet's clients after NodeUpdates are applied to the
    // in-memory index state.
    TVector<NProto::TFileSystemEvent> FileSystemEvents;

    void Clear()
    {
        NodeUpdates.clear();
        FileSystemEvents.clear();
    }
};

struct TProfileAware
{
    NProto::TProfileLogRequestInfo ProfileLogRequest;

    explicit TProfileAware(EFileStoreSystemRequest requestType) noexcept
    {
        ProfileLogRequest.SetRequestType(static_cast<ui32>(requestType));
    }

    explicit TProfileAware(NProto::TProfileLogRequestInfo profileLogRequest) noexcept
        : ProfileLogRequest(std::move(profileLogRequest))
    {
    }

protected:
    void Clear()
    {
        const ui32 requestType = ProfileLogRequest.GetRequestType();

        ProfileLogRequest.Clear();
        ProfileLogRequest.SetRequestType(requestType);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTxIndexTabletBase
{
    virtual ~TTxIndexTabletBase() = default;

    virtual void Clear() = 0;

    // It is possible to implement custom logic that mutates the transaction
    // state upon transaction restart
    virtual void OnRestart()
    {}
};

////////////////////////////////////////////////////////////////////////////////

struct TNodeOps
{
    template <typename T>
    static auto GetNodeId(const T& value)
    {
        return value;
    }

    static auto GetNodeId(const INodeIndexTabletDatabase::TNode& node)
    {
        return node.NodeId;
    }

    struct TNodeSetHash
    {
        template <typename T>
        size_t operator ()(const T& value) const noexcept
        {
            return IntHash(GetNodeId(value));
        }
    };

    struct TNodeSetEqual
    {
        template <typename T1, typename T2>
        bool operator ()(const T1& lhs, const T2& rhs) const noexcept
        {
            return GetNodeId(lhs) == GetNodeId(rhs);
        }
    };
};

using TNodeSet = THashSet<
    INodeIndexTabletDatabase::TNode,
    TNodeOps::TNodeSetHash,
    TNodeOps::TNodeSetEqual>;

////////////////////////////////////////////////////////////////////////////////

struct TTxIndexTablet
{
    //
    // InitSchema
    //

    struct TInitSchema: TTxIndexTabletBase
    {
        // actually unused, needed in tablet_tx.h to avoid sophisticated
        // template tricks
        const TRequestInfoPtr RequestInfo;

        TInitSchema() = default;

        void Clear() override
        {
            // nothing to do
        }
    };

    //
    // LoadState
    //

    struct TLoadState: TTxIndexTabletBase, TErrorAware
    {
        // actually unused, needed in tablet_tx.h to avoid sophisticated
        // template tricks
        const TRequestInfoPtr RequestInfo;

        NProto::TFileSystem FileSystem;
        NProto::TFileSystemStats FileSystemStats;
        NCloud::NProto::TTabletStorageInfo TabletStorageInfo;
        TMaybe<INodeIndexTabletDatabase::TNode> RootNode;
        TVector<NProto::TSession> Sessions;
        TVector<NProto::TSessionHandle> Handles;
        TVector<NProto::TSessionLock> Locks;
        TVector<TIndexTabletDatabase::TFreshBytesEntry> FreshBytes;
        TVector<TIndexTabletDatabase::TFreshBlock> FreshBlocks;
        TVector<TPartialBlobId> NewBlobs;
        TVector<TPartialBlobId> GarbageBlobs;
        TVector<NProto::TCheckpoint> Checkpoints;
        TVector<NProto::TQuota> Quotas;
        TVector<TQuotaUsage> QuotaUsages;
        TVector<NProto::TDupCacheEntry> DupCache;
        TMaybe<NProto::TStorageConfig> StorageConfig;
        TVector<NProto::TSessionHistoryEntry> SessionHistory;
        TVector<NProto::TOpLogEntry> OpLog;
        TVector<NProtoPrivate::TResponseLogEntry> ResponseLog;
        TVector<TDeletionMarker> LargeDeletionMarkers;
        TVector<ui64> OrphanNodeIds;
        TVector<ui64> DeferredNodeDestructionIds;
        TVector<TIndexTabletDatabase::TUnconfirmedDataEntry> UnconfirmedData;

        void Clear() override
        {
            TErrorAware::Clear();

            FileSystem.Clear();
            FileSystemStats.Clear();
            TabletStorageInfo.Clear();
            RootNode.Clear();
            Sessions.clear();
            Handles.clear();
            Locks.clear();
            FreshBytes.clear();
            FreshBlocks.clear();
            NewBlobs.clear();
            GarbageBlobs.clear();
            Checkpoints.clear();
            Quotas.clear();
            QuotaUsages.clear();
            DupCache.clear();
            StorageConfig.Clear();
            SessionHistory.clear();
            OpLog.clear();
            ResponseLog.clear();
            LargeDeletionMarkers.clear();
            OrphanNodeIds.clear();
            DeferredNodeDestructionIds.clear();
            UnconfirmedData.clear();
        }
    };

    //
    // LoadCompactionMapChunk
    //

    struct TLoadCompactionMapChunk: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const ui32 FirstRangeId;
        const ui32 RangeCount;

        TVector<TCompactionRangeInfo> CompactionMap;
        ui32 LastRangeId = 0;

        TLoadCompactionMapChunk(
                TRequestInfoPtr requestInfo,
                ui32 firstRangeId,
                ui32 rangeCount)
            : RequestInfo(std::move(requestInfo))
            , FirstRangeId(firstRangeId)
            , RangeCount(rangeCount)
        {
        }

        void Clear() override
        {
            CompactionMap.clear();
            LastRangeId = 0;
        }
    };

    //
    // UpdateConfig
    //

    struct TUpdateConfig: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 TxId;
        const NProto::TFileSystem FileSystem;

        TUpdateConfig(
                TRequestInfoPtr requestInfo,
                ui64 txId,
                NProto::TFileSystem fileSystem)
            : RequestInfo(std::move(requestInfo))
            , TxId(txId)
            , FileSystem(std::move(fileSystem))
        {}

        void Clear() override
        {
            // nothing to do
        }
    };

    //
    // ConfigureShards
    //

    struct TConfigureShards: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        NProtoPrivate::TConfigureShardsRequest Request;

        TConfigureShards(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TConfigureShardsRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            // nothing to do
        }
    };

    //
    // ConfigureAsShard
    //

    struct TConfigureAsShard: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const bool IsFastShard;
        NProtoPrivate::TConfigureAsShardRequest Request;

        TConfigureAsShard(
                TRequestInfoPtr requestInfo,
                bool isFastShard,
                NProtoPrivate::TConfigureAsShardRequest request)
            : RequestInfo(std::move(requestInfo))
            , IsFastShard(isFastShard)
            , Request(std::move(request))
        {}

        void Clear() override
        {
            // nothing to do
        }
    };

    //
    // CreateSession
    //

    struct TCreateSession: TTxIndexTabletBase, TErrorAware
    {
        /* const */ TRequestInfoPtr RequestInfo;
        /* const */ NProto::TCreateSessionInternalRequest Request;

        TString SessionId;
        bool SessionRecovered = false;
        ui64 OwnerGeneration = 0;
        // see TSession::CanBeSyncedLazily
        bool CanBeSyncedLazily = false;

        TCreateSession(
                TRequestInfoPtr requestInfo,
                NProto::TCreateSessionInternalRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            SessionId.clear();
            SessionRecovered = false;
            OwnerGeneration = 0;
            CanBeSyncedLazily = false;
        }
    };

    //
    // SyncShardSessions
    //

    struct TSyncShardSessions: TTxIndexTabletBase, TErrorAware
    {
        /* const */ TRequestInfoPtr RequestInfo;
        /* const */ NProtoPrivate::TSyncShardSessionsRequest Request;

        TSyncShardSessions(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TSyncShardSessionsRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
        }
    };

    //
    // ResetSession
    //

    struct TResetSession
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        /* const */ TRequestInfoPtr RequestInfo;
        const TString SessionId;
        const ui64 SessionSeqNo;
        const ui32 MaxHandlesPerTx;
        const bool IsContinuation;
        /* const */ NProto::TResetSessionRequest Request;

        TNodeSet Nodes;
        bool Completed = false;

        TResetSession(
                TRequestInfoPtr requestInfo,
                TString sessionId,
                ui64 sessionSeqNo,
                ui32 maxHandlesPerTx,
                bool isContinuation,
                NProto::TResetSessionRequest request)
            : RequestInfo(std::move(requestInfo))
            , SessionId(std::move(sessionId))
            , SessionSeqNo(sessionSeqNo)
            , MaxHandlesPerTx(maxHandlesPerTx)
            , IsContinuation(isContinuation)
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            Nodes.clear();
            Completed = false;
        }
    };

    //
    // DestroySession
    //

    struct TDestroySession
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        /* const */ TRequestInfoPtr RequestInfo;
        const TString SessionId;
        const ui64 SessionSeqNo;
        const ui32 MaxHandlesPerTx;
        const bool IsContinuation;
        /* const */ NProto::TDestroySessionInternalRequest Request;

        TNodeSet Nodes;
        ui64 CommitId = InvalidCommitId;
        bool Completed = false;

        TDestroySession(
                TRequestInfoPtr requestInfo,
                TString sessionId,
                ui64 sessionSeqNo,
                ui32 maxHandlesPerTx,
                bool isContinuation,
                NProto::TDestroySessionInternalRequest request)
            : RequestInfo(std::move(requestInfo))
            , SessionId(std::move(sessionId))
            , SessionSeqNo(sessionSeqNo)
            , MaxHandlesPerTx(maxHandlesPerTx)
            , IsContinuation(isContinuation)
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            Nodes.clear();
            Completed = false;
        }
    };

    //
    // CreateCheckpoint
    //

    struct TCreateCheckpoint
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const TString CheckpointId;
        const ui64 NodeId;

        ui64 CommitId = InvalidCommitId;

        TCreateCheckpoint(
                TRequestInfoPtr requestInfo,
                TString checkpointId,
                ui64 nodeId)
            : RequestInfo(std::move(requestInfo))
            , CheckpointId(std::move(checkpointId))
            , NodeId(nodeId)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
        }
    };

    //
    // DeleteCheckpoint
    //

    struct TDeleteCheckpoint
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const TString CheckpointId;
        const EDeleteCheckpointMode Mode;
        const ui64 CollectBarrier;

        ui64 CommitId = InvalidCommitId;

        TVector<ui64> NodeIds;
        TVector<INodeIndexTabletDatabase::TNode> Nodes;
        TVector<TIndexTabletDatabase::TNodeAttr> NodeAttrs;
        TVector<INodeIndexTabletDatabase::TNodeRef> NodeRefs;

        TVector<TIndexTabletDatabase::TCheckpointBlob> Blobs;
        TVector<INodeIndexTabletDatabase::TMixedBlob> MixedBlobs;

        // NOTE: should persist state across tx restarts
        TSet<ui32> MixedBlocksRanges;

        TDeleteCheckpoint(
                TRequestInfoPtr requestInfo,
                TString checkpointId,
                EDeleteCheckpointMode mode,
                ui64 collectBarrier)
            : RequestInfo(std::move(requestInfo))
            , CheckpointId(std::move(checkpointId))
            , Mode(mode)
            , CollectBarrier(collectBarrier)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;

            NodeIds.clear();
            Nodes.clear();
            NodeAttrs.clear();
            NodeRefs.clear();

            Blobs.clear();
            MixedBlobs.clear();
        }
    };

    //
    // CreateQuota
    //

    struct TCreateQuota
        : TTxIndexTabletBase
        , TErrorAware
    {
        const TRequestInfoPtr RequestInfo;
        // 0 in the main tablet: resolved by Name or allocated in ExecuteTx
        const ui32 QuotaId;
        const TString Name;
        const ui64 MaxBytes;
        const ui64 MaxNodes;

        NProto::TQuota Quota;

        TCreateQuota(
                TRequestInfoPtr requestInfo,
                ui32 quotaId,
                TString name,
                ui64 maxBytes,
                ui64 maxNodes)
            : RequestInfo(std::move(requestInfo))
            , QuotaId(quotaId)
            , Name(std::move(name))
            , MaxBytes(maxBytes)
            , MaxNodes(maxNodes)
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            Quota.Clear();
        }
    };

    //
    // UpdateQuota
    //

    struct TUpdateQuota
        : TTxIndexTabletBase
        , TErrorAware
    {
        const TRequestInfoPtr RequestInfo;
        // 0 in the main tablet: resolved by Name in ExecuteTx
        const ui32 QuotaId;
        const TString Name;
        const ui64 MaxBytes;
        const ui64 MaxNodes;

        NProto::TQuota Quota;

        TUpdateQuota(
                TRequestInfoPtr requestInfo,
                ui32 quotaId,
                TString name,
                ui64 maxBytes,
                ui64 maxNodes)
            : RequestInfo(std::move(requestInfo))
            , QuotaId(quotaId)
            , Name(std::move(name))
            , MaxBytes(maxBytes)
            , MaxNodes(maxNodes)
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            Quota.Clear();
        }
    };

    //
    // DeleteQuota
    //

    struct TDeleteQuota
        : TTxIndexTabletBase
        , TErrorAware
    {
        const TRequestInfoPtr RequestInfo;
        // 0 in the main tablet: resolved by Name in ExecuteTx
        const ui32 QuotaId;
        const TString Name;

        // 0 if there was nothing to delete
        ui32 DeletedQuotaId = 0;

        TDeleteQuota(
                TRequestInfoPtr requestInfo,
                ui32 quotaId,
                TString name)
            : RequestInfo(std::move(requestInfo))
            , QuotaId(quotaId)
            , Name(std::move(name))
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            DeletedQuotaId = 0;
        }
    };

    //
    // ResolvePath
    //

    struct TResolvePath
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TResolvePathRequest Request;
        const TString Path;

        ui64 CommitId = InvalidCommitId;

        TResolvePath(
                TRequestInfoPtr requestInfo,
                const NProto::TResolvePathRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , Path(request.GetPath())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
        }
    };

    //
    // CreateNode
    //

    struct TCreateNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 ParentNodeId;
        const ui64 TargetNodeId;
        const TString Name;
        const NProto::TNode OrigAttrs;
        NProto::TNode Attrs;
        const bool BehaveAsShard;
        const TString RequestShardId;
        TString ShardId;
        TString ShardNodeName;
        NProto::TCreateNodeRequest Request;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        ui64 ChildNodeId = InvalidNodeId;
        TMaybe<INodeIndexTabletDatabase::TNode> ChildNode;

        NProto::TOpLogEntry OpLogEntry;

        NProto::TCreateNodeResponse Response;

        TCreateNode(
                TRequestInfoPtr requestInfo,
                NProto::TCreateNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                ui64 parentNodeId,
                ui64 targetNodeId,
                NProto::TNode attrs,
                bool behaveAsShard)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , ParentNodeId(parentNodeId)
            , TargetNodeId(targetNodeId)
            , Name(request.GetName())
            , OrigAttrs(std::move(attrs))
            , Attrs(OrigAttrs)
            , BehaveAsShard(behaveAsShard)
            , RequestShardId(request.GetShardFileSystemId())
            , ShardId(RequestShardId)
            , Request(std::move(request))
        {
        }

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            ChildNodeId = InvalidNodeId;
            ChildNode.Clear();

            OpLogEntry.Clear();

            Response.Clear();

            // The tablet that owns the parent directory recomputes ACL
            // inheritance on retry. The receiving shard keeps the forwarded
            // ACLs.
            if (!BehaveAsShard) {
                Attrs = OrigAttrs;
                Request.ClearParentDefaultAcl();
                Request.ClearChildAccessAcl();
            }

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // UnlinkNode
    //

    struct TUnlinkNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TUnlinkNodeRequest Request;
        const ui64 ParentNodeId;
        const TString Name;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        TMaybe<INodeIndexTabletDatabase::TNode> ChildNode;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> ChildRef;
        ui64 RemovedNodeSize = 0;

        NProto::TOpLogEntry OpLogEntry;

        TUnlinkNode(
                TRequestInfoPtr requestInfo,
                NProto::TUnlinkNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
            , ParentNodeId(Request.GetNodeId())
            , Name(Request.GetName())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            ChildNode.Clear();
            ChildRef.Clear();
            RemovedNodeSize = 0;
            OpLogEntry.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // CompleteUnlinkNode
    //

    struct TCompleteUnlinkNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TUnlinkNodeRequest Request;
        const ui64 ParentNodeId;
        const TString Name;
        ui64 OpLogEntryId;
        NProto::TUnlinkNodeResponse Response;
        const bool IsExplicitRequest;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        TMaybe<INodeIndexTabletDatabase::TNode> ChildNode;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> ChildRef;

        NProto::TOpLogEntry OpLogEntry;

        TCompleteUnlinkNode(
                TRequestInfoPtr requestInfo,
                NProto::TUnlinkNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                ui64 opLogEntryId,
                NProto::TUnlinkNodeResponse response,
                bool isExplicitRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
            , ParentNodeId(Request.GetNodeId())
            , Name(Request.GetName())
            , OpLogEntryId(opLogEntryId)
            , Response(std::move(response))
            , IsExplicitRequest(isExplicitRequest)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            ChildNode.Clear();
            ChildRef.Clear();
            OpLogEntry.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // LinkNodeInShard
    //

    struct TLinkNodeInShard
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TLinkNodeInShardRequest Request;
        NProto::TProfileLogRequestInfo ProfileLogRequest;
        NProtoPrivate::TLinkNodeInShardResponse Response;
        NProtoPrivate::TResponseLogEntry ResponseLogEntry;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TLinkNodeInShard(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TLinkNodeInShardRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
            Response.Clear();
            ResponseLogEntry.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // PrepareUnlinkDirectoryNode
    //

    struct TPrepareUnlinkDirectoryNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TPrepareUnlinkDirectoryNodeInShardRequest Request;
        NProto::TProfileLogRequestInfo ProfileLogRequest;
        NProtoPrivate::TPrepareUnlinkDirectoryNodeInShardResponse Response;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TPrepareUnlinkDirectoryNode(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TPrepareUnlinkDirectoryNodeInShardRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // AbortUnlinkDirectoryNode
    //

    struct TAbortUnlinkDirectoryNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TAbortUnlinkDirectoryNodeInShardRequest Request;
        NProto::TProfileLogRequestInfo ProfileLogRequest;
        NProtoPrivate::TAbortUnlinkDirectoryNodeInShardResponse Response;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TAbortUnlinkDirectoryNode(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TAbortUnlinkDirectoryNodeInShardRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // RenameNode
    //

    struct TRenameNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 ParentNodeId;
        const TString Name;
        const ui64 NewParentNodeId;
        const TString NewName;
        const ui32 Flags;
        const NProto::TRenameNodeRequest Request;
        const NProto::TNodeAttr SourceNodeAttr;
        const NProto::TNodeAttr DestinationNodeAttr;
        const bool IsSecondPass;
        const ui64 AbortUnlinkOpLogEntryId;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        TMaybe<INodeIndexTabletDatabase::TNode> ChildNode;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> ChildRef;

        TMaybe<INodeIndexTabletDatabase::TNode> NewParentNode;
        TMaybe<INodeIndexTabletDatabase::TNode> NewChildNode;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> NewChildRef;

        NProto::TOpLogEntry OpLogEntry;

        NProto::TRenameNodeResponse Response;

        TString ShardIdForUnlink;
        TString ShardNodeNameForUnlink;
        bool SecondPassRequired = false;

        TRenameNode(
                TRequestInfoPtr requestInfo,
                NProto::TRenameNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , ParentNodeId(request.GetNodeId())
            , Name(request.GetName())
            , NewParentNodeId(request.GetNewParentId())
            , NewName(request.GetNewName())
            , Flags(request.GetFlags())
            , Request(std::move(request))
            , IsSecondPass(false)
            , AbortUnlinkOpLogEntryId(0)
        {}

        TRenameNode(
                TRequestInfoPtr requestInfo,
                NProto::TRenameNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                NProto::TNodeAttr sourceNodeAttr,
                NProto::TNodeAttr destinationNodeAttr,
                ui64 abortUnlinkOpLogEntryId)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , ParentNodeId(request.GetNodeId())
            , Name(request.GetName())
            , NewParentNodeId(request.GetNewParentId())
            , NewName(request.GetNewName())
            , Flags(request.GetFlags())
            , Request(std::move(request))
            , SourceNodeAttr(std::move(sourceNodeAttr))
            , DestinationNodeAttr(std::move(destinationNodeAttr))
            , IsSecondPass(true)
            , AbortUnlinkOpLogEntryId(abortUnlinkOpLogEntryId)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            ChildNode.Clear();
            ChildRef.Clear();

            NewParentNode.Clear();
            NewChildNode.Clear();
            NewChildRef.Clear();

            OpLogEntry.Clear();

            Response.Clear();

            ShardIdForUnlink.clear();
            ShardNodeNameForUnlink.clear();

            SecondPassRequired = false;

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // PrepareRenameNodeInSource
    //

    struct TPrepareRenameNodeInSource
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 ParentNodeId;
        const TString Name;
        const NProto::TRenameNodeRequest Request;
        const TString NewParentShardId;
        const bool IsExplicitRequest;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        TMaybe<INodeIndexTabletDatabase::TNode> ChildNode;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> ChildRef;

        NProto::TOpLogEntry OpLogEntry;

        TPrepareRenameNodeInSource(
                TRequestInfoPtr requestInfo,
                NProto::TRenameNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                TString newParentShardId,
                bool isExplicitRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , ParentNodeId(request.GetNodeId())
            , Name(request.GetName())
            , Request(std::move(request))
            , NewParentShardId(std::move(newParentShardId))
            , IsExplicitRequest(isExplicitRequest)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            ChildNode.Clear();
            ChildRef.Clear();

            OpLogEntry.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // RenameNodeInDestination
    //

    struct TRenameNodeInDestination
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 NewParentNodeId;
        const TString NewName;
        const ui32 Flags;
        const NProtoPrivate::TRenameNodeInDestinationRequest Request;
        const NProto::TNodeAttr SourceNodeAttr;
        const NProto::TNodeAttr DestinationNodeAttr;
        const bool IsSecondPass;
        const ui64 AbortUnlinkOpLogEntryId;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> NewParentNode;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> NewChildRef;

        NProto::TOpLogEntry OpLogEntry;
        NProtoPrivate::TResponseLogEntry ResponseLogEntry;
        NProtoPrivate::TRenameNodeInDestinationResponse Response;

        TString ShardIdForUnlink;
        TString ShardNodeNameForUnlink;

        bool SecondPassRequired = false;

        TRenameNodeInDestination(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TRenameNodeInDestinationRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , NewParentNodeId(request.GetNewParentId())
            , NewName(request.GetNewName())
            , Flags(request.GetFlags())
            , Request(std::move(request))
            , IsSecondPass(false)
            , AbortUnlinkOpLogEntryId(0)
        {}

        TRenameNodeInDestination(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TRenameNodeInDestinationRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                NProto::TNodeAttr sourceNodeAttr,
                NProto::TNodeAttr destinationNodeAttr,
                ui64 abortUnlinkOpLogEntryId)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , NewParentNodeId(request.GetNewParentId())
            , NewName(request.GetNewName())
            , Flags(request.GetFlags())
            , Request(std::move(request))
            , SourceNodeAttr(std::move(sourceNodeAttr))
            , DestinationNodeAttr(std::move(destinationNodeAttr))
            , IsSecondPass(true)
            , AbortUnlinkOpLogEntryId(abortUnlinkOpLogEntryId)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;

            NewParentNode.Clear();
            NewChildRef.Clear();

            OpLogEntry.Clear();
            ResponseLogEntry.Clear();

            Response.Clear();

            ShardIdForUnlink.clear();
            ShardNodeNameForUnlink.clear();

            SecondPassRequired = false;

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // CommitRenameNodeInSource
    //

    struct TCommitRenameNodeInSource
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TRenameNodeRequest Request;
        const NProtoPrivate::TRenameNodeInDestinationResponse Response;
        const ui64 OpLogEntryId;
        /* const */ TString ShardFileSystemId;
        const ui64 TabletRequestId;
        const bool IsExplicitRequest;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNodeRef> ChildRef;

        TCommitRenameNodeInSource(
                TRequestInfoPtr requestInfo,
                NProto::TRenameNodeRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                NProtoPrivate::TRenameNodeInDestinationResponse response,
                ui64 opLogEntryId,
                TString shardFileSystemId,
                ui64 tabletRequestId,
                bool isExplicitRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
            , Response(std::move(response))
            , OpLogEntryId(opLogEntryId)
            , ShardFileSystemId(std::move(shardFileSystemId))
            , TabletRequestId(tabletRequestId)
            , IsExplicitRequest(isExplicitRequest)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ChildRef.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // DeleteResponseLogEntries
    //

    struct TDeleteResponseLogEntries: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const TVector<TInternalRequestId> InternalRequestIds;

        explicit TDeleteResponseLogEntries(
                TRequestInfoPtr requestInfo,
                TVector<TInternalRequestId> internalRequestIds)
            : RequestInfo(std::move(requestInfo))
            , InternalRequestIds(std::move(internalRequestIds))
        {}

        void Clear() override
        {
        }
    };

    //
    // DestroyDeferredNodes
    //

    struct TDestroyDeferredNodes
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        // actually unused, needed in tablet_tx.h to avoid sophisticated
        // template tricks
        const TRequestInfoPtr RequestInfo;

        const TVector<ui64> NodeIds;

        TVector<TMaybe<INodeIndexTabletDatabase::TNode>> Nodes;
        ui64 DestroyedNodeCount = 0;
        ui64 CancelledNodeCount = 0;

        explicit TDestroyDeferredNodes(TVector<ui64> nodeIds)
            : NodeIds(std::move(nodeIds))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            Nodes.clear();
            DestroyedNodeCount = 0;
            CancelledNodeCount = 0;
        }
    };

    //
    // GetResponseLogEntry
    //

    struct TGetResponseLogEntry: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 ClientTabletId;
        const ui64 RequestId;
        TMaybe<NProtoPrivate::TResponseLogEntry> Entry;

        explicit TGetResponseLogEntry(
                TRequestInfoPtr requestInfo,
                ui64 clientTabletId,
                ui64 requestId)
            : RequestInfo(std::move(requestInfo))
            , ClientTabletId(clientTabletId)
            , RequestId(requestId)
        {}

        void Clear() override
        {
            Entry.Clear();
        }
    };

    //
    // WriteResponseLogEntry
    //

    struct TWriteResponseLogEntry: TTxIndexTabletBase, TErrorAware
    {
        const TRequestInfoPtr RequestInfo;
        NProtoPrivate::TResponseLogEntry Entry;

        explicit TWriteResponseLogEntry(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TResponseLogEntry entry)
            : RequestInfo(std::move(requestInfo))
            , Entry(std::move(entry))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
        }
    };

    //
    // AccessNode
    //

    struct TAccessNode
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TAccessNodeRequest Request;
        const ui64 NodeId;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TAccessNode(
                TRequestInfoPtr requestInfo,
                const NProto::TAccessNodeRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
        }
    };

    //
    // ReadLink
    //

    struct TReadLink
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TReadLinkRequest Request;
        const ui64 NodeId;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TReadLink(
                TRequestInfoPtr requestInfo,
                const NProto::TReadLinkRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , NodeId(request.GetNodeId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
        }
    };

    //
    // ListNodes
    //

    struct TListNodes
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TListNodesRequest Request;
        const ui64 NodeId;
        const TString Cookie;
        const ui32 MaxBytes;
        const ui32 MaxBytesMultiplier;
        const bool ReplyInternal;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TVector<INodeIndexTabletDatabase::TNodeRef> ChildRefs;
        TVector<INodeIndexTabletDatabase::TNode> ChildNodes;
        TString Next;

        ui32 BytesToPrecharge = 0;
        ui32 PrepareAttempts = 1;

        TListNodes(
                TRequestInfoPtr requestInfo,
                const NProto::TListNodesRequest& request,
                ui32 maxBytes,
                ui32 maxBytesMultiplier,
                bool replyInternal)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
            , Cookie(request.GetCookie())
            , MaxBytes(maxBytes)
            , MaxBytesMultiplier(maxBytesMultiplier)
            , ReplyInternal(replyInternal)
            , BytesToPrecharge(MaxBytes)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
            ChildRefs.clear();
            ChildNodes.clear();
            Next.clear();
        }

        void OnRestart() override
        {
            ++PrepareAttempts;
            BytesToPrecharge = ClampVal(
                2 * BytesToPrecharge,
                MaxBytes,
                MaxBytesMultiplier * MaxBytes);
        }
    };

    //
    // SetNodeAttr
    //

    struct TSetNodeAttr
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TSetNodeAttrRequest Request;
        const ui64 NodeId;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TMaybe<TIndexTabletDatabase::TNodeAttr> AccessAclAttr;
        TMaybe<TNodeXattrAcl> UpdatedAccessAcl;
        bool NodeSizeUpdateStarted = false;

        TSetNodeAttr(
                TRequestInfoPtr requestInfo,
                const NProto::TSetNodeAttrRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
            AccessAclAttr.Clear();
            UpdatedAccessAcl.Clear();
            NodeSizeUpdateStarted = false;
        }
    };

    //
    // GetNodeAttr
    //

    struct TGetNodeAttr
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TGetNodeAttrRequest Request;
        const ui64 NodeId;
        const TString Name;
        TTabletRequestMetrics& RequestMetrics;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        ui64 TargetNodeId = InvalidNodeId;
        TMaybe<INodeIndexTabletDatabase::TNode> TargetNode;
        TString ShardId;
        TString ShardNodeName;

        bool IsNodeRefLocked = false;

        TGetNodeAttr(
                TRequestInfoPtr requestInfo,
                const NProto::TGetNodeAttrRequest& request,
                TTabletRequestMetrics& requestMetrics)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
            , Name(request.GetName())
            , RequestMetrics(requestMetrics)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            TargetNodeId = InvalidNodeId;
            TargetNode.Clear();
            ShardId.clear();
            ShardNodeName.clear();

            IsNodeRefLocked = false;
        }
    };

    //
    // GetNodeAttrBatch
    //

    struct TGetNodeAttrBatch
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TGetNodeAttrBatchRequest Request;

        NProto::TGetNodeAttrBatchResponse Response;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;

        TGetNodeAttrBatch(
                TRequestInfoPtr requestInfo,
                NProto::TGetNodeAttrBatchRequest request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {
            for (ui32 i = 0; i < Request.NamesSize(); ++i) {
                Response.AddResponses();
            }
        }

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            ParentNode.Clear();
            for (auto& response : *Response.MutableResponses()) {
                response.Clear();
            }
        }
    };

    //
    // SetNodeXAttr
    //

    struct TXattrAcl
    {
        enum class EScope
        {
            Absent,
            Default,
            Access
        };

        EScope Scope = EScope::Absent;
        EXattrAclType Type = EXattrAclType::Undefined;
        ui32 Mode = 0;

        bool ShouldDropAcl() const
        {
            return (Scope == EScope::Default &&
                    Type == EXattrAclType::HeaderOnly) ||
                   (Scope == EScope::Access && Type != EXattrAclType::Extended);
        }

        bool IsToSetMode() const
        {
            return Scope == EScope::Access && Type != EXattrAclType::HeaderOnly;
        }
    };

    struct TSetNodeXAttr
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TSetNodeXAttrRequest Request;
        const ui64 NodeId;
        const TString Name;
        const TXattrAcl Acl;

        ui64 Version = 0;
        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TMaybe<TIndexTabletDatabase::TNodeAttr> Attr;

        TSetNodeXAttr(
                TRequestInfoPtr requestInfo,
                const NProto::TSetNodeXAttrRequest& request,
                TXattrAcl acl)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
            , Name(request.GetName())
            , Acl(std::move(acl))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            Version = 0;
            CommitId = InvalidCommitId;
            Node.Clear();
            Attr.Clear();
        }
    };

    //
    // GetNodeXAttr
    //

    struct TGetNodeXAttr
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TGetNodeXAttrRequest Request;
        const ui64 NodeId;
        const TString Name;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TMaybe<TIndexTabletDatabase::TNodeAttr> Attr;

        TGetNodeXAttr(
                TRequestInfoPtr requestInfo,
                const NProto::TGetNodeXAttrRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
            , Name(request.GetName())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
            Attr.Clear();
        }
    };

    //
    // ListNodeXAttr
    //

    struct TListNodeXAttr
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TListNodeXAttrRequest Request;
        const ui64 NodeId;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TVector<TIndexTabletDatabase::TNodeAttr> Attrs;

        TListNodeXAttr(
                TRequestInfoPtr requestInfo,
                const NProto::TListNodeXAttrRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
            Attrs.clear();
        }
    };

    //
    // RemoveNodeXAttr
    //

    struct TRemoveNodeXAttr
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TRemoveNodeXAttrRequest Request;
        const ui64 NodeId;
        const TString Name;

        ui64 CommitId = InvalidCommitId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TMaybe<TIndexTabletDatabase::TNodeAttr> Attr;

        TRemoveNodeXAttr(
                TRequestInfoPtr requestInfo,
                const NProto::TRemoveNodeXAttrRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
            , Name(request.GetName())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Node.Clear();
            Attr.Clear();
        }
    };

    //
    // SetHasXAttrs
    //

    struct TSetHasXAttrs
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TSetHasXAttrsRequest Request;
        // This flag is set only if the HasXAttrs flag is changed
        bool IsToBeChanged = false;

        TSetHasXAttrs(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TSetHasXAttrsRequest request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            IsToBeChanged = false;
        }
    };

    //
    // CreateHandle
    //

    struct TCreateHandle
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 NodeId;
        const TString Name;
        const ui32 Flags;
        ui32 Mode;
        const ui32 Uid;
        ui32 Gid;
        ui32 QuotaId = 0;
        const TString RequestShardId;
        NProto::TCreateHandleRequest Request;

        ui64 ReadCommitId = InvalidCommitId;
        ui64 WriteCommitId = InvalidCommitId;
        ui64 TargetNodeId = InvalidNodeId;
        TString ShardId;
        TString ShardNodeName;
        bool IsNewShardNode = false;
        const bool IsNodeRefLocked;
        TMaybe<INodeIndexTabletDatabase::TNode> TargetNode;
        TMaybe<INodeIndexTabletDatabase::TNode> ParentNode;
        TString ParentDefaultAcl;
        TString ChildAccessAcl;
        TVector<ui64> UpdatedNodes;

        NProto::TOpLogEntry OpLogEntry;

        NProto::TCreateHandleResponse Response;
        ui64 AsyncHandle = 0;
        bool Completed = false;

        TCreateHandle(
                TRequestInfoPtr requestInfo,
                NProto::TCreateHandleRequest request,
                NProto::TProfileLogRequestInfo profileLogRequest,
                bool isNodeRefLocked)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , NodeId(request.GetNodeId())
            , Name(request.GetName())
            , Flags(request.GetFlags())
            , Mode(request.GetMode())
            , Uid(request.GetUid())
            , Gid(request.GetGid())
            , RequestShardId(request.GetShardFileSystemId())
            , Request(std::move(request))
            , IsNodeRefLocked(isNodeRefLocked)
        {
        }

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            ReadCommitId = InvalidCommitId;
            WriteCommitId = InvalidCommitId;
            Mode = Request.GetMode();
            TargetNodeId = InvalidNodeId;
            ShardId.clear();
            ShardNodeName.clear();
            IsNewShardNode = false;
            TargetNode.Clear();
            ParentNode.Clear();
            ParentDefaultAcl.clear();
            ChildAccessAcl.clear();
            UpdatedNodes.clear();
            QuotaId = 0;

            OpLogEntry.Clear();

            Response.Clear();
            AsyncHandle = 0;
            Completed = false;

            // deliberately not calling TProfileAware::Clear()
        }
    };

    struct TConfirmCreateHandle
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TConfirmCreateHandleRequest Request;
        const ui64 NodeId;
        const ui64 Handle;
        const ui32 Flags;
        const ui64 CreateRequestId;

        ui64 ReadCommitId = InvalidCommitId;
        TMaybe<IIndexTabletDatabase::TNode> Node;
        bool CreateHandleCommitStarted = false;

        TConfirmCreateHandle(
                TRequestInfoPtr requestInfo,
                NProto::TConfirmCreateHandleRequest request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
            , NodeId(Request.GetNodeId())
            , Handle(Request.GetHandle())
            , Flags(Request.GetFlags())
            , CreateRequestId(Request.GetOriginalRequestId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            ReadCommitId = InvalidCommitId;
            Node.Clear();
            CreateHandleCommitStarted = false;
        }
    };

    //
    // DestroyHandle
    //

    struct TDestroyHandle
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TDestroyHandleRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        bool Completed = false;

        TDestroyHandle(
                TRequestInfoPtr requestInfo,
                const NProto::TDestroyHandleRequest& request,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Request(request)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            Node.Clear();
            Completed = false;

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // AcquireLock
    //

    struct TAcquireLock
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TAcquireLockRequest Request;

        TAcquireLock(
                TRequestInfoPtr requestInfo,
                const NProto::TAcquireLockRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
        }
    };

    //
    // ReleaseLock
    //

    struct TReleaseLock
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TReleaseLockRequest Request;

        std::optional<NProto::ELockOrigin> IncompatibleLockOrigin;

        TReleaseLock(
                TRequestInfoPtr requestInfo,
                const NProto::TReleaseLockRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            IncompatibleLockOrigin.reset();
        }
    };

    //
    // TestLock
    //

    struct TTestLock
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TTestLockRequest Request;

        std::optional<TLockIncompatibleInfo> Incompatible;

        TTestLock(
                TRequestInfoPtr requestInfo,
                const NProto::TTestLockRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Request(request)
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            Incompatible.reset();
        }
    };

    //
    // ReadData
    //

    struct TReadData
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 Handle;
        const TByteRange OriginByteRange;
        const TByteRange AlignedByteRange;
        /*const*/ IBlockBufferPtr Buffer;
        const bool DescribeOnly;
        // Used when we want to read data from a specific node, not the node
        // inferred from the handle.
        const ui64 ExplicitNodeId = InvalidNodeId;

        ui64 CommitId = InvalidCommitId;
        ui64 NodeId = InvalidNodeId;
        TMaybe<TByteRange> ReadAheadRange;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        TVector<TBlockDataRef> Blocks;
        TVector<TBlockBytes> Bytes;
        TBlobCompressionInfoMap CompressionInfos;

        // NOTE: should persist state across tx restarts
        TSet<ui32> MixedBlocksRanges;

        template <typename TReadRequest>
        TReadData(
                TRequestInfoPtr requestInfo,
                const TReadRequest& request,
                TByteRange originByteRange,
                TByteRange alignedByteRange,
                IBlockBufferPtr buffer,
                bool describeOnly,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Handle(request.GetHandle())
            , OriginByteRange(originByteRange)
            , AlignedByteRange(alignedByteRange)
            , Buffer(std::move(buffer))
            , DescribeOnly(describeOnly)
            , ExplicitNodeId(request.GetNodeId())
            , Blocks(AlignedByteRange.BlockCount())
            , Bytes(AlignedByteRange.BlockCount())
        {
            Y_DEBUG_ABORT_UNLESS(AlignedByteRange.IsAligned());
        }

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            NodeId = InvalidNodeId;
            ReadAheadRange.Clear();
            Node.Clear();

            std::fill(Blocks.begin(), Blocks.end(), TBlockDataRef());
            std::fill(Bytes.begin(), Bytes.end(), TBlockBytes());
            CompressionInfos.clear();

            // deliberately not calling TProfileAware::Clear()
        }

        const TByteRange& ActualRange() const
        {
            return ReadAheadRange.GetOrElse(AlignedByteRange);
        }
    };

    //
    // WriteData
    //

    struct TWriteData
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui32 WriteBlobThreshold;
        const ui64 Handle;
        const TByteRange ByteRange;
        /*const*/ IConstBlockBufferPtr Buffer;
        // Used when we want to write data to a specific node, not the node
        // inferred from the handle.
        const ui64 ExplicitNodeId = InvalidNodeId;

        ui64 CommitId = InvalidCommitId;
        ui64 NodeId = InvalidNodeId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;
        bool NodeSizeUpdateStarted = false;

        TWriteData(
                TRequestInfoPtr requestInfo,
                const ui32 writeBlobThreshold,
                const NProto::TWriteDataRequest& request,
                TByteRange byteRange,
                IConstBlockBufferPtr buffer,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , WriteBlobThreshold(writeBlobThreshold)
            , Handle(request.GetHandle())
            , ByteRange(byteRange)
            , Buffer(std::move(buffer))
            , ExplicitNodeId(request.GetNodeId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            NodeId = InvalidNodeId;
            Node.Clear();
            NodeSizeUpdateStarted = false;

            // deliberately not calling TProfileAware::Clear()
        }

        bool ShouldWriteBlob() const
        {
            // skip fresh completely for large aligned writes
            return ByteRange.IsAligned()
                && ByteRange.Length >= WriteBlobThreshold;
        }
    };

    //
    // AddDataBase - common fields for AddData validation
    //

    struct TAddDataBase
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 Handle;
        const TByteRange ByteRange;
        // Used when we want to access a specific node, not the node
        // inferred from the handle.
        const ui64 ExplicitNodeId = InvalidNodeId;

        ui64 NodeId = InvalidNodeId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        template <typename TRequest>
        TAddDataBase(
                TRequestInfoPtr requestInfo,
                const TRequest& request,
                TByteRange byteRange,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TSessionAware(request)
            , TProfileAware(std::move(profileLogRequest))
            , RequestInfo(std::move(requestInfo))
            , Handle(request.GetHandle())
            , ByteRange(byteRange)
            , ExplicitNodeId(request.GetNodeId())
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            NodeId = InvalidNodeId;
            Node.Clear();

            // deliberately not calling TProfileAware::Clear()
        }
    };

    //
    // AddData
    //

    struct TAddData
        : TAddDataBase
    {
        TVector<NKikimr::TLogoBlobID> BlobIds;
        TVector<TBlockBytesMeta> UnalignedDataParts;
        ui64 CommitId;

        TAddData(
                TRequestInfoPtr requestInfo,
                const NProtoPrivate::TAddDataRequest& request,
                TByteRange byteRange,
                TVector<NKikimr::TLogoBlobID> blobIds,
                TVector<TBlockBytesMeta> unalignedDataParts,
                ui64 commitId,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TAddDataBase(
                  std::move(requestInfo),
                  request,
                  byteRange,
                  std::move(profileLogRequest))
            , BlobIds(std::move(blobIds))
            , UnalignedDataParts(std::move(unalignedDataParts))
            , CommitId(commitId)
        {}
    };

    //
    // AddDataUnconfirmed
    //

    struct TAddDataUnconfirmed
        : TAddDataBase
    {
        const ui64 CommitId;

        // Set in PrepareTx when the request is rejected because the commitId
        // is already in DeletionQueue. In that case DeleteUnconfirmedData
        // owns the collect barrier and CompleteTx must not release it, even
        // if the commitId is gone from DeletionQueue by then.
        bool RejectedByDeletion = false;

        TAddDataUnconfirmed(
                TRequestInfoPtr requestInfo,
                const NProtoPrivate::TGenerateBlobIdsRequest& request,
                ui64 commitId,
                TByteRange byteRange,
                NProto::TProfileLogRequestInfo profileLogRequest)
            : TAddDataBase(
                  std::move(requestInfo),
                  request,
                  byteRange,
                  std::move(profileLogRequest))
            , CommitId(commitId)
        {}
    };

    //
    // DeleteUnconfirmedData
    //

    struct TDeleteUnconfirmedData
        : TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        TVector<ui64> CommitIds;

        TDeleteUnconfirmedData(
                TRequestInfoPtr requestInfo,
                TVector<ui64> commitIds)
            : RequestInfo(std::move(requestInfo))
            , CommitIds(std::move(commitIds))
        {}

        void Clear() override
        {}
    };

    //
    // AllocateData
    //

    struct TAllocateData
        : TTxIndexTabletBase
        , TErrorAware
        , TSessionAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 Handle;
        const ui64 Offset;
        const ui64 Length;
        const ui32 Flags;

        ui64 CommitId = InvalidCommitId;
        ui64 NodeId = InvalidNodeId;
        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TAllocateData(
                TRequestInfoPtr requestInfo,
                const NProto::TAllocateDataRequest& request)
            : TSessionAware(request)
            , RequestInfo(std::move(requestInfo))
            , Handle(request.GetHandle())
            , Offset(request.GetOffset())
            , Length(request.GetLength())
            , Flags(request.GetFlags())
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            NodeId = InvalidNodeId;
            Node.Clear();
        }
    };

    //
    // AddBlob
    //

    struct TAddBlob
        : TTxIndexTabletBase
        , TErrorAware
        , TProfileAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const EAddBlobMode Mode;
        /*const*/ TVector<TMixedBlobMeta> SrcBlobs;
        /*const*/ TVector<TBlock> SrcBlocks;
        /*const*/ TVector<TMixedBlobMeta> MixedBlobs;
        /*const*/ TVector<TMergedBlobMeta> MergedBlobs;
        const TVector<TWriteRange> WriteRanges;
        const TVector<TBlockBytesMeta> UnalignedDataParts;

        ui64 CommitId = InvalidCommitId;
        // Original commitId from GenerateBlobIds, used to clean up
        // ConfirmedData entries after successful indexing
        ui64 ConfirmedDataRefCommitId = InvalidCommitId;
        TNodeSet Nodes;
        TVector<ui64> StartedNodeSizeUpdates;

        TAddBlob(
                TRequestInfoPtr requestInfo,
                EAddBlobMode mode,
                TVector<TMixedBlobMeta> srcBlobs,
                TVector<TBlock> srcBlocks,
                TVector<TMixedBlobMeta> mixedBlobs,
                TVector<TMergedBlobMeta> mergedBlobs,
                TVector<TWriteRange> writeRanges,
                TVector<TBlockBytesMeta> unalignedDataParts,
                ui64 confirmedDataRefCommitId = InvalidCommitId)
            : TProfileAware(EFileStoreSystemRequest::AddBlob)
            , RequestInfo(std::move(requestInfo))
            , Mode(mode)
            , SrcBlobs(std::move(srcBlobs))
            , SrcBlocks(std::move(srcBlocks))
            , MixedBlobs(std::move(mixedBlobs))
            , MergedBlobs(std::move(mergedBlobs))
            , WriteRanges(std::move(writeRanges))
            , UnalignedDataParts(std::move(unalignedDataParts))
            , ConfirmedDataRefCommitId(confirmedDataRefCommitId)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TProfileAware::Clear();
            TIndexStateNodeUpdates::Clear();

            CommitId = InvalidCommitId;
            Nodes.clear();
            StartedNodeSizeUpdates.clear();
        }
    };

    //
    // FlushBytes
    //

    struct TFlushBytes
        : TTxIndexTabletBase
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 ReadCommitId;
        const ui64 ChunkId;
        const TVector<TBytes> Bytes;

        ui64 CommitId = InvalidCommitId;

        // NOTE: should persist state across tx restarts
        TSet<ui32> MixedBlocksRanges;

        TFlushBytes(
                TRequestInfoPtr requestInfo,
                ui64 readCommitId,
                ui64 chunkId,
                TVector<TBytes> bytes)
            : TProfileAware(EFileStoreSystemRequest::FlushBytes)
            , RequestInfo(std::move(requestInfo))
            , ReadCommitId(readCommitId)
            , ChunkId(chunkId)
            , Bytes(std::move(bytes))
        {}

        void Clear() override
        {
            TProfileAware::Clear();

            CommitId = InvalidCommitId;
        }
    };

    //
    // TrimBytes
    //

    struct TTrimBytes
        : TTxIndexTabletBase
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 ChunkId;
        ui64 TrimmedBytes = 0;
        bool TrimmedAll = false;

        TTrimBytes(TRequestInfoPtr requestInfo, ui64 chunkId)
            : TProfileAware(EFileStoreSystemRequest::TrimBytes)
            , RequestInfo(std::move(requestInfo))
            , ChunkId(chunkId)
        {}

        void Clear() override
        {
            TProfileAware::Clear();

            TrimmedBytes = 0;
            TrimmedAll = false;
        }
    };

    //
    // Compaction
    //

    struct TCompaction
        : TTxIndexTabletBase
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui32 RangeId;
        const bool FilterNodes;
        const bool Forced;

        // should persist across tx restarts
        bool RangeLoaded = false;

        TSet<ui64> Nodes;
        TVector<TMixedBlobMeta> CompactionBlobs;
        ui64 CommitId = InvalidCommitId;
        bool SkipRangeRewrite = false;

        TCompaction(
                TRequestInfoPtr requestInfo,
                ui32 rangeId,
                bool filterNodes,
                bool forced)
            : TProfileAware(EFileStoreSystemRequest::Compaction)
            , RequestInfo(std::move(requestInfo))
            , RangeId(rangeId)
            , FilterNodes(filterNodes)
            , Forced(forced)
        {}

        void Clear() override
        {
            TProfileAware::Clear();

            Nodes.clear();
            CompactionBlobs.clear();
            CommitId = InvalidCommitId;
            SkipRangeRewrite = false;
        }
    };

    //
    // Cleanup
    //

    struct TCleanup
        : TTxIndexTabletBase
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui32 RangeId;
        const ui64 CollectBarrier;

        ui64 CommitId = InvalidCommitId;
        ui32 ProcessedDeletionMarkerCount = 0;

        TCleanup(TRequestInfoPtr requestInfo, ui32 rangeId, ui64 collectBarrier)
            : TProfileAware(EFileStoreSystemRequest::Cleanup)
            , RequestInfo(std::move(requestInfo))
            , RangeId(rangeId)
            , CollectBarrier(collectBarrier)
        {}

        void Clear() override
        {
            TProfileAware::Clear();

            CommitId = InvalidCommitId;
            ProcessedDeletionMarkerCount = 0;
        }
    };

    //
    // DeleteZeroCompactionRanges
    //

    struct TDeleteZeroCompactionRanges: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const ui32 StartIndex;

        TDeleteZeroCompactionRanges(
                TRequestInfoPtr requestInfo,
                ui32 startIndex)
            : RequestInfo(std::move(requestInfo))
            , StartIndex(startIndex)
        {}

        void Clear() override
        {
        }
    };

    //
    // WriteCompactionMap
    //

    struct TWriteCompactionMap: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const TVector<NProtoPrivate::TCompactionRangeStats> Ranges;

        TWriteCompactionMap(
                TRequestInfoPtr requestInfo,
                TVector<NProtoPrivate::TCompactionRangeStats> ranges)
            : RequestInfo(std::move(requestInfo))
            , Ranges(std::move(ranges))
        {}

        void Clear() override
        {
        }
    };

    //
    // DeleteGarbage
    //

    struct TDeleteGarbage
        : TTxIndexTabletBase
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 CollectCommitId;

        TVector<TPartialBlobId> NewBlobs;
        TVector<TPartialBlobId> GarbageBlobs;
        TVector<TPartialBlobId> RemainingNewBlobs;
        TVector<TPartialBlobId> RemainingGarbageBlobs;

        TDeleteGarbage(
                TRequestInfoPtr requestInfo,
                ui64 collectCommitId,
                TVector<TPartialBlobId> newBlobs,
                TVector<TPartialBlobId> garbageBlobs)
            : TProfileAware(EFileStoreSystemRequest::DeleteGarbage)
            , RequestInfo(std::move(requestInfo))
            , CollectCommitId(collectCommitId)
            , NewBlobs(std::move(newBlobs))
            , GarbageBlobs(std::move(garbageBlobs))
        {}

        void Clear() override
        {
            TProfileAware::Clear();
        }
    };

    //
    // ZeroRange
    //

    struct TZeroRange
        : TTxIndexTabletBase
        , TErrorAware
        , TProfileAware
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 NodeId;
        const TByteRange Range;

        ui64 CommitId = InvalidCommitId;

        TZeroRange(
                TRequestInfoPtr requestInfo,
                ui64 nodeId,
                TByteRange range)
            : TProfileAware(EFileStoreSystemRequest::ZeroRange)
            , RequestInfo(std::move(requestInfo))
            , NodeId(nodeId)
            , Range(range)
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TProfileAware::Clear();
        }
    };

    //
    // FilterAliveNodes
    //

    struct TFilterAliveNodes: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const TStackVec<ui64, 16> Nodes;

        ui64 CommitId = InvalidCommitId;
        TSet<ui64> AliveNodes;

        TFilterAliveNodes(
                TRequestInfoPtr requestInfo,
                TStackVec<ui64, 16> nodes)
            : RequestInfo(std::move(requestInfo))
            , Nodes(std::move(nodes))
        {}

        void Clear() override
        {
            CommitId = InvalidCommitId;
            AliveNodes.clear();
        }
    };

    //
    // DumpCompactionRange
    //

    struct TDumpCompactionRange: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;

        const ui32 RangeId = 0;
        TVector<TMixedBlobMeta> Blobs;

        TDumpCompactionRange(
                TRequestInfoPtr requestInfo,
                ui32 rangeId)
            : RequestInfo(std::move(requestInfo))
            , RangeId(rangeId)
        {}

        void Clear() override
        {
            Blobs.clear();
        }
    };

    //
    // ExecuteQuery
    //

    struct TExecuteQuery: TTxIndexTabletBase, TErrorAware
    {
        const TRequestInfoPtr RequestInfo;
        const NQuery::TBoundSelect Query;
        NQuery::TQueryResult Result;

        TExecuteQuery(TRequestInfoPtr requestInfo, NQuery::TBoundSelect query)
            : RequestInfo(std::move(requestInfo))
            , Query(std::move(query))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
        }
    };

    //
    // ChangeStorageConfig
    //

    struct TChangeStorageConfig: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const NProto::TStorageConfig StorageConfigNew;
        const bool MergeWithStorageConfigFromTabletDB;

        TMaybe<NProto::TStorageConfig> StorageConfigFromDB;
        NProto::TStorageConfig ResultStorageConfig;

        TChangeStorageConfig(
                TRequestInfoPtr requestInfo,
                NProto::TStorageConfig storageConfig,
                bool mergeWithStorageConfigFromTabletDB)
            : RequestInfo(std::move(requestInfo))
            , StorageConfigNew(std::move(storageConfig))
            , MergeWithStorageConfigFromTabletDB(
                mergeWithStorageConfigFromTabletDB)
        {}

        void Clear() override
        {
            StorageConfigFromDB.Clear();
            ResultStorageConfig.Clear();
        }
    };

    //
    // DeleteOpLogEntry
    //

    struct TDeleteOpLogEntry: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 EntryId;

        explicit TDeleteOpLogEntry(
                TRequestInfoPtr requestInfo,
                ui64 entryId)
            : RequestInfo(std::move(requestInfo))
            , EntryId(entryId)
        {}

        void Clear() override
        {
        }
    };

    //
    // GetOpLogEntry
    //

    struct TGetOpLogEntry: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 EntryId;
        TMaybe<NProto::TOpLogEntry> Entry;

        TGetOpLogEntry(TRequestInfoPtr requestInfo, ui64 entryId)
            : RequestInfo(std::move(requestInfo))
            , EntryId(entryId)
        {}

        void Clear() override
        {
            Entry.Clear();
        }
    };

    //
    // ListOpLogEntries
    //

    struct TListOpLogEntries: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        TVector<NProto::TOpLogEntry> Entries;

        explicit TListOpLogEntries(TRequestInfoPtr requestInfo)
            : RequestInfo(std::move(requestInfo))
        {}

        void Clear() override
        {
            Entries.clear();
        }
    };

    //
    // WriteOpLogEntry
    //

    struct TWriteOpLogEntry: TTxIndexTabletBase, TErrorAware
    {
        const TRequestInfoPtr RequestInfo;
        NProto::TOpLogEntry Entry;

        explicit TWriteOpLogEntry(
                TRequestInfoPtr requestInfo,
                NProto::TOpLogEntry entry)
            : RequestInfo(std::move(requestInfo))
            , Entry(std::move(entry))
        {}

        void Clear() override
        {
            TErrorAware::Clear();

            Entry.ClearEntryId();
        }
    };

    //
    // CommitNodeCreationInShard
    //

    struct TCommitNodeCreationInShard: TTxIndexTabletBase
    {
        // actually unused, needed in tablet_tx.h to avoid sophisticated
        // template tricks
        const TRequestInfoPtr RequestInfo;
        const TString SessionId;
        const ui64 RequestId;
        NProto::TCreateNodeResponse Response;
        const ui64 EntryId;

        TCommitNodeCreationInShard(
                TString sessionId,
                ui64 requestId,
                NProto::TCreateNodeResponse response,
                ui64 entryId)
            : SessionId(std::move(sessionId))
            , RequestId(requestId)
            , Response(std::move(response))
            , EntryId(entryId)
        {}

        void Clear() override
        {
        }
    };

    //
    // UnsafeNodeOps / UnsafeNodeRefOps
    //

    struct TUnsafeCreateNode
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeCreateNodeRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TUnsafeCreateNode(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeCreateNodeRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();
            Node.Clear();
        }
    };

    struct TUnsafeDeleteNode
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeDeleteNodeRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TUnsafeDeleteNode(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeDeleteNodeRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            Node.Clear();
        }
    };

    struct TUnsafeUpdateNode
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeUpdateNodeRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TUnsafeUpdateNode(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeUpdateNodeRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();
            Node.Clear();
        }
    };

    struct TUnsafeGetNode
        : TTxIndexTabletBase
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeGetNodeRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNode> Node;

        TUnsafeGetNode(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeGetNodeRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TIndexStateNodeUpdates::Clear();
            Node.Clear();
        }
    };

    struct TUnsafeCreateNodeRef
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeCreateNodeRefRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNodeRef> NodeRef;

        TUnsafeCreateNodeRef(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeCreateNodeRefRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            NodeRef.Clear();
        }
    };

    struct TUnsafeDeleteNodeRef
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeDeleteNodeRefRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNodeRef> NodeRef;

        TUnsafeDeleteNodeRef(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeDeleteNodeRefRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            NodeRef.Clear();
        }
    };

    struct TUnsafeUpdateNodeRef
        : TTxIndexTabletBase
        , TErrorAware
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeUpdateNodeRefRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNodeRef> NodeRef;

        TUnsafeUpdateNodeRef(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeUpdateNodeRefRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TErrorAware::Clear();
            TIndexStateNodeUpdates::Clear();

            NodeRef.Clear();
        }
    };

    struct TUnsafeGetNodeRef
        : TTxIndexTabletBase
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeGetNodeRefRequest Request;

        TMaybe<INodeIndexTabletDatabase::TNodeRef> NodeRef;

        TUnsafeGetNodeRef(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeGetNodeRefRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {
            TIndexStateNodeUpdates::Clear();
            NodeRef.Clear();
        }
    };

    struct TUnsafeCreateHandle: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeCreateHandleRequest Request;
        NProtoPrivate::TUnsafeCreateHandleResponse Response;

        NProto::TError Error;

        TUnsafeCreateHandle(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeCreateHandleRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {}
    };

    struct TUnsafeChangeTabletState: TTxIndexTabletBase
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TUnsafeChangeTabletStateRequest Request;
        NProtoPrivate::TUnsafeChangeTabletStateResponse Response;

        NProto::TError Error;

        TUnsafeChangeTabletState(
                TRequestInfoPtr requestInfo,
                NProtoPrivate::TUnsafeChangeTabletStateRequest request)
            : RequestInfo(std::move(requestInfo))
            , Request(std::move(request))
        {}

        void Clear() override
        {}
    };

    // The whole point of these transactions is to observe some data in NodeRefs
    // and Nodes tables and populate the contents of TIndexStateNodeUpdates with
    // it

    //
    // LoadNodeRefs
    //
    struct TLoadNodeRefs
        : TTxIndexTabletBase
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;

        const ui64 NodeId;
        const TString Cookie;
        const ui64 MaxNodeRefs;
        const TDuration SchedulePeriod;
        const ui64 RowsToPrecharge;

        ui64 NextNodeId = 0;
        TString NextCookie;
        ui64 LoadedNodeRefs = 0;

        ui32 PrepareAttempts = 1;

        TLoadNodeRefs(
                TRequestInfoPtr requestInfo,
                ui64 nodeId,
                TString cookie,
                ui64 maxNodeRefs,
                TDuration schedulePeriod)
            : RequestInfo(std::move(requestInfo))
            , NodeId(nodeId)
            , Cookie(std::move(cookie))
            , MaxNodeRefs(maxNodeRefs)
            , SchedulePeriod(schedulePeriod)
            // one extra row is read to calculate the next cursor
            , RowsToPrecharge(MaxNodeRefs + 1)
        {}

        void Clear() override
        {
            TIndexStateNodeUpdates::Clear();

            NextNodeId = 0;
            NextCookie.clear();
            LoadedNodeRefs = 0;
        }

        void OnRestart() override
        {
            ++PrepareAttempts;
        }
    };

    //
    // LoadNodes
    //

    struct TLoadNodes
        : TTxIndexTabletBase
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const ui64 NodeId;
        const ui64 MaxNodes;
        const TDuration SchedulePeriod;

        ui64 NextNodeId = 0;

        TLoadNodes(
                TRequestInfoPtr requestInfo,
                ui64 nodeId,
                ui64 maxNodes,
                TDuration schedulePeriod)
            : RequestInfo(std::move(requestInfo))
            , NodeId(nodeId)
            , MaxNodes(maxNodes)
            , SchedulePeriod(schedulePeriod)
        {}

        void Clear() override
        {
            TIndexStateNodeUpdates::Clear();
            NextNodeId = 0;
        }
    };

    //
    // ReadNodeRefs
    //

    struct TReadNodeRefs
        : TTxIndexTabletBase
        , TIndexStateNodeUpdates
    {
        const TRequestInfoPtr RequestInfo;
        const NProtoPrivate::TReadNodeRefsRequest Request;
        const ui64 NodeId;
        const TString Cookie;
        const ui64 Limit;
        const ui64 RowsToPrecharge;

        TVector<INodeIndexTabletDatabase::TNodeRef> Refs;
        ui64 NextNodeId = 0;
        TString NextCookie;

        ui32 PrepareAttempts = 1;

        TReadNodeRefs(
                TRequestInfoPtr requestInfo,
                const NProtoPrivate::TReadNodeRefsRequest& request)
            : RequestInfo(std::move(requestInfo))
            , Request(request)
            , NodeId(request.GetNodeId())
            , Cookie(request.GetCookie())
            , Limit(request.GetLimit())
            // one extra row is read to calculate the next cursor
            , RowsToPrecharge(Limit + 1)
        {}

        void Clear() override
        {
            TIndexStateNodeUpdates::Clear();
            Refs.clear();
            NextNodeId = 0;
            NextCookie.clear();
        }

        void OnRestart() override
        {
            ++PrepareAttempts;
        }
   };
};

}   // namespace NCloud::NFileStore::NStorage
