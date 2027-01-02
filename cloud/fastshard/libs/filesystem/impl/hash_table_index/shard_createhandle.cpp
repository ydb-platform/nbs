#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TCreateHandleResponse
THashTableIndexShardImpl::CreateHandle(
    NFileStore::NProto::TCreateHandleRequest request)
{
    NFileStore::NProto::TCreateHandleResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (request.GetNodeId() != NFileSystem::RootNodeId &&
        !request.GetName().empty())
    {
        *response.MutableError() =
            NFileSystem::ErrorInvalidParent(request.GetNodeId());
        return response;
    }

    const ui32 flags = request.GetFlags();
    const auto createFlag = NFileStore::NProto::TCreateHandleRequest::E_CREATE;
    const auto exclFlag = NFileStore::NProto::TCreateHandleRequest::E_EXCLUSIVE;
    const auto writeFlag = NFileStore::NProto::TCreateHandleRequest::E_WRITE;
    const auto truncateFlag =
        NFileStore::NProto::TCreateHandleRequest::E_TRUNCATE;

    if (HasProtoFlag(flags, truncateFlag) && !HasProtoFlag(flags, writeFlag)) {
        *response.MutableError() = NFileSystem::ErrorInvalidArgument(
            TStringBuilder()
            << "truncate without write access, node " << request.GetNodeId()
            << ", name " << request.GetName().Quote() << ", flags " << flags);
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Name = request.GetName();
    lc.NodeId = request.GetNodeId();

    std::unique_lock l(Mutex);

    //
    // wcg should be initialized after the lock because it's important to
    // destroy it before the lock is released in case of pre-commit errors
    //

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    TSessionTableSlot session;
    {
        auto error = EnsureSession(
            lc,
            "CreateHandle",
            request.GetHeaders(),
            writeContext,
            &session);
        if (HasError(error)) {
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    if (ReplayCreateHandle(lc, request, session, writeContext, &response)) {
        return response;
    }

    ui64 nodeId = request.GetNodeId();
    NFileStore::NProto::TNodeAttr attr;
    bool nodeCreated = false;
    if (request.GetName().empty()) {
        auto error = Nodes.GetNodeForUpdate(nodeId, writeContext, &attr);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateHandle::Nodes.GetNodeForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
        }
    } else {
        auto error = Names.GetForUpdate(
            request.GetName(),
            writeContext,
            &nodeId);
        if (error.GetCode() == E_FS_NOENT) {
            if (HasProtoFlag(flags, createFlag)) {
                auto error = CreateNodeImpl(
                    lc,
                    request.GetName(),
                    request.GetMode(),
                    request.GetUid(),
                    request.GetGid(),
                    writeContext,
                    &attr);
                if (HasError(error)) {
                    SILK_LOG(
                        LogLevel(error),
                        "[%s] CreateHandle::CreateNodeImpl error=%s",
                        lc.Describe().c_str(),
                        FormatError(error).c_str());
                    *response.MutableError() = std::move(error);
                }

                nodeId = attr.GetId();
                nodeCreated = true;
            } else {
                *response.MutableError() = NFileSystem::ErrorInvalidTarget(
                    request.GetNodeId(),
                    request.GetName());
            }
        } else if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateHandle::Names.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
        } else if (
            HasProtoFlag(flags, createFlag) && HasProtoFlag(flags, exclFlag))
        {
            *response.MutableError() =
                NFileSystem::ErrorAlreadyExists(request.GetName());
        } else {
            lc.NodeId = nodeId;
            auto error =
                Nodes.GetNodeForUpdate(nodeId, writeContext, &attr);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] CreateHandle::Nodes.GetNodeForUpdate error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                *response.MutableError() = std::move(error);
            }
        }
    }

    if (HasError(response.GetError())) {
        SILK_LOG(
            LogLevel(response.GetError()),
            "[%s] CreateHandle error=%s",
            lc.Describe().c_str(),
            FormatError(response.GetError()).c_str());
        return response;
    }

    bool truncateDone = true;
    if (HasProtoFlag(flags, truncateFlag) && !nodeCreated) {
        //
        // mtime and ctime are updated even if the node is already empty.
        //

        NFileStore::NProto::TSetNodeAttrRequest::TUpdate update;
        update.SetSize(0);
        auto error = UpdateNodeAttr(
            lc,
            nodeId,
            ProtoFlag(NFileStore::NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE),
            update,
            writeContext,
            &attr,
            &truncateDone);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateHandle::UpdateNodeAttr error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    ui64 handle = 0;
    auto error = SuperBlock.AllocateHandleId(writeContext, &handle);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateHandle::SuperBlock.AllocateHandleId error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    handle = NFileSystem::ShardedId(handle, ShardNo);
    lc.Handle = handle;

    error = Handles.Put({
        .Handle = handle,
        .NodeId = nodeId,
        .SessionKey = session.SessionKey,
        .SessionGeneration = session.Generation,
        .Flags = flags,
    }, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateHandle::Handles.Put error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    error = SuperBlock.UpdateCounters(
        writeContext,
        {.HandleCount = 1});
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateHandle::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    response.SetHandle(handle);
    *response.MutableNodeAttr() = std::move(attr);

    ui64 dupCacheEntryId = 0;
    bool dupCacheEntryAdded = false;
    error = AddDupCacheEntry(
        lc,
        session,
        request.GetHeaders().GetRequestId(),
        response,
        writeContext,
        &dupCacheEntryId,
        &dupCacheEntryAdded);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateHandle::AddDupCacheEntry error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        response.Clear();
        *response.MutableError() = std::move(error);
        return response;
    }

    PageAllocator.AddPendingDeallocations(writeContext);

    wcg.Link();
    l.unlock();

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateHandle::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        response.Clear();
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        CompleteDeallocations(writeContext);
    } else {
        SILK_DEBUG("[%s] CreateHandle complete", lc.Describe().c_str());
        PageStore->CommitPages(writeContext.Lsn, pages);
        CompleteDeallocations(writeContext);

        if (!truncateDone) {
            EnqueueNodeForCleanup(nodeId);
        }
    }

    //
    // The dup cache entry is visible since it's added: a retry which comes
    // before the outcome of the log record is applied gets E_REJECTED.
    //

    if (dupCacheEntryId) {
        l.lock();

        if (HasError(response.GetError())) {
            DupCache.Drop(session.SessionKey, dupCacheEntryId);
        } else {
            DupCache.Commit(session.SessionKey, dupCacheEntryId);
            if (dupCacheEntryAdded) {
                ++UsedDupCacheEntryCount;
            }
        }

        l.unlock();
    }

    return response;
}

}   // namespace NCloud::NFastShard
