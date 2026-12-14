#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::DestroyNode(
    TLoggingContext& lc,
    ui64 nodeId,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    auto error = Nodes.DeleteNode(nodeId, writeContext, &slot);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroyNode::Nodes.DeleteNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    TVector<ui64> storagePageClusterIds;
    for (ui64 offset = 0; offset < slot.Size;
            offset += PageClusterSize)
    {
        const ui64 pageClusterId = offset / PageClusterSize;
        lc.PageClusterIds.push_back(pageClusterId);

        TNodePageClusterSlot slot{};
        error = PageIndex.Delete(
            {
                .NodeId = nodeId,
                .PageClusterId = pageClusterId,
            },
            writeContext,
            &slot);

        if (error.GetCode() == E_FS_NOENT) {
            //
            // This page cluster is not allocated.
            //

            lc.StoragePageClusterIds.push_back(
                InvalidStoragePageClusterId);
            continue;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyNode::PageIndex.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        storagePageClusterIds.push_back(slot.StoragePageClusterId);
        lc.StoragePageClusterIds.push_back(slot.StoragePageClusterId);
    }

    error = PageAllocator.Deallocate(
        lc,
        storagePageClusterIds,
        writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroyNode::PageAllocator.Deallocate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    const i64 pageClusterCount = storagePageClusterIds.size();
    error = SuperBlock.UpdateCounters(
        writeContext,
        {.NodeCount = -1, .PageClusterCount = -pageClusterCount});
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroyNode::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    return {};
}

NProto::TError THashTableIndexShardImpl::UnrefNode(
    TLoggingContext& lc,
    ui64 nodeId,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    NFileStore::NProto::TNodeAttr attr;
    auto error = Nodes.GetNodeForUpdate(
        nodeId,
        writeContext,
        &slot,
        &slotNo,
        &attr);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] UnrefNode::Nodes.GetNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    ui64 handleCount = 0;
    if (slot.Links == 1) {
        error = Handles.GetNodeHandleCountForUpdate(
            nodeId,
            writeContext,
            &handleCount);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnrefNode::Handles.GetNodeHandleCountForUpdate"
                " error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    if (slot.Links > 1 || handleCount > 0) {
        slot.Links -= 1;
        slot.CTime = MicroSeconds();
        attr.SetLinks(slot.Links);
        attr.SetCTime(slot.CTime);
        error = Nodes.UpdateNode(slot, slotNo, writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnrefNode::Nodes.UpdateNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    } else {
        error = DestroyNode(lc, nodeId, writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnrefNode::DestroyNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    return {};
}

NFileStore::NProto::TUnlinkNodeResponse
THashTableIndexShardImpl::UnlinkNode(
    NFileStore::NProto::TUnlinkNodeRequest request)
{
    NFileStore::NProto::TUnlinkNodeResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (request.GetNodeId() != NFileSystem::RootNodeId) {
        *response.MutableError() =
            NFileSystem::ErrorInvalidParent(request.GetNodeId());
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Name = request.GetName();

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    ui64 nodeId = 0;
    {
        std::lock_guard g(Mutex);
        wcg.Init();

        auto error = Names.GetForUpdate(
            request.GetName(),
            writeContext,
            &nodeId);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnlinkNode::Names.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            wcg.Rollback();
            return response;
        }

        lc.NodeId = nodeId;

        error = Names.Delete(request.GetName(), writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnlinkNode::Names.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            wcg.Rollback();
            return response;
        }

        error = SuperBlock.UpdateCounters(
            writeContext,
            {.NameCount = -1});
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnlinkNode::SuperBlock.UpdateCounters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            wcg.Rollback();
            return response;
        }

        error = UnrefNode(lc, nodeId, writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnlinkNode::UnrefNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            wcg.Rollback();
            return response;
        }

        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    auto error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] UnlinkNode::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    SILK_DEBUG("[%s] UnlinkNode complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);
    return response;
}

}   // namespace NCloud::NFastShard
