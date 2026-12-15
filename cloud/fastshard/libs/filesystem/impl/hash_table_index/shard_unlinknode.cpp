#include "shard_impl.h"

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////
// Limits of a single log record which releases the page clusters of a node.

constexpr ui64 MaxDestroyedPageClusterCount = 1024;
constexpr ui64 MaxDestroyLookupCount = 16384;
constexpr ui64 MaxDestroyPageGroupCount = 64;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::DestroyNode(
    TLoggingContext& lc,
    ui64 nodeId,
    TWriteContext& writeContext,
    bool* done)
{
    *done = false;

    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Nodes.GetNodeForDestroy(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroyNode::Nodes.GetNodeForDestroy error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    //
    // Releasing from the tail - Size of an orphan tells where to continue.
    //

    ui64 pageClusterCount =
        slot.Size / PageClusterSize + (slot.Size % PageClusterSize ? 1 : 0);
    ui64 destroyedCount = 0;
    ui64 lookupCount = 0;

    while (pageClusterCount
        && destroyedCount < MaxDestroyedPageClusterCount
        && lookupCount < MaxDestroyLookupCount
        && writeContext.PageGroups.size() < MaxDestroyPageGroupCount)
    {
        const ui64 pageClusterId = pageClusterCount - 1;
        --pageClusterCount;
        ++lookupCount;

        TNodePageClusterSlot pageClusterSlot{};
        error = PageIndex.Delete(
            {
                .NodeId = nodeId,
                .PageClusterId = pageClusterId,
            },
            writeContext,
            &pageClusterSlot);

        if (error.GetCode() == E_FS_NOENT) {
            //
            // This page cluster is not allocated.
            //

            continue;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyNode::PageIndex.Delete pageCluster=%lu error=%s",
                lc.Describe().c_str(),
                pageClusterId,
                FormatError(error).c_str());
            return error;
        }

        error = PageAllocator.Deallocate(
            lc,
            {pageClusterSlot.StoragePageClusterId},
            writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyNode::PageAllocator.Deallocate pageCluster=%lu"
                " error=%s",
                lc.Describe().c_str(),
                pageClusterId,
                FormatError(error).c_str());
            return error;
        }

        ++destroyedCount;
    }

    // An orphan is still counted as a node.
    error = SuperBlock.UpdateCounters(
        writeContext,
        {
            .NodeCount = pageClusterCount ? 0 : -1,
            .PageClusterCount = -static_cast<i64>(destroyedCount),
        });
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroyNode::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    if (!pageClusterCount) {
        error = Nodes.DeleteNode(nodeId, writeContext, &slot);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyNode::Nodes.DeleteNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        *done = true;
        return {};
    }

    slot.Size = pageClusterCount * PageClusterSize;
    SetNodeFlag(slot.Flags, NodeFlagOrphan);
    error = Nodes.UpdateNode(slot, slotNo, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroyNode::Nodes.UpdateNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    SILK_DEBUG(
        "[%s] DestroyNode: %lu page clusters left",
        lc.Describe().c_str(),
        pageClusterCount);

    return {};
}

NProto::TError THashTableIndexShardImpl::UnrefNode(
    TLoggingContext& lc,
    ui64 nodeId,
    TWriteContext& writeContext,
    bool* orphaned)
{
    *orphaned = false;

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
        bool done = false;
        error = DestroyNode(lc, nodeId, writeContext, &done);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] UnrefNode::DestroyNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        *orphaned = !done;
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
    bool orphaned = false;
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

        error = UnrefNode(lc, nodeId, writeContext, &orphaned);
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

    if (orphaned) {
        EnqueueOrphan(nodeId);
    }

    return response;
}

}   // namespace NCloud::NFastShard
