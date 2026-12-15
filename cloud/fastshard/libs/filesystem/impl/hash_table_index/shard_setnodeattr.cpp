#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::ZeroNodeDataTail(
    TLoggingContext& lc,
    ui64 nodeId,
    ui64 prevSize,
    ui64 newSize,
    TWriteContext& writeContext)
{
    Y_ABORT_UNLESS(newSize < prevSize);

    if (newSize % PageClusterSize == 0) {
        return {};
    }

    //
    // The page cluster which contains newSize becomes the last one of the
    // node and stays allocated. Its pages past newSize should be zeroed -
    // otherwise the old data will show up again when the node grows. The
    // data past prevSize is already zeroed.
    //

    const ui64 pageClusterId = newSize / PageClusterSize;
    const ui64 pageClusterStart = pageClusterId * PageClusterSize;

    //
    // The range to zero is [zeroBeginInLastCluster, zeroEndInLastCluster).
    // These offsets are relative to the start of the last page cluster:
    // rounding up a size which is close to Max<ui64>() would overflow.
    //

    const ui64 zeroBeginInLastCluster = newSize - pageClusterStart;
    const ui64 zeroEndInLastCluster = RoundUp(
        Min<ui64>(prevSize - pageClusterStart, PageClusterSize),
        PageSize);

    lc.PageClusterIds.push_back(pageClusterId);

    ui64 storagePageClusterId = InvalidStoragePageClusterId;
    auto error = PageIndex.GetForUpdate(
        {.NodeId = nodeId, .PageClusterId = pageClusterId},
        writeContext,
        &storagePageClusterId);

    if (error.GetCode() == E_FS_NOENT) {
        //
        // This page cluster is not allocated.
        //

        lc.StoragePageClusterIds.push_back(InvalidStoragePageClusterId);
        return {};
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ZeroNodeDataTail::PageIndex.GetForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    lc.StoragePageClusterIds.push_back(storagePageClusterId);

    ui64 pageStartInLastCluster = RoundDown(zeroBeginInLastCluster, PageSize);
    for (; pageStartInLastCluster < zeroEndInLastCluster;
         pageStartInLastCluster += PageSize)
    {
        const ui64 storagePageNo =
            storagePageClusterId * PageClusterPageCount +
            pageStartInLastCluster / PageSize;

        TBuffer page;
        if (pageStartInLastCluster < zeroBeginInLastCluster) {
            error = PageStore->ReadPageForUpdate(
                writeContext.Lsn,
                storagePageNo,
                &page);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] ZeroNodeDataTail::PageStore.ReadPage error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                return error;
            }

            const ui64 offsetInPage =
                zeroBeginInLastCluster - pageStartInLastCluster;
            memset(
                page.Data() + offsetInPage,
                0,
                PageSize - offsetInPage);
        } else {
            page.Resize(PageSize);
            memset(page.Data(), 0, PageSize);
        }

        error = PageStore->WritePage(
            writeContext.Lsn,
            storagePageNo,
            std::move(page),
            writeContext.PageGroups);

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ZeroNodeDataTail::PageStore.WritePage error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::TruncateNode(
    TLoggingContext& lc,
    ui64 nodeId,
    TWriteContext& writeContext,
    bool* done)
{
    *done = true;

    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Nodes.GetNodeForRelease(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] TruncateNode::Nodes.GetNodeForRelease error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    //
    // The page cluster which contains Size stays allocated - only the page
    // clusters which are completely past Size get released.
    //

    const ui64 firstPageClusterId =
        slot.Size / PageClusterSize + (slot.Size % PageClusterSize ? 1 : 0);
    ui64 endPageClusterId = slot.AllocatedSize / PageClusterSize +
        (slot.AllocatedSize % PageClusterSize ? 1 : 0);
    ui64 releasedCount = 0;
    error = ReleasePageClusters(
        lc,
        nodeId,
        firstPageClusterId,
        writeContext,
        &endPageClusterId,
        &releasedCount);
    if (HasError(error)) {
        return error;
    }

    if (releasedCount) {
        error = SuperBlock.UpdateCounters(
            writeContext,
            {.PageClusterCount = -static_cast<i64>(releasedCount)});
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] TruncateNode::SuperBlock.UpdateCounters"
                " error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    //
    // If the rest does not fit this log record, AllocatedSize tells the
    // cleanup fiber where to continue.
    //

    *done = endPageClusterId <= firstPageClusterId;
    const ui64 newAllocatedSize = *done
        ? Min(slot.AllocatedSize, slot.Size)
        : endPageClusterId * PageClusterSize;
    if (newAllocatedSize == slot.AllocatedSize) {
        return {};
    }

    slot.AllocatedSize = newAllocatedSize;
    error = Nodes.UpdateNode(slot, slotNo, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] TruncateNode::Nodes.UpdateNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
    }

    return error;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::UpdateNodeAttr(
    TLoggingContext& lc,
    ui64 nodeId,
    ui32 flags,
    const NFileStore::NProto::TSetNodeAttrRequest::TUpdate& update,
    TWriteContext& writeContext,
    NFileStore::NProto::TNodeAttr* attr,
    bool* truncateDone)
{
    *truncateDone = true;

    ui64 prevSize = 0;
    auto error = Nodes.UpdateNode(
        nodeId,
        flags,
        update,
        attr,
        &prevSize,
        writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] UpdateNodeAttr::Nodes.UpdateNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    const ui64 newSize = attr->GetSize();
    if (newSize >= prevSize) {
        return {};
    }

    error = ZeroNodeDataTail(lc, nodeId, prevSize, newSize, writeContext);
    if (HasError(error)) {
        return error;
    }

    return TruncateNode(lc, nodeId, writeContext, truncateDone);
}

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TSetNodeAttrResponse THashTableIndexShardImpl::SetNodeAttr(
    NFileStore::NProto::TSetNodeAttrRequest request)
{
    NFileStore::NProto::TSetNodeAttrResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.NodeId = request.GetNodeId();

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    NProto::TError error;
    bool truncateDone = true;

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        error = UpdateNodeAttr(
            lc,
            request.GetNodeId(),
            request.GetFlags(),
            request.GetUpdate(),
            writeContext,
            response.MutableNode(),
            &truncateDone);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] SetNodeAttr error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            wcg.Rollback();
            return response;
        }

        PageAllocator.AddPendingDeallocations(writeContext);
        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] SetNodeAttr::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
    } else {
        PageStore->CommitPages(writeContext.Lsn, pages);

        if (!truncateDone) {
            EnqueueNodeForCleanup(request.GetNodeId());
        }
    }

    CompleteDeallocations(writeContext);

    SILK_DEBUG(
        "[%s] SetNodeAttr complete, update=%s",
        lc.Describe().c_str(),
        request.GetUpdate().ShortUtf8DebugString().Quote().c_str());

    return response;
}

}   // namespace NCloud::NFastShard
