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

NProto::TError THashTableIndexShardImpl::DeallocateNodeData(
    TLoggingContext& lc,
    ui64 nodeId,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Nodes.GetNodeForRelease(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DeallocateNodeData::Nodes.GetNodeForRelease error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    if (slot.AllocatedSize <= slot.Size) {
        return {};
    }

    //
    // The page cluster which contains Size stays allocated - only the page
    // clusters which are completely past Size get deallocated.
    //

    const ui64 firstPageClusterId =
        slot.Size / PageClusterSize + (slot.Size % PageClusterSize ? 1 : 0);
    const ui64 endPageClusterId = slot.AllocatedSize / PageClusterSize +
        (slot.AllocatedSize % PageClusterSize ? 1 : 0);

    TVector<ui64> storagePageClusterIds;
    ui64 pageClusterId = firstPageClusterId;

    for (; pageClusterId < endPageClusterId; ++pageClusterId) {
        lc.PageClusterIds.push_back(pageClusterId);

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

            lc.StoragePageClusterIds.push_back(InvalidStoragePageClusterId);
            continue;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DeallocateNodeData::PageIndex.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        storagePageClusterIds.push_back(pageClusterSlot.StoragePageClusterId);
        lc.StoragePageClusterIds.push_back(
            pageClusterSlot.StoragePageClusterId);
    }

    error = PageAllocator.Deallocate(lc, storagePageClusterIds, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DeallocateNodeData::PageAllocator.Deallocate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    if (!storagePageClusterIds.empty()) {
        const i64 pageClusterCount = storagePageClusterIds.size();
        error = SuperBlock.UpdateCounters(
            writeContext,
            {.PageClusterCount = -pageClusterCount});
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DeallocateNodeData::SuperBlock.UpdateCounters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    slot.AllocatedSize = slot.Size;
    error = Nodes.UpdateNode(slot, slotNo, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DeallocateNodeData::Nodes.UpdateNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
    }

    return error;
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

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        ui64 prevSize = 0;

        error = Nodes.UpdateNode(
            request.GetNodeId(),
            request.GetFlags(),
            request.GetUpdate(),
            response.MutableNode(),
            &prevSize,
            writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] SetNodeAttr::Nodes.UpdateNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
        } else if (response.GetNode().GetSize() < prevSize) {
            const ui64 newSize = response.GetNode().GetSize();

            error = ZeroNodeDataTail(
                lc,
                request.GetNodeId(),
                prevSize,
                newSize,
                writeContext);

            if (!HasError(error)) {
                error = DeallocateNodeData(
                    lc,
                    request.GetNodeId(),
                    writeContext);
            }
        }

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
    }

    CompleteDeallocations(writeContext);

    SILK_DEBUG(
        "[%s] SetNodeAttr complete, update=%s",
        lc.Describe().c_str(),
        request.GetUpdate().ShortUtf8DebugString().Quote().c_str());

    return response;
}

}   // namespace NCloud::NFastShard
