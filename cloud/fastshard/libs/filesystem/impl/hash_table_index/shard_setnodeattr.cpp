#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::TruncateNodeData(
    TLoggingContext& lc,
    ui64 nodeId,
    ui64 prevSize,
    ui64 newSize,
    TWriteContext& writeContext)
{
    Y_ABORT_UNLESS(newSize < prevSize);

    //
    // The page cluster which contains newSize stays allocated. Its pages
    // past newSize should be zeroed - otherwise the old data will show up
    // again when the node grows. The data past prevSize is already zeroed.
    //

    const ui64 firstPageClusterIdToDeallocate =
        RoundUp(newSize, PageClusterSize) / PageClusterSize;

    if (newSize % PageClusterSize) {
        const ui64 pageClusterId = newSize / PageClusterSize;
        const ui64 pageClusterStart = pageClusterId * PageClusterSize;
        const ui64 zeroEnd = Min(
            RoundUp(prevSize, PageSize),
            pageClusterStart + PageClusterSize);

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
        } else if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] TruncateNodeData::PageIndex.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        } else {
            lc.StoragePageClusterIds.push_back(storagePageClusterId);

            for (ui64 pageStart = RoundDown(newSize, PageSize);
                    pageStart < zeroEnd; pageStart += PageSize)
            {
                const ui64 storagePageNo =
                    storagePageClusterId * PageClusterPageCount +
                    (pageStart - pageClusterStart) / PageSize;

                TBuffer page;
                if (pageStart < newSize) {
                    error = PageStore->ReadPageForUpdate(
                        writeContext.Lsn,
                        storagePageNo,
                        &page);
                    if (HasError(error)) {
                        SILK_LOG(
                            LogLevel(error),
                            "[%s] TruncateNodeData::PageStore.ReadPage"
                            " error=%s",
                            lc.Describe().c_str(),
                            FormatError(error).c_str());
                        return error;
                    }

                    const ui64 offsetInPage = newSize - pageStart;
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
                        "[%s] TruncateNodeData::PageStore.WritePage"
                        " error=%s",
                        lc.Describe().c_str(),
                        FormatError(error).c_str());
                    return error;
                }
            }
        }
    }

    //
    // The page clusters which are completely past newSize get deallocated.
    //

    TVector<ui64> storagePageClusterIds;
    for (ui64 pageClusterId = firstPageClusterIdToDeallocate;
            pageClusterId * PageClusterSize < prevSize; ++pageClusterId)
    {
        lc.PageClusterIds.push_back(pageClusterId);

        TNodePageClusterSlot slot{};
        auto error = PageIndex.Delete(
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

            lc.StoragePageClusterIds.push_back(InvalidStoragePageClusterId);
            continue;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] TruncateNodeData::PageIndex.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        storagePageClusterIds.push_back(slot.StoragePageClusterId);
        lc.StoragePageClusterIds.push_back(slot.StoragePageClusterId);
    }

    auto error =
        PageAllocator.Deallocate(lc, storagePageClusterIds, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] TruncateNodeData::PageAllocator.Deallocate error=%s",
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
                "[%s] TruncateNodeData::SuperBlock.UpdateCounters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
        }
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
            error = TruncateNodeData(
                lc,
                request.GetNodeId(),
                prevSize,
                response.GetNode().GetSize(),
                writeContext);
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

    SILK_DEBUG(
        "[%s] SetNodeAttr complete, update=%s",
        lc.Describe().c_str(),
        request.GetUpdate().ShortUtf8DebugString().Quote().c_str());

    return response;
}

}   // namespace NCloud::NFastShard
