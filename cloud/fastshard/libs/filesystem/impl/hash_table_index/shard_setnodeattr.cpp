#include "shard_impl.h"

namespace NCloud::NFastShard {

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

        TVector<ui64> pagesToDeallocate;
        TVector<ui64> storagePageClusterIdsToDeallocate;

        error = Nodes.UpdateNode(
            request.GetNodeId(),
            request.GetFlags(),
            request.GetUpdate(),
            response.MutableNode(),
            &pagesToDeallocate,
            writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] SetNodeAttr::Nodes.UpdateNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            pagesToDeallocate.clear();
        }

        Y_DEBUG_ABORT_UNLESS(
            IsSorted(pagesToDeallocate.begin(), pagesToDeallocate.end()));

        ui64 prevPageClusterId = Max<ui64>();
        for (ui64 pageNo: pagesToDeallocate) {
            ui64 pageClusterId = pageNo / PageClusterPageCount;
            if (pageClusterId == prevPageClusterId) {
                continue;
            }

            prevPageClusterId = pageClusterId;

            lc.PageClusterIds.push_back(pageClusterId);

            TNodePageClusterSlot slot{};
            error = PageIndex.Delete(
                {
                    .NodeId = request.GetNodeId(),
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
                    "[%s] SetNodeAttr::PageIndex.Delete error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                break;
            }

            storagePageClusterIdsToDeallocate.push_back(
                slot.StoragePageClusterId);
            lc.StoragePageClusterIds.push_back(slot.StoragePageClusterId);
        }

        if (!HasError(error)) {
            error = PageAllocator.Deallocate(
                lc,
                storagePageClusterIdsToDeallocate,
                writeContext);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] SetNodeAttr::PageAllocator.Deallocate error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
            }
        }

        if (!HasError(error) && !storagePageClusterIdsToDeallocate.empty()) {
            const i64 pageClusterCount =
                storagePageClusterIdsToDeallocate.size();
            error = SuperBlock.UpdateCounters(
                writeContext,
                {.PageClusterCount = -pageClusterCount});
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] SetNodeAttr::SuperBlock.UpdateCounters error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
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

        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        std::move(writeContext.PageGroups),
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
