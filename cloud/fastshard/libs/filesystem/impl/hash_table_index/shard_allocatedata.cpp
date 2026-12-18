#include "shard_impl.h"

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

using TRequest = NFileStore::NProto::TAllocateDataRequest;

NProto::TError ValidateRequest(const TRequest& request)
{
    if (request.GetLength() == 0) {
        return NFileSystem::ErrorInvalidArgument();
    }

    if (request.GetOffset() > Max<ui64>() - request.GetLength()) {
        return NFileSystem::ErrorFileTooBig();
    }

    const ui32 flags = request.GetFlags();

    if (HasProtoFlag(flags, TRequest::F_PUNCH_HOLE) &&
        !HasProtoFlag(flags, TRequest::F_KEEP_SIZE))
    {
        return NFileSystem::ErrorInvalidArgument(
            "FALLOC_FL_PUNCH_HOLE flag must be ORed with FALLOC_FL_KEEP_SIZE");
    }

    if (HasProtoFlag(flags, TRequest::F_INSERT_RANGE) ||
        HasProtoFlag(flags, TRequest::F_COLLAPSE_RANGE))
    {
        return NFileSystem::ErrorNotSupported(
            "FALLOC_FL_INSERT_RANGE and FALLOC_FL_COLLAPSE_RANGE flags are not"
            " supported");
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::ZeroPageClusterRange(
    TLoggingContext& lc,
    ui64 storagePageClusterId,
    ui64 beginInCluster,
    ui64 endInCluster,
    TWriteContext& writeContext)
{
    for (ui64 pageNo = beginInCluster / PageSize;
         pageNo * PageSize < endInCluster;
         ++pageNo)
    {
        const ui64 storagePageNo =
            storagePageClusterId * PageClusterPageCount + pageNo;
        const ui64 pageStart = pageNo * PageSize;
        const ui64 zeroStart = Max(beginInCluster, pageStart) - pageStart;
        const ui64 zeroEnd = Min<ui64>(endInCluster - pageStart, PageSize);

        TBuffer page;
        if (zeroEnd - zeroStart == PageSize) {
            page.Resize(PageSize);
        } else {
            auto error = PageStore->ReadPageForUpdate(
                writeContext.Lsn,
                storagePageNo,
                &page);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] ZeroPageClusterRange::PageStore.ReadPage error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                return error;
            }
        }

        memset(page.Data() + zeroStart, 0, zeroEnd - zeroStart);

        auto error = PageStore->WritePage(
            writeContext.Lsn,
            storagePageNo,
            std::move(page),
            writeContext.PageGroups);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ZeroPageClusterRange::PageStore.WritePage error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }
    }

    return {};
}

NProto::TError THashTableIndexShardImpl::ZeroNodeDataRange(
    TLoggingContext& lc,
    ui64 nodeId,
    ui64 dataEnd,
    ui64 end,
    TWriteContext& writeContext,
    ui64& offset)
{
    ui64 lookupCount = 0;
    ui64 releasedCount = 0;

    while (offset < end && releasedCount < MaxReleasedPageClusterCount &&
           lookupCount < MaxReleaseLookupCount &&
           writeContext.PageGroups.size() < MaxReleasePageGroupCount)
    {
        const ui64 pageClusterId = offset / PageClusterSize;
        const ui64 pageClusterStart = pageClusterId * PageClusterSize;
        const ui64 zeroBegin = offset - pageClusterStart;
        const ui64 zeroEnd = Min<ui64>(end - pageClusterStart, PageClusterSize);
        const TNodePageClusterKey key{
            .NodeId = nodeId,
            .PageClusterId = pageClusterId,
        };

        offset = pageClusterStart + zeroEnd;
        ++lookupCount;

        ui64 storagePageClusterId = InvalidStoragePageClusterId;
        auto error =
            PageIndex.GetForUpdate(key, writeContext, &storagePageClusterId);
        if (error.GetCode() == E_FS_NOENT) {
            //
            // Skip this page cluster: it is not allocated, so it already
            // reads as zeroes
            //

            continue;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ZeroNodeDataRange::PageIndex.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        const ui64 dataEndInCluster =
            Min<ui64>(dataEnd - pageClusterStart, PageClusterSize);
        const bool coversAllData =
            zeroBegin == 0 && zeroEnd == dataEndInCluster;
        if (!coversAllData) {
            //
            // Write zeroes to the pages: the page cluster has other data, so
            // it has to stay
            //

            lc.PageClusterIds.push_back(pageClusterId);
            lc.StoragePageClusterIds.push_back(storagePageClusterId);

            error = ZeroPageClusterRange(
                lc,
                storagePageClusterId,
                zeroBegin,
                zeroEnd,
                writeContext);
            if (HasError(error)) {
                return error;
            }

            continue;
        }

        //
        // Release the page cluster: a page cluster that is not allocated
        // reads as zeroes
        //

        TNodePageClusterSlot deleted{};
        error = PageIndex.Delete(key, writeContext, &deleted);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ZeroNodeDataRange::PageIndex.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        error = PageAllocator.Deallocate(
            lc,
            {deleted.StoragePageClusterId},
            writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ZeroNodeDataRange::PageAllocator.Deallocate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        ++releasedCount;
    }

    if (!releasedCount) {
        return {};
    }

    auto error = SuperBlock.UpdateCounters(
        writeContext,
        {.PageClusterCount = -static_cast<i64>(releasedCount)});
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ZeroNodeDataRange::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
    }

    return error;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::AllocateDataStep(
    TLoggingContext& lc,
    const NFileStore::NProto::TAllocateDataRequest& request,
    ui64& offset,
    bool* done)
{
    *done = true;

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        THandleSlot handle{};
        auto error =
            Handles.GetForUpdate(request.GetHandle(), writeContext, &handle);

        const auto writeFlag =
            NFileStore::NProto::TCreateHandleRequest::E_WRITE;
        if (!HasError(error) && !HasProtoFlag(handle.Flags, writeFlag)) {
            error = NFileSystem::ErrorInvalidHandle(request.GetHandle());
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] AllocateData::Handles.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        lc.NodeId = handle.NodeId;

        TNodeTableSlot slot{};
        ui64 slotNo = 0;
        NFileStore::NProto::TNodeAttr attr;
        error = Nodes.GetNodeForUpdate(
            handle.NodeId,
            writeContext,
            &slot,
            &slotNo,
            &attr);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] AllocateData::Nodes.GetNodeForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        const ui32 flags = request.GetFlags();
        const ui64 newSize = request.GetOffset() + request.GetLength();

        const bool shouldZero = (HasProtoFlag(flags, TRequest::F_PUNCH_HOLE) ||
                                 HasProtoFlag(flags, TRequest::F_ZERO_RANGE)) &&
                                offset < Min(newSize, slot.Size);

        const bool needExtend =
            slot.Size < newSize && !HasProtoFlag(flags, TRequest::F_KEEP_SIZE);

        if (!shouldZero && !needExtend) {
            return {};
        }

        if (needExtend && HasUnreleasedData(slot)) {
            error = MakeNodeGrowthError(slot, newSize);
            SILK_LOG(
                LogLevel(error),
                "[%s] AllocateData error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            return error;
        }

        if (shouldZero) {
            //
            // Stop at AllocatedSize: there are no page clusters after it, and
            // the size of a sparse file can be very large
            //

            const ui64 dataEnd = Min(slot.Size, slot.AllocatedSize);
            const ui64 zeroEnd = Min(newSize, dataEnd);
            error = ZeroNodeDataRange(
                lc,
                handle.NodeId,
                dataEnd,
                zeroEnd,
                writeContext,
                offset);
            if (HasError(error)) {
                wcg.Rollback();
                return error;
            }

            *done = (offset >= zeroEnd);
        }

        //
        // Set mtime and ctime with every log record, but grow the file only
        // with the last one
        //

        const ui64 now = MicroSeconds();
        slot.MTime = now;
        slot.CTime = now;
        if (needExtend && *done) {
            slot.Size = newSize;
        }

        error = Nodes.UpdateNode(slot, slotNo, writeContext);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] AllocateData::Nodes.UpdateNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            wcg.Rollback();
            return error;
        }

        PageAllocator.AddPendingDeallocations(writeContext);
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
            "[%s] AllocateData::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        PageStore->RollbackPages(writeContext.Lsn, pages);
    } else {
        PageStore->CommitPages(writeContext.Lsn, pages);
    }

    CompleteDeallocations(writeContext);

    return error;
}

NFileStore::NProto::TAllocateDataResponse
THashTableIndexShardImpl::AllocateData(
    NFileStore::NProto::TAllocateDataRequest request)
{
    NFileStore::NProto::TAllocateDataResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    auto error = ValidateRequest(request);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] AllocateData::ValidateRequest error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    //
    // Split a large range into several log records.
    //

    ui64 offset = request.GetOffset();
    bool done = false;
    while (!done) {
        // TODO(#6958): make the request atomic, now it can zero only a part
        error = AllocateDataStep(lc, request, offset, &done);
        if (HasError(error)) {
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    SILK_DEBUG("[%s] AllocateData complete", lc.Describe().c_str());

    return response;
}

}   // namespace NCloud::NFastShard
