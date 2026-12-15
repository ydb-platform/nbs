#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TWriteDataResponse
THashTableIndexShardImpl::WriteData(
    NFileStore::NProto::TWriteDataRequest request)
{
    NFileStore::NProto::TWriteDataResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    std::unique_lock l(Mutex);

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    THandleSlot handle{};
    auto error = Handles.GetForUpdate(
        request.GetHandle(),
        writeContext,
        &handle);

    const auto writeFlag = NFileStore::NProto::TCreateHandleRequest::E_WRITE;
    if (!HasError(error) && !HasProtoFlag(handle.Flags, writeFlag)) {
        error = NFileSystem::ErrorInvalidHandle(request.GetHandle());
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] WriteData::Handles.GetForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    ui64 nodeId = handle.NodeId;
    lc.NodeId = nodeId;

    //
    // Figuring out how many page clusters we need to allocate.
    //

    ui64 pageClusterIdsToAllocate = 0;
    TVector<ui64> storagePageClusterIdsToWrite;

    ui64 bufferOffset = request.GetBufferOffset();
    while (bufferOffset < request.GetBuffer().size()) {
        const ui64 fileOffset =
            bufferOffset - request.GetBufferOffset() + request.GetOffset();
        const ui64 pageClusterId = fileOffset / PageClusterSize;

        lc.PageClusterIds.push_back(pageClusterId);

        ui64 storagePageClusterId = 0;
        error = PageIndex.GetForUpdate(
            {.NodeId = nodeId, .PageClusterId = pageClusterId},
            writeContext,
            &storagePageClusterId);
        if (error.GetCode() == E_FS_NOENT) {
            ++pageClusterIdsToAllocate;
            storagePageClusterIdsToWrite.push_back(
                InvalidStoragePageClusterId);
            error = {};
        } else if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] WriteData::PageIndex.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            break;
        } else {
            storagePageClusterIdsToWrite.push_back(storagePageClusterId);
        }

        lc.StoragePageClusterIds.push_back(
            storagePageClusterIdsToWrite.back());

        const ui64 nextFileOffset =
            RoundDown(fileOffset + PageClusterSize, PageClusterSize);
        bufferOffset += nextFileOffset - fileOffset;
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] WriteData error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    //
    // The allocation of all page clusters should happen as a single call.
    // If we do it this way, in the future we can attempt consecutive page
    // allocation for each large write request.
    //

    TVector<ui64> newStoragePageClusterIds;
    if (pageClusterIdsToAllocate) {
        error = PageAllocator.Allocate(
            lc,
            pageClusterIdsToAllocate,
            &newStoragePageClusterIds,
            writeContext);
        if (error.GetCode() == E_FS_OUT_OF_SPACE && HasNodesForCleanup()) {
            error = MakeError(
                E_REJECTED,
                TStringBuilder()
                    << "no free page clusters until the unlinked files are"
                    << " cleaned up: " << FormatError(error));
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] WriteData::PageAllocator.Allocate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }

        Y_ABORT_UNLESS(
            newStoragePageClusterIds.size() == pageClusterIdsToAllocate);

        error = SuperBlock.UpdateCounters(
            writeContext,
            {.PageClusterCount = static_cast<i64>(pageClusterIdsToAllocate)});
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] WriteData::SuperBlock.UpdateCounters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    //
    // Updating index and writing pages.
    //

    const ui64 endOffset = request.GetOffset() +
                           request.GetBuffer().size() -
                           request.GetBufferOffset();

    bufferOffset = request.GetBufferOffset();

    auto storagePageClusterIdIt = storagePageClusterIdsToWrite.begin();
    auto lcStoragePageClusterIdIt = lc.StoragePageClusterIds.begin();
    auto newStoragePageClusterIdIt = newStoragePageClusterIds.begin();
    while (bufferOffset < request.GetBuffer().size()) {
        //
        // Updating page index.
        //

        const ui64 fileOffset =
            bufferOffset - request.GetBufferOffset() + request.GetOffset();
        const ui64 pageClusterId = fileOffset / PageClusterSize;

        Y_ABORT_UNLESS(
            storagePageClusterIdIt != storagePageClusterIdsToWrite.end());
        Y_ABORT_UNLESS(
            lcStoragePageClusterIdIt != lc.StoragePageClusterIds.end());
        const bool isNewPageCluster =
            *storagePageClusterIdIt == InvalidStoragePageClusterId;
        if (isNewPageCluster) {
            Y_ABORT_UNLESS(
                newStoragePageClusterIdIt !=
                newStoragePageClusterIds.end());
            *storagePageClusterIdIt = *newStoragePageClusterIdIt;
            *lcStoragePageClusterIdIt = *newStoragePageClusterIdIt;
            ++newStoragePageClusterIdIt;

            TNodePageClusterSlot slot;
            slot.Key.NodeId = nodeId;
            slot.Key.PageClusterId = pageClusterId;
            slot.StoragePageClusterId = *storagePageClusterIdIt;
            error = PageIndex.Put(slot, writeContext);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] WriteData::PageIndex.Put error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                break;
            }
        }

        //
        // Writing this page cluster to storage. The pages of a deallocated page
        // cluster keep their content, so a newly allocated page cluster may
        // contain the data of its previous owner. Such a page cluster is
        // written as a whole: everything apart from the request data is zeroed.
        //

        const ui64 firstPageInCluster =
            *storagePageClusterIdIt * PageClusterPageCount;

        const ui64 pageClusterStart = pageClusterId * PageClusterSize;
        const ui64 pageClusterOffset = fileOffset % PageClusterSize;
        const ui32 pageNoOffsetInCluster = pageClusterOffset / PageSize;
        ui32 pageNoInCluster = isNewPageCluster ? 0 : pageNoOffsetInCluster;

        while (pageNoInCluster < PageClusterPageCount) {
            const ui64 storagePageNo = firstPageInCluster + pageNoInCluster;
            const ui64 pageStart =
                pageClusterStart + pageNoInCluster * PageSize;
            const ui64 pageEnd = pageStart + PageSize;
            const ui64 dataStart = Max(pageStart, fileOffset);
            const ui64 dataEnd = Min(pageEnd, endOffset);
            const ui64 toCopy = dataStart < dataEnd ? dataEnd - dataStart : 0;

            if (!toCopy && !isNewPageCluster) {
                break;
            }

            TBuffer page;
            if (toCopy == PageSize) {
                page.Resize(PageSize);
            } else if (isNewPageCluster) {
                page.Resize(PageSize);
                memset(page.Data(), 0, PageSize);
            } else {
                error = PageStore->ReadPageForUpdate(
                    writeContext.Lsn,
                    storagePageNo,
                    &page);

                if (HasError(error)) {
                    SILK_LOG(
                        LogLevel(error),
                        "[%s] WriteData::PageStore.ReadPage error=%s",
                        lc.Describe().c_str(),
                        FormatError(error).c_str());
                    break;
                }
            }

            if (toCopy) {
                memcpy(
                    page.Data() + (dataStart - pageStart),
                    request.GetBuffer().data() + bufferOffset,
                    toCopy);
            }

            error = PageStore->WritePage(
                writeContext.Lsn,
                storagePageNo,
                std::move(page),
                writeContext.PageGroups);

            SILK_DEBUG(
                "[%s] WriteData storagePage=%lu",
                lc.Describe().c_str(),
                storagePageNo);

            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] WriteData::PageStore.WritePage error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                break;
            }

            bufferOffset += toCopy;
            ++pageNoInCluster;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] WriteData error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            break;
        }

        ++storagePageClusterIdIt;
        ++lcStoragePageClusterIdIt;
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] WriteData error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());

        *response.MutableError() = std::move(error);
        return response;
    }

    //
    // Write operation is done at this point (but not committed). We should
    // update file size and times.
    //

    error = Nodes.UpdateNodeOnWrite(nodeId, endOffset, writeContext);

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] WriteData::Nodes.UpdateNodeOnWrite error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());

        *response.MutableError() = std::move(error);
        return response;
    }

    wcg.Link();
    l.unlock();

    //
    // Everything's fine, time to commit the result.
    //

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] WriteData::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);

        PageStore->RollbackPages(writeContext.Lsn, pages);

        return response;
    }

    SILK_DEBUG("[%s] WriteData complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

}   // namespace NCloud::NFastShard
