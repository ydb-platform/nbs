#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TReadDataResponse
THashTableIndexShardImpl::ReadData(NFileStore::NProto::TReadDataRequest request)
{
    NFileStore::NProto::TReadDataResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    std::lock_guard l(Mutex);

    THandleSlot handle{};
    auto error = Handles.GetForLookup(request.GetHandle(), &handle);
    const auto readFlag = NFileStore::NProto::TCreateHandleRequest::E_READ;
    if (!HasError(error) && !HasProtoFlag(handle.Flags, readFlag)) {
        error = NFileSystem::ErrorInvalidHandle(request.GetHandle());
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ReadData::Handles.GetForLookup error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    ui64 nodeId = handle.NodeId;

    lc.NodeId = request.GetNodeId();

    auto& buffer = *response.MutableBuffer();
    buffer.resize(request.GetLength(), 0);
    const ui64 endOffset = request.GetOffset() + request.GetLength();

    ui64 bufferOffset = 0;

    while (bufferOffset < buffer.size()) {
        //
        // Reading page index.
        //

        const ui64 fileOffset = bufferOffset + request.GetOffset();
        const ui64 pageClusterId = fileOffset / PageClusterSize;
        const ui64 pageClusterOffset = fileOffset % PageClusterSize;

        lc.PageClusterIds.push_back(pageClusterId);

        ui64 storagePageClusterId = 0;
        error = PageIndex.GetForLookup(
            {.NodeId = nodeId, .PageClusterId = pageClusterId},
            &storagePageClusterId);
        if (error.GetCode() == E_FS_NOENT) {
            //
            // Page cluster mapping not found - filling the corresponding
            // part of the buffer with zeroes.
            //

            const ui64 toSet =
                Min(PageClusterSize - pageClusterOffset,
                    buffer.size() - bufferOffset);
            memset(buffer.begin() + bufferOffset, 0, toSet);
            bufferOffset += toSet;
            error = {};

            lc.StoragePageClusterIds.push_back(InvalidStoragePageClusterId);

            continue;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ReadData::PageIndex.GetForLookup error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            break;
        }

        lc.StoragePageClusterIds.push_back(storagePageClusterId);

        //
        // Page cluster mapping found - reading the pages into the buffer.
        //

        const ui64 firstPageInCluster =
            storagePageClusterId * PageClusterPageCount;

        const ui32 pageNoOffsetInCluster = pageClusterOffset / PageSize;
        ui32 pageNoInCluster = pageNoOffsetInCluster;
        while (pageNoInCluster < PageClusterPageCount) {
            const ui64 storagePageNo = firstPageInCluster + pageNoInCluster;
            const ui64 pageStart =
                RoundDown(fileOffset, PageSize) +
                (pageNoInCluster - pageNoOffsetInCluster) * PageSize;
            const ui64 pageEnd = pageStart + PageSize;

            if (pageStart >= endOffset) {
                break;
            }

            TBuffer page;
            error = PageStore->ReadPageForLookup(storagePageNo, &page);

            SILK_DEBUG(
                "[%s] ReadData storagePage=%lu",
                lc.Describe().c_str(),
                storagePageNo);

            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] ReadData::PageStore.ReadPage error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                break;
            }

            const ui64 offsetInPage =
                pageNoInCluster == pageNoOffsetInCluster
                    ? fileOffset - pageStart
                    : 0;
            const ui64 toCopy =
                Min(pageEnd, endOffset) - (pageStart + offsetInPage);
            memcpy(
                buffer.begin() + bufferOffset,
                page.Data() + offsetInPage,
                toCopy);

            bufferOffset += toCopy;
            ++pageNoInCluster;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ReadData error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            break;
        }
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ReadData error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        buffer.clear();
        *response.MutableError() = std::move(error);
    }

    SILK_DEBUG("[%s] ReadData complete", lc.Describe().c_str());

    return response;
}

}   // namespace NCloud::NFastShard
