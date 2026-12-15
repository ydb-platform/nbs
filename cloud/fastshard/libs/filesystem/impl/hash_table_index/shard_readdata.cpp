#include "shard_impl.h"

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

//
// The page clusters pinned by a reader. They are pinned under the shard lock
// and get unpinned under it upon destruction, which has to happen when the
// lock is not held.
//

class TPageClusterPins
{
private:
    silk::FiberMutex& Mutex;
    TPageAllocator& PageAllocator;
    TVector<ui64> StoragePageClusterIds;

public:
    TPageClusterPins(silk::FiberMutex& mutex, TPageAllocator& pageAllocator)
        : Mutex(mutex)
        , PageAllocator(pageAllocator)
    {}

    ~TPageClusterPins()
    {
        if (StoragePageClusterIds.empty()) {
            return;
        }

        std::lock_guard g(Mutex);
        for (const ui64 storagePageClusterId: StoragePageClusterIds) {
            PageAllocator.Unpin(storagePageClusterId);
        }
    }

    // Must be called under the shard lock.
    void Pin(ui64 storagePageClusterId)
    {
        PageAllocator.Pin(storagePageClusterId);
        StoragePageClusterIds.push_back(storagePageClusterId);
    }
};

}   // namespace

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

    const ui64 endOffset = request.GetOffset() + request.GetLength();
    const ui64 firstPageClusterId = request.GetOffset() / PageClusterSize;
    const ui64 pageClusterCount = request.GetLength()
        ? (endOffset - 1) / PageClusterSize - firstPageClusterId + 1
        : 0;

    //
    // The page cluster mappings are looked up under Mutex and the pages are
    // read without it. The page clusters are pinned meanwhile: a concurrent
    // truncate or unlink may deallocate them, and they must not be reused
    // for another node before they are read.
    //

    TPageClusterPins pins(Mutex, PageAllocator);
    TVector<ui64> storagePageClusterIds;
    {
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

        const ui64 nodeId = handle.NodeId;

        lc.NodeId = request.GetNodeId();

        for (ui64 i = 0; i < pageClusterCount; ++i) {
            const ui64 pageClusterId = firstPageClusterId + i;
            lc.PageClusterIds.push_back(pageClusterId);

            ui64 storagePageClusterId = 0;
            error = PageIndex.GetForLookup(
                {.NodeId = nodeId, .PageClusterId = pageClusterId},
                &storagePageClusterId);
            if (error.GetCode() == E_FS_NOENT) {
                storagePageClusterId = InvalidStoragePageClusterId;
                error = {};
            }

            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] ReadData::PageIndex.GetForLookup error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                *response.MutableError() = std::move(error);
                return response;
            }

            if (storagePageClusterId != InvalidStoragePageClusterId) {
                pins.Pin(storagePageClusterId);
            }

            lc.StoragePageClusterIds.push_back(storagePageClusterId);
            storagePageClusterIds.push_back(storagePageClusterId);
        }
    }

    auto& buffer = *response.MutableBuffer();
    buffer.resize(request.GetLength(), 0);

    NProto::TError error;
    ui64 bufferOffset = 0;

    while (bufferOffset < buffer.size()) {
        const ui64 fileOffset = bufferOffset + request.GetOffset();
        const ui64 pageClusterId = fileOffset / PageClusterSize;
        const ui64 pageClusterOffset = fileOffset % PageClusterSize;
        const ui64 storagePageClusterId =
            storagePageClusterIds[pageClusterId - firstPageClusterId];

        if (storagePageClusterId == InvalidStoragePageClusterId) {
            //
            // Page cluster mapping not found - filling the corresponding
            // part of the buffer with zeroes.
            //

            const ui64 toSet =
                Min(PageClusterSize - pageClusterOffset,
                    buffer.size() - bufferOffset);
            memset(buffer.begin() + bufferOffset, 0, toSet);
            bufferOffset += toSet;
            continue;
        }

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
