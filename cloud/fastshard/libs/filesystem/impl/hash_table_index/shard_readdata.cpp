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

        //
        // The page clusters which a truncate has not released yet are read as
        // zeroes - like the released ones.
        //

        ui64 unreleasedBegin = 0;
        ui64 unreleasedEnd = 0;
        error = Nodes.GetUnreleasedPageClusters(
            nodeId,
            PageClusterSize,
            &unreleasedBegin,
            &unreleasedEnd);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ReadData::Nodes.GetUnreleasedPageClusters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }

        for (ui64 i = 0; i < pageClusterCount; ++i) {
            const ui64 pageClusterId = firstPageClusterId + i;
            lc.PageClusterIds.push_back(pageClusterId);

            ui64 storagePageClusterId = 0;
            if (unreleasedBegin <= pageClusterId
                && pageClusterId < unreleasedEnd)
            {
                error = MakeError(E_FS_NOENT);
            } else {
                error = PageIndex.GetForLookup(
                    {.NodeId = nodeId, .PageClusterId = pageClusterId},
                    &storagePageClusterId);
            }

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

    //
    // Nothing to read. Needs to stay here after the handle lookup.
    //

    if (!request.GetLength()) {
        return response;
    }

    //
    // The storage pages of the requested range, merged into groups of
    // consecutive pages. The holes are not read.
    //

    const ui64 firstPageStart = RoundDown(request.GetOffset(), PageSize);
    TVector<TPageGroupRef> pageGroupRefs;
    for (ui64 pageStart = firstPageStart; pageStart < endOffset;
            pageStart += PageSize)
    {
        const ui64 storagePageClusterId = storagePageClusterIds[
            pageStart / PageClusterSize - firstPageClusterId];
        if (storagePageClusterId == InvalidStoragePageClusterId) {
            continue;
        }

        const ui64 storagePageNo =
            storagePageClusterId * PageClusterPageCount
            + pageStart % PageClusterSize / PageSize;
        const bool extendsLastRef = !pageGroupRefs.empty()
            && pageGroupRefs.back().FirstPageNo
                + pageGroupRefs.back().PageCount == storagePageNo;
        if (extendsLastRef) {
            ++pageGroupRefs.back().PageCount;
        } else {
            pageGroupRefs.push_back({
                .FirstPageNo = storagePageNo,
                .PageCount = 1,
            });
        }
    }

    TVector<TBuffer> pages;
    if (!pageGroupRefs.empty()) {
        auto error = PageStore->ReadPagesForLookup(pageGroupRefs, &pages);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ReadData::PageStore.ReadPagesForLookup error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    SILK_DEBUG(
        "[%s] ReadData pageGroups=%lu pages=%lu",
        lc.Describe().c_str(),
        pageGroupRefs.size(),
        pages.size());

    auto& buffer = *response.MutableBuffer();
    buffer.resize(request.GetLength(), 0);

    //
    // Copying the pages into the buffer, which is zero-filled for the holes.
    // The pages come in the order of the requested range.
    //

    ui64 pageIndex = 0;
    for (ui64 pageStart = firstPageStart; pageStart < endOffset;
            pageStart += PageSize)
    {
        const ui64 storagePageClusterId = storagePageClusterIds[
            pageStart / PageClusterSize - firstPageClusterId];
        if (storagePageClusterId == InvalidStoragePageClusterId) {
            continue;
        }

        const ui64 copyStart = Max(pageStart, request.GetOffset());
        const ui64 copyEnd = Min(pageStart + PageSize, endOffset);
        memcpy(
            buffer.begin() + (copyStart - request.GetOffset()),
            pages[pageIndex].Data() + (copyStart - pageStart),
            copyEnd - copyStart);
        ++pageIndex;
    }

    SILK_DEBUG("[%s] ReadData complete", lc.Describe().c_str());

    return response;
}

}   // namespace NCloud::NFastShard
