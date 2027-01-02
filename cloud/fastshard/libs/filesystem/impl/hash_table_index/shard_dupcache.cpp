#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::LoadDupCache()
{
    std::lock_guard g(Mutex);

    DupCache.Clear();
    UsedDupCacheEntryCount = 0;

    ui64 entryCount = 0;
    auto error = DupCacheTable.ForEachEntry(
        [&] (const TDupCacheTableSlot& slot)
        {
            //
            // An entry which can't be loaded still occupies a slot.
            //

            ++UsedDupCacheEntryCount;

            auto error = DupCache.Load(slot);
            if (HasError(error)) {
                SILK_WARN(
                    "[F=%s] LoadDupCache skipping entry session=%lu"
                    " entry=%lu error=%s",
                    FileSystemId.c_str(),
                    slot.SessionKey,
                    slot.EntryId,
                    FormatError(error).c_str());
                return;
            }

            ++entryCount;
        });
    if (HasError(error)) {
        SILK_ERROR(
            "[F=%s] LoadDupCache error=%s",
            FileSystemId.c_str(),
            FormatError(error).c_str());
        return error;
    }

    SILK_INFO(
        "[F=%s] LoadDupCache loaded %lu entries",
        FileSystemId.c_str(),
        entryCount);
    return {};
}

//
// Fills in the response from the dup cache if the request is a retry of a
// request which has been executed. Returns false if the request has to be
// executed.
//

bool THashTableIndexShardImpl::ReplayCreateHandle(
    const TLoggingContext& lc,
    const NFileStore::NProto::TCreateHandleRequest& request,
    const TSessionTableSlot& session,
    TWriteContext& writeContext,
    NFileStore::NProto::TCreateHandleResponse* response)
{
    const ui64 requestId = request.GetHeaders().GetRequestId();
    if (!requestId) {
        return false;
    }

    const auto* entry =
        DupCache.Find(session.SessionKey, session.Generation, requestId);
    if (!entry) {
        return false;
    }

    if (!entry->Committed) {
        *response->MutableError() = NFileSystem::ErrorDuplicate();
        return true;
    }

    //
    // Request ids may collide, e.g. after an ungraceful client restart. The
    // entry is replayed only if it can be the response to this request: it
    // refers to the requested node and its handle is still open.
    //

    const ui64 storedNodeId = entry->Response.GetNodeAttr().GetId();
    if (request.GetName().empty() && request.GetNodeId() != storedNodeId) {
        SILK_WARN(
            "[%s] CreateHandle request id collision: request=%lu"
            " storedNodeId=%lu",
            lc.Describe().c_str(),
            requestId,
            storedNodeId);
        DupCache.Drop(session.SessionKey, entry->EntryId);
        return false;
    }

    THandleSlot slot{};
    auto error = Handles.GetForUpdate(
        entry->Response.GetHandle(),
        writeContext,
        &slot);
    if (error.GetCode() == E_FS_BADHANDLE) {
        SILK_WARN(
            "[%s] CreateHandle request id collision: request=%lu"
            " storedHandle=%lu is not open",
            lc.Describe().c_str(),
            requestId,
            entry->Response.GetHandle());
        DupCache.Drop(session.SessionKey, entry->EntryId);
        return false;
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateHandle::Handles.GetNodeIdForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response->MutableError() = std::move(error);
        return true;
    }

    SILK_DEBUG(
        "[%s] CreateHandle replayed request=%lu",
        lc.Describe().c_str(),
        requestId);
    *response = entry->Response;
    return true;
}

//
// Writes the response into the dup cache within the write context of the
// request. A response which can't be cached (the table is full or the
// response is too big) is not an error: the request just won't be
// deduplicated. entryId is zero if nothing is written. entryAdded is true if
// the entry took a free slot of the table rather than replaced an entry.
//

NProto::TError THashTableIndexShardImpl::AddDupCacheEntry(
    const TLoggingContext& lc,
    const TSessionTableSlot& session,
    ui64 requestId,
    const NFileStore::NProto::TCreateHandleResponse& response,
    TWriteContext& writeContext,
    ui64* entryId,
    bool* entryAdded)
{
    *entryId = 0;
    *entryAdded = false;
    if (!requestId) {
        return {};
    }

    TDupCacheTableSlot slot{};
    auto error = DupCache.MakeEntry(
        session.SessionKey,
        session.Generation,
        requestId,
        response,
        &slot);
    if (HasError(error)) {
        SILK_WARN(
            "[%s] AddDupCacheEntry::DupCache.MakeEntry error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return {};
    }

    error = DupCacheTable.Put(slot, writeContext, entryAdded);
    if (error.GetCode() == E_FS_OUT_OF_SPACE) {
        SILK_WARN(
            "[%s] AddDupCacheEntry::DupCacheTable.Put error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return {};
    }

    if (HasError(error)) {
        return error;
    }

    DupCache.Add(slot, response);

    *entryId = slot.EntryId;
    return {};
}

}   // namespace NCloud::NFastShard
