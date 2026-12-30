#include "dup_cache.h"

#include <util/string/builder.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

ui64 GetPosition(ui64 entryId)
{
    return entryId % DupCacheEntriesPerSession;
}

NProto::TError ParseEntry(
    const TDupCacheTableSlot& slot,
    TDupCacheEntry* entry)
{
    if (slot.ResponseSize > DupCacheResponseCapacity) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid response size: " << slot.ResponseSize);
    }

    if (!entry->Response.ParseFromArray(slot.Response, slot.ResponseSize)) {
        return MakeError(E_ARGUMENT, "failed to parse the response");
    }

    entry->EntryId = slot.EntryId;
    entry->SessionGeneration = slot.SessionGeneration;
    entry->RequestId = slot.RequestId;
    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError TDupCache::Load(const TDupCacheTableSlot& slot)
{
    TDupCacheEntry entry;
    auto error = ParseEntry(slot, &entry);
    if (HasError(error)) {
        return error;
    }

    auto& session = Sessions[slot.SessionKey];
    session.NextEntryId = Max(session.NextEntryId, slot.EntryId + 1);

    entry.Committed = true;
    Insert(slot.SessionKey, std::move(entry));
    return {};
}

const TDupCacheEntry* TDupCache::Find(
    ui64 sessionKey,
    ui64 sessionGeneration,
    ui64 requestId) const
{
    const auto* session = Sessions.FindPtr(sessionKey);
    if (!session) {
        return nullptr;
    }

    const auto* position = session->PositionByRequestId.FindPtr(requestId);
    if (!position) {
        return nullptr;
    }

    const auto& entry = session->Ring[*position];
    if (entry.SessionGeneration != sessionGeneration) {
        return nullptr;
    }

    return &entry;
}

NProto::TError TDupCache::MakeEntry(
    ui64 sessionKey,
    ui64 sessionGeneration,
    ui64 requestId,
    const NFileStore::NProto::TCreateHandleResponse& response,
    TDupCacheTableSlot* slot)
{
    const ui64 responseSize = response.ByteSizeLong();
    if (responseSize > DupCacheResponseCapacity) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "response too big: " << responseSize);
    }

    *slot = {};
    slot->SessionKey = sessionKey;
    slot->EntryId = Sessions[sessionKey].NextEntryId++;
    slot->SessionGeneration = sessionGeneration;
    slot->RequestId = requestId;
    slot->ResponseSize = responseSize;
    if (!response.SerializeToArray(slot->Response, DupCacheResponseCapacity)) {
        return MakeError(E_FAIL, "failed to serialize the response");
    }

    return {};
}

void TDupCache::Add(
    const TDupCacheTableSlot& slot,
    NFileStore::NProto::TCreateHandleResponse response)
{
    Insert(
        slot.SessionKey,
        {
            .EntryId = slot.EntryId,
            .SessionGeneration = slot.SessionGeneration,
            .RequestId = slot.RequestId,
            .Response = std::move(response),
        });
}

void TDupCache::Commit(ui64 sessionKey, ui64 entryId)
{
    auto* session = Sessions.FindPtr(sessionKey);
    if (!session || session->Ring.empty()) {
        return;
    }

    auto& entry = session->Ring[GetPosition(entryId)];
    if (entry.RequestId && entry.EntryId == entryId) {
        entry.Committed = true;
    }
}

void TDupCache::Drop(ui64 sessionKey, ui64 entryId)
{
    auto* session = Sessions.FindPtr(sessionKey);
    if (!session || session->Ring.empty()) {
        return;
    }

    auto& entry = session->Ring[GetPosition(entryId)];
    if (!entry.RequestId || entry.EntryId != entryId) {
        return;
    }

    session->PositionByRequestId.erase(entry.RequestId);
    entry = {};
}

void TDupCache::DeleteSession(ui64 sessionKey)
{
    Sessions.erase(sessionKey);
}

void TDupCache::Clear()
{
    Sessions.clear();
}

void TDupCache::Insert(ui64 sessionKey, TDupCacheEntry entry)
{
    auto& session = Sessions[sessionKey];
    if (session.Ring.empty()) {
        session.Ring.resize(DupCacheEntriesPerSession);
    }

    //
    // A request id has at most one entry: the newer entry wins. Upon Load
    // the entries come in no particular order, so an older entry may come
    // after a newer one.
    //

    auto it = session.PositionByRequestId.find(entry.RequestId);
    if (it != session.PositionByRequestId.end()) {
        auto& other = session.Ring[it->second];
        if (other.EntryId > entry.EntryId) {
            return;
        }

        other = {};
        session.PositionByRequestId.erase(it);
    }

    const ui64 position = GetPosition(entry.EntryId);
    auto& current = session.Ring[position];
    if (current.RequestId) {
        session.PositionByRequestId.erase(current.RequestId);
    }

    session.PositionByRequestId[entry.RequestId] = position;
    current = std::move(entry);
}

}   // namespace NCloud::NFastShard
