#pragma once

#include "dup_cache_table.h"

#include <cloud/filestore/public/api/protos/data.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct TDupCacheEntry
{
    ui64 EntryId = 0;
    ui64 SessionGeneration = 0;
    ui64 RequestId = 0;
    // Set once the log record which contains the entry is written.
    bool Committed = false;
    NFileStore::NProto::TCreateHandleResponse Response;
};

////////////////////////////////////////////////////////////////////////////////

/**
 * The in-memory copy of the dup cache table: the responses to the recent
 * requests of each session, looked up by the request id. The entries of a
 * session form a ring of DupCacheEntriesPerSession positions - a new entry
 * replaces the oldest one.
 */
class TDupCache
{
private:
    struct TSessionEntries
    {
        // Entry ids start from 1, so zero means no entry.
        ui64 NextEntryId = 1;
        // Indexed by EntryId % DupCacheEntriesPerSession. Zero RequestId
        // means that the position is empty.
        TVector<TDupCacheEntry> Ring;
        THashMap<ui64, ui64> PositionByRequestId;
    };

    THashMap<ui64, TSessionEntries> Sessions;

public:
    /**
     * Adds an entry of the committed state of the dup cache table.
     *
     * @param slot - The entry.
     * @return - S_OK or E_ARGUMENT if the response can't be parsed.
     */
    [[nodiscard]] NProto::TError Load(const TDupCacheTableSlot& slot);

    /**
     * Finds the entry of the request.
     *
     * @param sessionKey - Session key.
     * @param sessionGeneration - The current generation of the session. The
     *  entries of the previous generations are ignored.
     * @param requestId - Request id.
     * @return - The entry or nullptr.
     */
    [[nodiscard]] const TDupCacheEntry* Find(
        ui64 sessionKey,
        ui64 sessionGeneration,
        ui64 requestId) const;

    /**
     * Builds the next entry of the session. The entry is not added - see Add.
     *
     * @param sessionKey - Session key.
     * @param sessionGeneration - The current generation of the session.
     * @param requestId - Request id.
     * @param response - The response to the request.
     * @param slot - (out) The entry.
     * @return - S_OK or E_ARGUMENT if the serialized response doesn't fit into
     *  the entry.
     */
    [[nodiscard]] NProto::TError MakeEntry(
        ui64 sessionKey,
        ui64 sessionGeneration,
        ui64 requestId,
        const NFileStore::NProto::TCreateHandleResponse& response,
        TDupCacheTableSlot* slot);

    /**
     * Adds an uncommitted entry built by MakeEntry. It replaces the entry
     * which occupied its position and the entry of the same request.
     *
     * @param slot - The entry.
     * @param response - The response the entry was built from.
     */
    void Add(
        const TDupCacheTableSlot& slot,
        NFileStore::NProto::TCreateHandleResponse response);

    /**
     * Marks the entry as committed if it's still in the cache.
     *
     * @param sessionKey - Session key.
     * @param entryId - Entry id.
     */
    void Commit(ui64 sessionKey, ui64 entryId);

    /**
     * Removes the entry if it's still in the cache.
     *
     * @param sessionKey - Session key.
     * @param entryId - Entry id.
     */
    void Drop(ui64 sessionKey, ui64 entryId);

    /**
     * Removes all the entries of the session.
     *
     * @param sessionKey - Session key.
     */
    void DeleteSession(ui64 sessionKey);

    void Clear();

private:
    void Insert(ui64 sessionKey, TDupCacheEntry entry);
};

}   // namespace NCloud::NFastShard
