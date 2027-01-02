#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

#include <functional>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// dup cache table layout

constexpr ui32 DupCacheTableLayoutMinVersion = 1;
constexpr ui32 DupCacheTableLayoutVersion = 1;

constexpr ui64 DupCacheSlotSize = 256;
constexpr ui64 DupCacheTableSize = 128_MB;

//
// The number of the entries of a session. The entries of a session are
// deleted within the log record which deletes the session, so they all have
// to fit into one log record along with the rest of the changes of the
// session deletion.
//

constexpr ui64 DupCacheEntriesPerSession = 128;
constexpr ui32 DupCacheResponseCapacity = 220;

struct TDupCacheTableSlot
{
    ui64 SessionKey;
    // Per-session sequence number of the entry. The entry occupies the
    // position EntryId % DupCacheEntriesPerSession of the session's ring.
    ui64 EntryId;
    ui64 SessionGeneration;
    ui64 RequestId;
    ui32 ResponseSize;
    // Serialized TCreateHandleResponse.
    char Response[DupCacheResponseCapacity];
};

static_assert(sizeof(TDupCacheTableSlot) <= DupCacheSlotSize);

struct TDupCacheKey
{
    ui64 SessionKey = 0;
    ui64 EntryNo = 0;

    bool operator==(const TDupCacheKey& other) const = default;
};

////////////////////////////////////////////////////////////////////////////////

using TDupCacheTableBase = TComponentBase<
    EComponentId::DupCacheTable,
    DupCacheTableLayoutMinVersion,
    DupCacheTableLayoutVersion>;
class TDupCacheTable: public TDupCacheTableBase
{
private:
    using THt = TPersistentHashTable<TDupCacheKey, TDupCacheTableSlot>;
    TDupCacheTableSlot Tombstone{};
    std::unique_ptr<THt> Slots;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 sessionCount,
        ui32 pageSize);

    ui64 Init(ui64 sessionCount, ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    /**
     * Writes the entry into its position of the session's ring, replacing
     * the entry which occupied the position.
     *
     * @param slot - The entry. SessionKey must not be zero.
     * @param writeContext - Write context of the update.
     * @param added - (out) True if the entry took a free position, false if
     *  it replaced an entry.
     * @return - S_OK, E_FS_OUT_OF_SPACE if the table is full, or another
     *  error if the update failed.
     */
    NProto::TError Put(
        const TDupCacheTableSlot& slot,
        TWriteContext& writeContext,
        bool* added);

    /**
     * Deletes all the entries of the session.
     *
     * @param sessionKey - Session key.
     * @param writeContext - Write context of the update.
     * @param deletedCount - (out) The number of the deleted entries.
     * @return - S_OK or the error of the update.
     */
    NProto::TError DeleteSession(
        ui64 sessionKey,
        TWriteContext& writeContext,
        ui64* deletedCount);

    /**
     * Calls the function for each entry of the committed state of the table.
     *
     * @param fn - The function to call.
     * @return - S_OK or the error of a page read.
     */
    [[nodiscard]] NProto::TError ForEachEntry(
        const std::function<void(const TDupCacheTableSlot&)>& fn) const;

    /**
     * Fills the dup cache entry counts of the stats from the committed state
     * of the table.
     *
     * @param stats - (out) Stats.
     * @return - S_OK or the error of a page read.
     */
    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

}   // namespace NCloud::NFastShard
