#include "dup_cache_table.h"

#include "helpers.h"

#include <util/digest/city.h>
#include <util/string/builder.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

//
// Session keys start from 1, so the key of an empty slot, which is zero,
// differs from the key of any entry, and Max<ui64>() is never reached by
// a session key.
//

constexpr ui64 TombstoneSessionKey = Max<ui64>();

TDupCacheKey MakeKey(ui64 sessionKey, ui64 entryId)
{
    return {
        .SessionKey = sessionKey,
        .EntryNo = entryId % DupCacheEntriesPerSession,
    };
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TDupCacheTable::CalcRequiredPageCount(
    ui64 sessionCount,
    ui32 pageSize)
{
    ui64 totalPageCount = 0;

    //
    // FormatPage.
    //

    totalPageCount += 1;

    //
    // Slots.
    //

    const ui64 slotsPerPage = pageSize / DupCacheSlotSize;
    const ui64 pageCount =
        Min(RoundUp(sessionCount * DupCacheEntriesPerSession, slotsPerPage),
            (DupCacheTableSize / pageSize) * slotsPerPage) /
        slotsPerPage;
    totalPageCount += pageCount;

    return totalPageCount;
}

ui64 TDupCacheTable::Init(
    ui64 sessionCount,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder("DupCacheTable");

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Slots", firstPageNo);

        const ui64 slotsPerPage = pageSize / DupCacheSlotSize;
        const ui64 pageCount =
            Min(RoundUp(sessionCount * DupCacheEntriesPerSession, slotsPerPage),
                (DupCacheTableSize / pageSize) * slotsPerPage) /
            slotsPerPage;
        Tombstone.SessionKey = TombstoneSessionKey;
        Slots = std::make_unique<THt>(
            firstPageNo,
            pageCount,
            pageSize,
            DupCacheSlotSize,
            Tombstone,
            std::move(pageStore),
            [](const TDupCacheTableSlot& s)
            { return MakeKey(s.SessionKey, s.EntryId); },
            [](const TDupCacheKey& k) -> ui64
            {
                return CityHash64(
                    reinterpret_cast<const char*>(&k),
                    sizeof(k));
            });

        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    Description = debuilder.Build();

    return totalPageCount;
}

NProto::TError TDupCacheTable::Put(
    const TDupCacheTableSlot& slot,
    TWriteContext& writeContext,
    bool* added)
{
    *added = false;

    if (!slot.SessionKey || slot.SessionKey == TombstoneSessionKey) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid session key: " << slot.SessionKey);
    }

    TDupCacheTableSlot existing{};
    ui64 slotNo = 0;
    auto error = Slots->GetForUpdate(
        writeContext.Lsn,
        MakeKey(slot.SessionKey, slot.EntryId),
        &existing,
        &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        *added = true;
        return Slots->Put(writeContext.Lsn, slot, writeContext.PageGroups);
    }

    if (HasError(error)) {
        return error;
    }

    return Slots->Update(
        writeContext.Lsn,
        slot,
        slotNo,
        writeContext.PageGroups);
}

NProto::TError TDupCacheTable::DeleteSession(
    ui64 sessionKey,
    TWriteContext& writeContext,
    ui64* deletedCount)
{
    *deletedCount = 0;
    for (ui64 entryNo = 0; entryNo < DupCacheEntriesPerSession; ++entryNo) {
        TDupCacheTableSlot slot{};
        auto error = Slots->Delete(
            writeContext.Lsn,
            MakeKey(sessionKey, entryNo),
            &slot,
            writeContext.PageGroups);
        if (error.GetCode() == E_FS_NOENT) {
            continue;
        }

        if (HasError(error)) {
            return error;
        }

        ++*deletedCount;
    }

    return {};
}

NProto::TError TDupCacheTable::ForEachEntry(
    const std::function<void(const TDupCacheTableSlot&)>& fn) const
{
    return Slots->Scan(fn);
}

NProto::TError TDupCacheTable::CollectStats(
    TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto error = Slots->CollectStats(&slotStats);
    if (HasError(error)) {
        return error;
    }

    stats->TotalDupCacheEntryCount = slotStats.SlotCount;
    stats->UsedDupCacheEntryCount = slotStats.ValueCount;
    return {};
}

}   // namespace NCloud::NFastShard
