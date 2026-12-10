#include "session_table.h"

#include <cloud/storage/core/libs/filesystem/error.h>

#include <util/string/builder.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError CheckSessionId(
    const TSessionTableSlot& slot,
    const TString& sessionId)
{
    const TStringBuf storedSessionId(
        slot.SessionId,
        strnlen(slot.SessionId, SessionIdCapacity));
    if (storedSessionId != sessionId) {
        const TStringBuf clientId(
            slot.ClientId,
            strnlen(slot.ClientId, ClientIdCapacity));
        return MakeError(S_FALSE, TStringBuilder()
            << "client " << TString(clientId).Quote()
            << " has session " << TString(storedSessionId).Quote()
            << ", not " << sessionId.Quote());
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TSessionTable::CalcRequiredPageCount(ui32 pageSize)
{
    ui64 totalPageCount = 0;

    //
    // FormatPage.
    //

    totalPageCount += 1;

    //
    // Slots.
    //

    totalPageCount += SessionTableSize / pageSize;

    return totalPageCount;
}

ui64 TSessionTable::Init(ui64 firstPageNo, IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder("SessionTable");

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Slots", firstPageNo);

        const ui64 pageCount = SessionTableSize / pageSize;
        // Tombstone key needs to be different from an empty slot key
        memset(Tombstone.ClientId, 2, ClientIdCapacity - 1);
        Slots = std::make_unique<THt>(
            firstPageNo,
            pageCount,
            pageSize,
            SessionSlotSize,
            Tombstone,
            std::move(pageStore),
            [](const TSessionTableSlot& s) -> TStringBuf
            { return {s.ClientId, strlen(s.ClientId)}; },
            [](const TStringBuf& clientId) -> ui64
            { return CityHash64(clientId.data(), clientId.size()); });

        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    Description = debuilder.Build();

    return totalPageCount;
}

NProto::TError TSessionTable::Put(
    const TSessionTableSlot& slot,
    TWriteContext& writeContext)
{
    return Slots->Put(writeContext.Lsn, slot, writeContext.PageGroups);
}

NProto::TError TSessionTable::Update(
    const TSessionTableSlot& slot,
    ui64 slotNo,
    TWriteContext& writeContext)
{
    return Slots
        ->Update(writeContext.Lsn, slot, slotNo, writeContext.PageGroups);
}

NProto::TError TSessionTable::Delete(
    const TString& clientId,
    TWriteContext& writeContext)
{
    TSessionTableSlot slot;
    return Slots
        ->Delete(writeContext.Lsn, clientId, &slot, writeContext.PageGroups);
}

NProto::TError TSessionTable::GetForLookup(
    const TString& clientId,
    const TString& sessionId,
    TSessionTableSlot* slot) const
{
    ui64 slotNo = 0;
    auto error = Slots->GetForLookup(clientId.c_str(), slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    return CheckSessionId(*slot, sessionId);
}

NProto::TError TSessionTable::GetForUpdate(
    const TString& clientId,
    const TString& sessionId,
    TWriteContext& writeContext,
    TSessionTableSlot* slot,
    ui64* slotNo) const
{
    auto error = Slots->GetForUpdate(
        writeContext.Lsn,
        clientId.c_str(),
        slot,
        slotNo);
    if (HasError(error)) {
        return error;
    }

    return CheckSessionId(*slot, sessionId);
}

[[nodiscard]] NProto::TError TSessionTable::CollectStats(
    TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto e = Slots->CollectStats(&slotStats);
    if (HasError(e)) {
        return e;
    }

    stats->TotalSessionCount = slotStats.SlotCount;
    stats->UsedSessionCount = slotStats.ValueCount;
    return {};
}

}   // namespace NCloud::NFastShard
