#include "session_table.h"

#include "helpers.h"

#include <cloud/storage/core/libs/filesystem/error.h>

#include <util/string/builder.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

//
// The client id of a deleted slot consists of this char only. It needs to
// differ from the client id of an empty slot, which is empty.
//

constexpr char TombstoneClientIdChar = 1;

bool IsTombstoneClientId(TStringBuf clientId)
{
    return clientId.size() == ClientIdCapacity - 1
        && clientId.find_first_not_of(TombstoneClientIdChar)
            == TStringBuf::npos;
}

TStringBuf GetClientId(const TSessionTableSlot& slot)
{
    return {slot.ClientId, strnlen(slot.ClientId, ClientIdCapacity)};
}

TStringBuf GetSessionId(const TSessionTableSlot& slot)
{
    return {slot.SessionId, strnlen(slot.SessionId, SessionIdCapacity)};
}

NProto::TError CheckSessionId(
    const TSessionTableSlot& slot,
    const TString& sessionId)
{
    const TStringBuf storedSessionId = GetSessionId(slot);
    if (storedSessionId != sessionId) {
        return MakeError(E_FS_INVALID_SESSION, TStringBuilder()
            << "client " << TString(GetClientId(slot)).Quote()
            << " has session " << TString(storedSessionId).Quote()
            << ", not " << sessionId.Quote());
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

/* static */ NProto::TError TSessionTable::ValidateClientId(
    TStringBuf clientId)
{
    if (clientId.size() >= ClientIdCapacity) {
        return MakeError(E_ARGUMENT, TStringBuilder() << "client id too long: "
            << clientId.size());
    }

    if (clientId.empty()) {
        return MakeError(E_ARGUMENT, "empty client id");
    }

    if (clientId.find('\0') != TStringBuf::npos) {
        return MakeError(E_ARGUMENT, "client id contains a NUL byte");
    }

    if (IsTombstoneClientId(clientId)) {
        return MakeError(E_ARGUMENT, "reserved client id");
    }

    return {};
}

/* static */ NProto::TError TSessionTable::ValidateSessionId(
    TStringBuf sessionId)
{
    if (sessionId.size() >= SessionIdCapacity) {
        return MakeError(E_ARGUMENT, TStringBuilder() << "session id too long: "
            << sessionId.size());
    }

    if (sessionId.empty()) {
        return MakeError(E_ARGUMENT, "empty session id");
    }

    if (sessionId.find('\0') != TStringBuf::npos) {
        return MakeError(E_ARGUMENT, "session id contains a NUL byte");
    }

    return {};
}

/* static */ NProto::TError TSessionTable::ValidateIds(
    const TString& clientId,
    const TString& sessionId)
{
    auto error = ValidateClientId(clientId);
    if (HasError(error)) {
        return error;
    }

    return ValidateSessionId(sessionId);
}

/* static */ ui64 TSessionTable::CalcRequiredPageCount(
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

    const ui64 slotsPerPage = pageSize / SessionSlotSize;
    const ui64 pageCount =
        Min(RoundUp(sessionCount, slotsPerPage),
            (SessionTableSize / pageSize) * slotsPerPage) /
        slotsPerPage;
    totalPageCount += pageCount;

    return totalPageCount;
}

ui64 TSessionTable::Init(
    ui64 sessionCount,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder(Id);
    TSessionTableLayout layout;

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Slots", firstPageNo);

        const ui64 slotsPerPage = pageSize / SessionSlotSize;
        const ui64 pageCount =
            Min(RoundUp(sessionCount, slotsPerPage),
                (SessionTableSize / pageSize) * slotsPerPage) /
            slotsPerPage;
        memset(Tombstone.ClientId, TombstoneClientIdChar, ClientIdCapacity - 1);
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

        layout.Slots = {.FirstPageNo = firstPageNo, .PageCount = pageCount};
        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    RegisterLayout(debuilder, totalPageCount, layout);

    return totalPageCount;
}

NProto::TError TSessionTable::Put(
    const TSessionTableSlot& slot,
    TWriteContext& writeContext)
{
    auto error = ValidateClientId(GetClientId(slot));
    if (HasError(error)) {
        return error;
    }

    error = ValidateSessionId(GetSessionId(slot));
    if (HasError(error)) {
        return error;
    }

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
    auto error = ValidateClientId(clientId);
    if (HasError(error)) {
        return error;
    }

    TSessionTableSlot slot;
    return Slots
        ->Delete(writeContext.Lsn, clientId, &slot, writeContext.PageGroups);
}

NProto::TError TSessionTable::GetForLookup(
    const TString& clientId,
    const TString& sessionId,
    TSessionTableSlot* slot) const
{
    auto error = ValidateIds(clientId, sessionId);
    if (HasError(error)) {
        return error;
    }

    ui64 slotNo = 0;
    error = Slots->GetForLookup(clientId, slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    error = CheckSessionId(*slot, sessionId);
    if (HasError(error)) {
        *slot = {};
    }

    return error;
}

NProto::TError TSessionTable::GetForUpdate(
    const TString& clientId,
    const TString& sessionId,
    TWriteContext& writeContext,
    TSessionTableSlot* slot,
    ui64* slotNo) const
{
    auto error = ValidateIds(clientId, sessionId);
    if (HasError(error)) {
        return error;
    }

    error = Slots->GetForUpdate(writeContext.Lsn, clientId, slot, slotNo);
    if (HasError(error)) {
        return error;
    }

    error = CheckSessionId(*slot, sessionId);
    if (HasError(error)) {
        *slot = {};
    }

    return error;
}

NProto::TError TSessionTable::GetByClientIdForUpdate(
    const TString& clientId,
    TWriteContext& writeContext,
    TSessionTableSlot* slot,
    ui64* slotNo) const
{
    auto error = ValidateClientId(clientId);
    if (HasError(error)) {
        return error;
    }

    return Slots->GetForUpdate(writeContext.Lsn, clientId, slot, slotNo);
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
