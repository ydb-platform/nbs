#include "name_table.h"

#include "helpers.h"

#include <cloud/storage/core/libs/filesystem/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TNameTable::CalcRequiredPageCount(
    ui64 nodesPerGroup,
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

    {
        const ui64 slotsPerPage = pageSize / NameSlotSize;
        const ui64 pageCount =
            Min(RoundUp(nodesPerGroup, slotsPerPage),
                (NameTableSize / pageSize) * slotsPerPage) /
            slotsPerPage;
        totalPageCount += pageCount;
    }

    return totalPageCount;
}

ui64 TNameTable::Init(
    ui64 nodesPerGroup,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder(Id);
    TNameTableLayout layout;

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Slots", firstPageNo);

        const ui64 slotsPerPage = pageSize / NameSlotSize;
        const ui64 pageCount =
            Min(RoundUp(nodesPerGroup, slotsPerPage),
                (NameTableSize / pageSize) * slotsPerPage) /
            slotsPerPage;
        // Tombstone key needs to be different from an empty slot key
        memset(Tombstone.Name, 1, NameCapacity - 1);
        Tombstone.NodeId = Max<ui64>();
        Slots = std::make_unique<THt>(
            firstPageNo,
            pageCount,
            pageSize,
            NameSlotSize,
            Tombstone,
            std::move(pageStore),
            [](const TNameTableSlot& s) -> TStringBuf
            { return {s.Name, strlen(s.Name)}; },
            [](const TStringBuf& name) -> ui64
            { return CityHash64(name.data(), name.size()); });

        layout.Slots = {.FirstPageNo = firstPageNo, .PageCount = pageCount};
        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    RegisterLayout(debuilder, totalPageCount, layout);

    return totalPageCount;
}

NProto::TError TNameTable::Put(
    const TString& name,
    ui64 nodeId,
    TWriteContext& writeContext)
{
    if (name.size() >= NameCapacity) {
        return NFileSystem::ErrorNameTooLong(name);
    }

    TNameTableSlot slot{};
    memcpy(slot.Name, name.data(), name.size());
    memset(slot.Name + name.size(), 0, NameCapacity - name.size());
    slot.NodeId = nodeId;
    return Slots->Put(writeContext.Lsn, slot, writeContext.PageGroups);
}

NProto::TError TNameTable::Delete(
    const TString& name,
    TWriteContext& writeContext)
{
    TNameTableSlot slot{};
    return Slots
        ->Delete(writeContext.Lsn, name, &slot, writeContext.PageGroups);
}

NProto::TError TNameTable::GetForLookup(const TString& name, ui64* nodeId) const
{
    ui64 slotNo = 0;
    TNameTableSlot slot{};
    auto error = Slots->GetForLookup(name.c_str(), &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    *nodeId = slot.NodeId;
    return {};
}

NProto::TError TNameTable::GetForUpdate(
    const TString& name,
    TWriteContext& writeContext,
    ui64* nodeId) const
{
    ui64 slotNo = 0;
    TNameTableSlot slot{};
    auto error = Slots->GetForUpdate(
        writeContext.Lsn,
        name.c_str(),
        &slot,
        &slotNo);
    if (HasError(error)) {
        return error;
    }

    *nodeId = slot.NodeId;
    return {};
}

[[nodiscard]] NProto::TError TNameTable::CollectStats(
    TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto e = Slots->CollectStats(&slotStats);
    if (HasError(e)) {
        return e;
    }

    stats->TotalNameCount = slotStats.SlotCount;
    stats->UsedNameCount = slotStats.ValueCount;
    return {};
}

}   // namespace NCloud::NFastShard
