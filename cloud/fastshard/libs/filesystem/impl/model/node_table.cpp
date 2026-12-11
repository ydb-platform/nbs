#include "node_table.h"

#include "helpers.h"

#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TNodeAttr Convert(const TNodeTableSlot& slot)
{
    NFileStore::NProto::TNodeAttr attr;
    attr.SetId(slot.Id);
    attr.SetType(slot.Type);
    attr.SetMode(slot.Mode);
    attr.SetUid(slot.Uid);
    attr.SetGid(slot.Gid);
    attr.SetATime(slot.ATime);
    attr.SetMTime(slot.MTime);
    attr.SetCTime(slot.CTime);
    attr.SetSize(slot.Size);
    attr.SetLinks(slot.Links);
    return attr;
}

TNodeTableSlot Convert(const NFileStore::NProto::TNodeAttr& attr)
{
    TNodeTableSlot slot{};
    slot.Id = attr.GetId();
    slot.Type = attr.GetType();
    slot.Mode = attr.GetMode();
    slot.Uid = attr.GetUid();
    slot.Gid = attr.GetGid();
    slot.ATime = attr.GetATime();
    slot.MTime = attr.GetMTime();
    slot.CTime = attr.GetCTime();
    slot.Size = attr.GetSize();
    slot.Links = attr.GetLinks();
    return slot;
}

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 TNodeTable::CalcRequiredPageCount(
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
        const ui64 slotsPerPage = pageSize / NodeSlotSize;
        const ui64 pageCount =
            Min(RoundUp(nodesPerGroup, slotsPerPage),
                (NodeTableSize / pageSize) * slotsPerPage) /
            slotsPerPage;
        totalPageCount += pageCount;
    }

    return totalPageCount;
}

ui64 TNodeTable::Init(
    ui64 nodesPerGroup,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder("NodeTable");

    PageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Slots", firstPageNo);

        const ui64 slotsPerPage = PageSize / NodeSlotSize;
        const ui64 pageCount =
            Min(RoundUp(nodesPerGroup, slotsPerPage),
                (NodeTableSize / PageSize) * slotsPerPage) /
            slotsPerPage;
        const TNodeTableSlot tombstone{.Id = Max<ui64>()};
        Slots = std::make_unique<THt>(
            firstPageNo,
            pageCount,
            PageSize,
            NodeSlotSize,
            tombstone,
            std::move(pageStore),
            [](const TNodeTableSlot& s) -> ui64 { return s.Id; },
            [](const ui64& nodeId) -> ui64 {
                return CityHash64(
                    reinterpret_cast<const char*>(&nodeId),
                    sizeof(nodeId));
            });

        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    Description = debuilder.Build();

    return totalPageCount;
}

NProto::TError TNodeTable::ResizeNode(
    ui64 nodeId,
    ui64 newSize,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForUpdate(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    if (slot.Size == newSize) {
        return {};
    }

    slot.Size = Max(slot.Size, newSize);

    return Slots
        ->Update(writeContext.Lsn, slot, slotNo, writeContext.PageGroups);
}

NProto::TError TNodeTable::UpdateNode(
    const TNodeTableSlot& slot,
    ui64 slotNo,
    TWriteContext& writeContext)
{
    return Slots->Update(
        writeContext.Lsn,
        slot,
        slotNo,
        writeContext.PageGroups);
}

NProto::TError TNodeTable::UpdateNode(
    ui64 nodeId,
    ui32 flags,
    const NFileStore::NProto::TSetNodeAttrRequest::TUpdate& update,
    NFileStore::NProto::TNodeAttr* attr,
    TVector<ui64>* pagesToDeallocate,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForUpdate(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    using TRequest = NFileStore::NProto::TSetNodeAttrRequest;

    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_MODE)) {
        slot.Mode = update.GetMode();
    }
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_UID)) {
        slot.Uid = update.GetUid();
    }
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_GID)) {
        slot.Gid = update.GetGid();
    }
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_ATIME)) {
        slot.ATime = update.GetATime();
    }
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_MTIME)) {
        slot.MTime = update.GetMTime();
    }
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_CTIME)) {
        slot.CTime = update.GetCTime();
    }
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_SIZE)) {
        if (slot.Size > update.GetSize()) {
            for (ui64 offset = RoundUp(update.GetSize(), PageSize);
                    offset < slot.Size; offset += PageSize)
            {
                const ui64 pageNo = offset / PageSize;
                pagesToDeallocate->push_back(pageNo);
            }
        }

        slot.Size = update.GetSize();
    }

    error = Slots->Update(
        writeContext.Lsn,
        slot,
        slotNo,
        writeContext.PageGroups);
    if (HasError(error)) {
        return error;
    }

    *attr = Convert(slot);
    return {};
}

NProto::TError TNodeTable::PutNode(
    const NFileStore::NProto::TNodeAttr& attr,
    TWriteContext& writeContext)
{
    auto slot = Convert(attr);
    return Slots->Put(writeContext.Lsn, slot, writeContext.PageGroups);
}

NProto::TError TNodeTable::DeleteNode(
    ui64 nodeId,
    TWriteContext& writeContext,
    TNodeTableSlot* slot)
{
    return Slots
        ->Delete(writeContext.Lsn, nodeId, slot, writeContext.PageGroups);
}

NProto::TError TNodeTable::GetNodeForDestroy(
    ui64 nodeId,
    TWriteContext& writeContext,
    TNodeTableSlot* slot,
    ui64* slotNo) const
{
    return Slots->GetForUpdate(writeContext.Lsn, nodeId, slot, slotNo);
}

NProto::TError TNodeTable::CollectOrphans(
    ui64 firstSlotNo,
    ui64 slotCount,
    TVector<ui64>* nodeIds) const
{
    return Slots->Scan(
        firstSlotNo,
        slotCount,
        [&] (const TNodeTableSlot& slot) {
            if (slot.Flags & NodeFlagOrphan) {
                nodeIds->push_back(slot.Id);
            }
        });
}

NProto::TError TNodeTable::FindForLookup(
    ui64 nodeId,
    TNodeTableSlot* slot,
    ui64* slotNo) const
{
    auto error = Slots->GetForLookup(nodeId, slot, slotNo);
    if (!HasError(error) && (slot->Flags & NodeFlagOrphan)) {
        return MakeError(E_FS_NOENT);
    }

    return error;
}

NProto::TError TNodeTable::FindForUpdate(
    ui64 nodeId,
    TWriteContext& writeContext,
    TNodeTableSlot* slot,
    ui64* slotNo) const
{
    auto error = Slots->GetForUpdate(writeContext.Lsn, nodeId, slot, slotNo);
    if (!HasError(error) && (slot->Flags & NodeFlagOrphan)) {
        return MakeError(E_FS_NOENT);
    }

    return error;
}

NProto::TError TNodeTable::GetNodeForLookup(
    ui64 nodeId,
    NFileStore::NProto::TNodeAttr* attr) const
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForLookup(nodeId, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    *attr = Convert(slot);
    return {};
}

NProto::TError TNodeTable::GetNodeForUpdate(
    ui64 nodeId,
    TWriteContext& writeContext,
    NFileStore::NProto::TNodeAttr* attr) const
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForUpdate(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    *attr = Convert(slot);
    return {};
}

NProto::TError TNodeTable::GetNodeForUpdate(
    ui64 nodeId,
    TWriteContext& writeContext,
    TNodeTableSlot* slot,
    ui64* slotNo,
    NFileStore::NProto::TNodeAttr* attr) const
{
    auto error = FindForUpdate(nodeId, writeContext, slot, slotNo);
    if (HasError(error)) {
        return error;
    }

    *attr = Convert(*slot);
    return {};
}

[[nodiscard]] NProto::TError TNodeTable::CollectStats(
    TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto e = Slots->CollectStats(&slotStats);
    if (HasError(e)) {
        return e;
    }

    stats->TotalNodeCount = slotStats.SlotCount;
    stats->UsedNodeCount = slotStats.ValueCount;
    return {};
}

}   // namespace NCloud::NFastShard
