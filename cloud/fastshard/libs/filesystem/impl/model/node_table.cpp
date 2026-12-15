#include "node_table.h"

#include "helpers.h"

#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/error.h>

#include <util/datetime/base.h>
#include <util/string/builder.h>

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

namespace {

ui64 PageClusterCount(ui64 size, ui64 pageClusterSize)
{
    return size / pageClusterSize + (size % pageClusterSize ? 1 : 0);
}

NProto::TError MakeNodeGrowthError(
    const TNodeTableSlot& slot,
    ui64 newSize)
{
    return MakeError(
        E_REJECTED,
        TStringBuilder()
            << "node " << slot.Id << " cannot grow from " << slot.Size
            << " to " << newSize << " until its page clusters below "
            << slot.AllocatedSize << " are released");
}

}   // namespace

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

NProto::TError TNodeTable::UpdateNodeOnWrite(
    ui64 nodeId,
    ui64 endOffset,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForUpdate(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    //
    // Set mtime and ctime on each write, as POSIX requires.
    //

    if (endOffset > slot.Size && HasUnreleasedData(slot)) {
        return MakeNodeGrowthError(slot, endOffset);
    }

    const ui64 now = MicroSeconds();
    slot.MTime = now;
    slot.CTime = now;
    slot.Size = Max(slot.Size, endOffset);
    slot.AllocatedSize = Max(slot.AllocatedSize, endOffset);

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
    ui64* prevSize,
    TWriteContext& writeContext)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForUpdate(nodeId, writeContext, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    using TRequest = NFileStore::NProto::TSetNodeAttrRequest;

    const ui64 now = MicroSeconds();
    slot.CTime = now;
    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_SIZE)) {
        slot.MTime = now;
    }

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
    *prevSize = slot.Size;

    if (HasProtoFlag(flags, TRequest::F_SET_ATTR_SIZE)) {
        if (update.GetSize() > slot.Size && HasUnreleasedData(slot)) {
            return MakeNodeGrowthError(slot, update.GetSize());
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

NProto::TError TNodeTable::GetNodeForRelease(
    ui64 nodeId,
    TWriteContext& writeContext,
    TNodeTableSlot* slot,
    ui64* slotNo) const
{
    return Slots->GetForUpdate(writeContext.Lsn, nodeId, slot, slotNo);
}

NProto::TError TNodeTable::CollectNodesForCleanup(TVector<ui64>* nodeIds) const
{
    return Slots->Scan(
        [&] (const TNodeTableSlot& slot) {
            if (HasNodeFlag(slot.Flags, NodeFlagOrphan)
                || HasUnreleasedData(slot))
            {
                nodeIds->push_back(slot.Id);
            }
        });
}

NProto::TError TNodeTable::GetUnreleasedPageClusters(
    ui64 nodeId,
    ui64 pageClusterSize,
    ui64* begin,
    ui64* end) const
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = FindForLookup(nodeId, &slot, &slotNo);
    if (HasError(error)) {
        return error;
    }

    *begin = PageClusterCount(slot.Size, pageClusterSize);
    *end = Max(*begin, PageClusterCount(slot.AllocatedSize, pageClusterSize));
    return {};
}

NProto::TError TNodeTable::FindForLookup(
    ui64 nodeId,
    TNodeTableSlot* slot,
    ui64* slotNo) const
{
    auto error = Slots->GetForLookup(nodeId, slot, slotNo);
    if (!HasError(error) && HasNodeFlag(slot->Flags, NodeFlagOrphan)) {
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
    if (!HasError(error) && HasNodeFlag(slot->Flags, NodeFlagOrphan)) {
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
