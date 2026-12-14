#include "handle_table.h"

#include "helpers.h"

#include <cloud/storage/core/libs/filesystem/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/* static */ ui64 THandleTable::CalcRequiredPageCount(
    ui64 nodesPerGroup,
    ui64 handlesPerGroup,
    ui32 pageSize)
{
    ui64 totalPageCount = 0;

    //
    // FormatPage.
    //

    totalPageCount += 1;

    //
    // Handles.
    //

    {
        const ui64 slotsPerPage = pageSize / HandleSlotSize;
        const ui64 pageCount =
            RoundUp(handlesPerGroup, slotsPerPage) / slotsPerPage;
        totalPageCount += pageCount;
    }

    //
    // NodeId2HandleCount.
    //

    {
        const ui64 slotsPerPage = pageSize / NodeHandlesSlotSize;
        const ui64 pageCount =
            RoundUp(nodesPerGroup, slotsPerPage) / slotsPerPage;
        totalPageCount += pageCount;
    }

    return totalPageCount;
}

ui64 THandleTable::Init(
    ui64 nodesPerGroup,
    ui64 handlesPerGroup,
    ui64 firstPageNo,
    IPageStorePtr pageStore)
{
    TDescriptionBuilder debuilder("HandleTable");

    const ui64 pageSize = pageStore->GetPageSize();
    ui64 totalPageCount = 0;

    FormatPage.Init(firstPageNo, pageStore);

    totalPageCount += 1;
    firstPageNo += 1;

    {
        debuilder.RegisterOffset("Handles", firstPageNo);

        const ui64 slotsPerPage = pageSize / HandleSlotSize;
        const ui64 pageCount =
            RoundUp(handlesPerGroup, slotsPerPage) / slotsPerPage;
        THandleSlot tombstone{};
        tombstone.Handle = Max<ui64>();
        Handles = std::make_unique<THandles>(
            firstPageNo,
            pageCount,
            pageSize,
            HandleSlotSize,
            tombstone,
            pageStore,
            [](const THandleSlot& s) -> ui64 { return s.Handle; },
            [](const ui64& handle) -> ui64 {
                return CityHash64(
                    reinterpret_cast<const char*>(&handle),
                    sizeof(handle));
            });

        totalPageCount += pageCount;
        firstPageNo += pageCount;
    }

    {
        debuilder.RegisterOffset("NodeId2HandleCount", firstPageNo);

        const ui64 slotsPerPage = pageSize / NodeHandlesSlotSize;
        const ui64 pageCount =
            RoundUp(nodesPerGroup, slotsPerPage) / slotsPerPage;
        TNodeHandlesSlot tombstone{};
        tombstone.NodeId = Max<ui64>();
        NodeId2HandleCount = std::make_unique<TNodeId2HandleCount>(
            firstPageNo,
            pageCount,
            pageSize,
            NodeHandlesSlotSize,
            tombstone,
            std::move(pageStore),
            [](const TNodeHandlesSlot& s) -> ui64 { return s.NodeId; },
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

NProto::TError THandleTable::Put(
    THandleSlot handle,
    TWriteContext& writeContext)
{
    auto error = Handles->Put(
        writeContext.Lsn,
        handle,
        writeContext.PageGroups);
    if (HasError(error)) {
        return error;
    }

    TNodeHandlesSlot nodeHandles{};
    ui64 slotNo = 0;
    error = NodeId2HandleCount->GetForUpdate(
        writeContext.Lsn,
        handle.NodeId,
        &nodeHandles,
        &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        nodeHandles.NodeId = handle.NodeId;
        nodeHandles.HandleCount = 1;
        return NodeId2HandleCount->Put(
            writeContext.Lsn,
            nodeHandles,
            writeContext.PageGroups);
    }

    if (HasError(error)) {
        return error;
    }

    ++nodeHandles.HandleCount;
    return NodeId2HandleCount->Update(
        writeContext.Lsn,
        nodeHandles,
        slotNo,
        writeContext.PageGroups);
}

NProto::TError THandleTable::Delete(
    ui64 handle,
    TWriteContext& writeContext,
    TNodeHandlesSlot* nodeHandles)
{
    THandleSlot slot{};
    auto error = Handles->Delete(
        writeContext.Lsn,
        handle,
        &slot,
        writeContext.PageGroups);

    if (error.GetCode() == E_FS_NOENT) {
        return NFileSystem::ErrorInvalidHandle(handle);
    }

    if (HasError(error)) {
        return error;
    }

    ui64 slotNo = 0;
    error = NodeId2HandleCount->GetForUpdate(
        writeContext.Lsn,
        slot.NodeId,
        nodeHandles,
        &slotNo);
    if (HasError(error)) {
        return error;
    }

    --nodeHandles->HandleCount;

    if (nodeHandles->HandleCount) {
        error = NodeId2HandleCount->Update(
            writeContext.Lsn,
            *nodeHandles,
            slotNo,
            writeContext.PageGroups);
    } else {
        TNodeHandlesSlot dummy{};
        error = NodeId2HandleCount->Delete(
            writeContext.Lsn,
            nodeHandles->NodeId,
            &dummy,
            writeContext.PageGroups);
    }

    return error;
}

NProto::TError THandleTable::GetForLookup(
    ui64 handle,
    THandleSlot* slot) const
{
    ui64 slotNo = 0;
    auto error = Handles->GetForLookup(handle, slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return NFileSystem::ErrorInvalidHandle(handle);
    }

    return error;
}

NProto::TError THandleTable::GetForUpdate(
    ui64 handle,
    TWriteContext& writeContext,
    THandleSlot* slot) const
{
    ui64 slotNo = 0;
    auto error = Handles->GetForUpdate(writeContext.Lsn, handle, slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return NFileSystem::ErrorInvalidHandle(handle);
    }

    return error;
}

NProto::TError THandleTable::GetNodeIdForLookup(ui64 handle, ui64* nodeId) const
{
    ui64 slotNo = 0;
    THandleSlot slot{};
    auto error = Handles->GetForLookup(handle, &slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return NFileSystem::ErrorInvalidHandle(handle);
    }

    if (HasError(error)) {
        return error;
    }

    *nodeId = slot.NodeId;
    return {};
}

NProto::TError THandleTable::GetNodeIdForUpdate(
    ui64 handle,
    TWriteContext& writeContext,
    ui64* nodeId) const
{
    ui64 slotNo = 0;
    THandleSlot slot{};
    auto error =
        Handles->GetForUpdate(writeContext.Lsn, handle, &slot, &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        return NFileSystem::ErrorInvalidHandle(handle);
    }

    if (HasError(error)) {
        return error;
    }

    *nodeId = slot.NodeId;
    return {};
}

NProto::TError THandleTable::GetNodeHandleCountForUpdate(
    ui64 nodeId,
    TWriteContext& writeContext,
    ui64* handleCount) const
{
    TNodeHandlesSlot nodeHandles{};
    ui64 slotNo = 0;
    auto error = NodeId2HandleCount->GetForUpdate(
        writeContext.Lsn,
        nodeId,
        &nodeHandles,
        &slotNo);

    if (error.GetCode() == E_FS_NOENT) {
        *handleCount = 0;
        return {};
    }

    if (HasError(error)) {
        return error;
    }

    *handleCount = nodeHandles.HandleCount;
    return {};
}

[[nodiscard]] NProto::TError THandleTable::CollectStats(
    TFileSystemShardStats* stats) const
{
    TPersistentHashTableStats slotStats;
    auto e = Handles->CollectStats(&slotStats);
    if (HasError(e)) {
        return e;
    }

    stats->TotalHandleCount = slotStats.SlotCount;
    stats->UsedHandleCount = slotStats.ValueCount;
    return {};
}

}   // namespace NCloud::NFastShard
