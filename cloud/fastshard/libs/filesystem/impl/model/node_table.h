#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/filestore/public/api/protos/node.pb.h>

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// inode table layout

constexpr ui32 NodeTableLayoutMinVersion = 1;
constexpr ui32 NodeTableLayoutVersion = 1;

constexpr ui64 NodeSlotSize = 96;   // bigger than the current slot struct - in
                                    // order not to drop all data if we decide
                                    // to add something to the slot struct
constexpr ui64 NodeTableSize = 512_MB;

struct TNodeTableSlot
{
    ui64 Id;
    ui32 Type;
    ui32 Mode;
    ui32 Uid;
    ui32 Gid;
    ui64 ATime;
    ui64 MTime;
    ui64 CTime;
    ui64 Size;
    ui32 Links;
    ui32 Flags;
    ui64 AllocatedSize;
};

// The node is unlinked and has no handles, its Size is 0 and its page
// clusters are being released, see AllocatedSize.
constexpr ui32 NodeFlagOrphan = 0;

constexpr bool HasUnreleasedData(const TNodeTableSlot& slot)
{
    return slot.AllocatedSize > slot.Size;
}

NProto::TError MakeNodeGrowthError(const TNodeTableSlot& slot, ui64 newSize);

// Node flags are bit numbers in TNodeTableSlot::Flags.
constexpr bool HasNodeFlag(ui32 flags, ui32 flag)
{
    return flags & (1U << flag);
}

constexpr void SetNodeFlag(ui32& flags, ui32 flag)
{
    flags |= 1U << flag;
}

static_assert(sizeof(TNodeTableSlot) <= NodeSlotSize);
static_assert(NodeSlotSize % alignof(TNodeTableSlot) == 0);

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TNodeAttr Convert(const TNodeTableSlot& slot);
TNodeTableSlot Convert(const NFileStore::NProto::TNodeAttr& attr);

////////////////////////////////////////////////////////////////////////////////

// The component-specific layout stored in the format page.
struct TNodeTableLayout
{
    TComponentPageRange Slots;
};

////////////////////////////////////////////////////////////////////////////////

using TNodeTableBase = TComponentBase<
    EComponentId::NodeTable,
    NodeTableLayoutMinVersion,
    NodeTableLayoutVersion>;
class TNodeTable: public TNodeTableBase
{
private:
    using THt = TPersistentHashTable<ui64, TNodeTableSlot>;
    std::unique_ptr<THt> Slots;
    ui64 PageSize = 0;

public:
    /**
     * Calculates the number of the slots of the table: nodesPerGroup rounded
     * up to whole pages, at most NodeTableSize worth of slots.
     *
     * @param nodesPerGroup - The number of the nodes the table is sized for.
     * @param pageSize - Page size.
     * @return - The number of the slots.
     */
    [[nodiscard]] static ui64 CalcSlotCount(
        ui64 nodesPerGroup,
        ui32 pageSize);

    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 nodesPerGroup,
        ui32 pageSize);

    ui64 Init(ui64 nodesPerGroup, ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    NProto::TError UpdateNodeOnWrite(
        ui64 nodeId,
        ui64 endOffset,
        TWriteContext& writeContext);

    NProto::TError UpdateNode(
        const TNodeTableSlot& slot,
        ui64 slotNo,
        TWriteContext& writeContext);

    NProto::TError UpdateNode(
        ui64 nodeId,
        ui32 flags,
        const NFileStore::NProto::TSetNodeAttrRequest::TUpdate& update,
        NFileStore::NProto::TNodeAttr* attr,
        ui64* prevSize,
        TWriteContext& writeContext);

    NProto::TError PutNode(
        const NFileStore::NProto::TNodeAttr& attr,
        TWriteContext& writeContext);

    NProto::TError DeleteNode(
        ui64 nodeId,
        TWriteContext& writeContext,
        TNodeTableSlot* slot);

    NProto::TError GetNodeForRelease(
        ui64 nodeId,
        TWriteContext& writeContext,
        TNodeTableSlot* slot,
        ui64* slotNo) const;

    NProto::TError CollectNodesForCleanup(TVector<ui64>* nodeIds) const;

    NProto::TError GetNodeForLookup(
        ui64 nodeId,
        TNodeTableSlot* slot) const;

    NProto::TError GetNodeForLookup(
        ui64 nodeId,
        NFileStore::NProto::TNodeAttr* attr) const;

    NProto::TError GetNodeForUpdate(
        ui64 nodeId,
        TWriteContext& writeContext,
        NFileStore::NProto::TNodeAttr* attr) const;

    NProto::TError GetNodeForUpdate(
        ui64 nodeId,
        TWriteContext& writeContext,
        TNodeTableSlot* slot,
        ui64* slotNo,
        NFileStore::NProto::TNodeAttr* attr) const;

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;

private:
    // Orphan nodes are not found.
    NProto::TError FindForLookup(
        ui64 nodeId,
        TNodeTableSlot* slot,
        ui64* slotNo) const;

    // Orphan nodes are not found.
    NProto::TError FindForUpdate(
        ui64 nodeId,
        TWriteContext& writeContext,
        TNodeTableSlot* slot,
        ui64* slotNo) const;
};

}   // namespace NCloud::NFastShard
