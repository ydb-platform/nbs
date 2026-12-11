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
};

// The node is unlinked and has no handles, its page clusters are being
// released from the tail, Size is the offset below which they may remain.
constexpr ui32 NodeFlagOrphan = 1;

static_assert(sizeof(TNodeTableSlot) <= NodeSlotSize);
static_assert(NodeSlotSize % alignof(TNodeTableSlot) == 0);

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TNodeAttr Convert(const TNodeTableSlot& slot);
TNodeTableSlot Convert(const NFileStore::NProto::TNodeAttr& attr);

////////////////////////////////////////////////////////////////////////////////

using TNodeTableBase =
    TComponentBase<NodeTableLayoutMinVersion, NodeTableLayoutVersion>;
class TNodeTable: public TNodeTableBase
{
private:
    using THt = TPersistentHashTable<ui64, TNodeTableSlot>;
    std::unique_ptr<THt> Slots;
    ui64 PageSize = 0;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 nodesPerGroup,
        ui32 pageSize);

    ui64 Init(ui64 nodesPerGroup, ui64 firstPageNo, IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Slots->GetSlotCount();
    }

    NProto::TError ResizeNode(
        ui64 nodeId,
        ui64 newSize,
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
        TVector<ui64>* pagesToDeallocate,
        TWriteContext& writeContext);

    NProto::TError PutNode(
        const NFileStore::NProto::TNodeAttr& attr,
        TWriteContext& writeContext);

    NProto::TError DeleteNode(
        ui64 nodeId,
        TWriteContext& writeContext,
        TNodeTableSlot* slot);

    /**
     * Looks up a node which is going to be destroyed within writeContext.
     * Unlike the other lookups, finds the orphan nodes as well.
     */
    NProto::TError GetNodeForDestroy(
        ui64 nodeId,
        TWriteContext& writeContext,
        TNodeTableSlot* slot,
        ui64* slotNo) const;

    /**
     * Collects the ids of the orphan nodes found among the committed slots
     * [firstSlotNo, firstSlotNo + slotCount).
     */
    NProto::TError CollectOrphans(
        ui64 firstSlotNo,
        ui64 slotCount,
        TVector<ui64>* nodeIds) const;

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
