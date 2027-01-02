#pragma once

#include "component.h"
#include "page_store.h"
#include "persistent_hash_table.h"

#include <cloud/fastshard/libs/filesystem/iface/fs.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////
// handle table layout

constexpr ui32 HandleTableLayoutMinVersion = 2;
constexpr ui32 HandleTableLayoutVersion = 2;

constexpr ui64 HandleSlotSize = 40;

struct THandleSlot
{
    ui64 Handle;
    ui64 NodeId;
    ui64 SessionKey;
    ui64 SessionGeneration;
    ui32 Flags;
};

static_assert(sizeof(THandleSlot) <= HandleSlotSize);

constexpr ui64 NodeHandlesSlotSize = 16;

struct TNodeHandlesSlot
{
    ui64 NodeId;
    ui64 HandleCount;
};

static_assert(sizeof(TNodeHandlesSlot) <= NodeHandlesSlotSize);

////////////////////////////////////////////////////////////////////////////////

// The component-specific layout stored in the format page.
struct THandleTableLayout
{
    TComponentPageRange Handles;
    TComponentPageRange NodeId2HandleCount;
};

////////////////////////////////////////////////////////////////////////////////

using THandleTableBase = TComponentBase<
    EComponentId::HandleTable,
    HandleTableLayoutMinVersion,
    HandleTableLayoutVersion>;
class THandleTable: public THandleTableBase
{
private:
    using THandles = TPersistentHashTable<ui64, THandleSlot>;
    std::unique_ptr<THandles> Handles;
    using TNodeId2HandleCount = TPersistentHashTable<ui64, TNodeHandlesSlot>;
    std::unique_ptr<TNodeId2HandleCount> NodeId2HandleCount;

public:
    [[nodiscard]] static ui64 CalcRequiredPageCount(
        ui64 nodesPerGroup,
        ui64 handlesPerGroup,
        ui32 pageSize);

    ui64 Init(
        ui64 nodesPerGroup,
        ui64 handlesPerGroup,
        ui64 firstPageNo,
        IPageStorePtr pageStore);

    [[nodiscard]] ui64 GetSlotCount() const
    {
        return Handles->GetSlotCount() + NodeId2HandleCount->GetSlotCount();
    }

    /**
     * Returns the capacity of the table of the handles, i.e. the max number of
     * the handles, without the table of the per-node handle counts.
     *
     * @return - The number of the slots for the handles.
     */
    [[nodiscard]] ui64 GetHandleSlotCount() const
    {
        return Handles->GetSlotCount();
    }

    NProto::TError Put(THandleSlot handle, TWriteContext& writeContext);

    NProto::TError Delete(
        ui64 handle,
        TWriteContext& writeContext,
        TNodeHandlesSlot* nodeHandles);

    NProto::TError GetForLookup(ui64 handle, THandleSlot* slot) const;
    NProto::TError GetForUpdate(
        ui64 handle,
        TWriteContext& writeContext,
        THandleSlot* slot) const;

    NProto::TError GetNodeHandleCountForUpdate(
        ui64 nodeId,
        TWriteContext& writeContext,
        ui64* handleCount) const;

    [[nodiscard]] NProto::TError CollectStats(
        TFileSystemShardStats* stats) const;
};

}   // namespace NCloud::NFastShard
